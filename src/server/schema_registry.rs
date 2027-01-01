//! Persistent schema registry — the durability behind `POST /schemas/load`
//! (spec: `docs/design/SCHEMA_PERSISTENCE.md`).
//!
//! # The problem it solves
//!
//! `load_schema_from_content` registers into the in-memory `GLOBAL_SCHEMAS` /
//! `GLOBAL_SCHEMA_CONFIGS` maps and drops the YAML text it was given. Net
//! effect: a restart or upgrade loses every runtime registration. Systems
//! that ship this guarantee (Kafka Connect's `config.storage.topic`,
//! Debezium's `schema.history.internal`) externalize the source text to
//! storage owned by the platform itself and replay it at boot; this module is
//! that pattern against ClickHouse, which is already a hard dependency.
//!
//! Not covered here: **DDL-created tables** (`ddl_handler` was never
//! reachable from query dispatch — every non-read statement is refused with
//! 400, so no DDL row was ever written). DDL-created schemas keep bouncing on
//! the pre-existing recovery they always had on `main`: the lossy
//! `graph_catalog` table that `add_to_schema` feeds unconditionally (its
//! serializations lose `#[serde(skip)]` fields — vector/fulltext indexes,
//! engine info, denormalized metadata; `graph_schema.rs`). Wiring real DDL
//! durability through this module is future work recorded in the spec.
//!
//! # What is stored, and why source text (not decoded structs)
//!
//! One row per registered name carries the **original YAML** the caller
//! posted. Decoded structs are lossy today (vector/fulltext indexes, engine
//! info and denormalized metadata are `#[serde(skip)]` on `graph_schema.rs`),
//! so restore-at-boot must start from the source — the YAML also keeps every
//! schema feature the parser grew after the lossy serialization was written.
//!
//! # Guarantees (and their boundaries)
//!
//! - Opt-in: `CLICKGRAPH_SCHEMA_PERSISTENCE=clickhouse`. Unset ⇒ this module
//!   is unreachable — no reads, no writes, no DDL; behavior stays
//!   byte-identical to a server without it.
//! - Registration first: a store failure never fails a registration; the
//!   caller surfaces `persisted: false` instead. Config failures (unknown
//!   enum value) fail startup loudly, like every other `CLICKGRAPH_*` parse.
//! - Config file wins: a name declared through `GRAPH_CONFIG_PATH` is
//!   authoritative; a persisted registration under that name is skipped at
//!   replay with a stated reason. A persisted store is a *runtime* ledger,
//!   never a shadow of declared intent.
//! - One boot, one pass: replay runs before the listener binds and is
//!   read-only against the store. Multi-instance convergence is opt-in
//!   (`CLICKGRAPH_SCHEMA_REFRESH_SECS > 0`): a background loop periodically
//!   re-reads the shared store and applies rows newer than this replica's
//!   applied stamp (last-writer-wins by `registered_at_ms`), removing
//!   locally applied schemas that a complete re-read no longer contains
//!   (deleted on another replica). Default off: single-instance behavior
//!   is byte-identical to before.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clickhouse::{Client, Row};
use serde::{Deserialize, Serialize};

use super::connection_pool::RoleConnectionPool;
use super::graph_catalog;
use crate::config::{SchemaPersistenceMode, ServerConfig};

/// The registry table lives in the client's configured database — the same
/// database the legacy `graph_catalog` table uses, so operators see both
/// durability layers in one place and no second database is ever provisioned.
pub const REGISTRY_TABLE: &str = "clickgraph_schema_registry";

/// Background boot-replay progress (`CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND`):
/// one instance per process rides on `AppState`, written only by the replay
/// task and read by `/health` (`schema_restore`) and `/ready`. The phase is
/// `off` until a background replay actually starts (flag off, or replay
/// unnecessary), then `in_progress` until the replay ends — degraded
/// endings (fetch failure, failed or skipped rows) still end `complete`.
#[derive(Debug)]
pub struct SchemaRestoreProgress {
    phase: AtomicU8,
    restored: AtomicU64,
    total: AtomicU64,
}

const RESTORE_PHASE_OFF: u8 = 0;
const RESTORE_PHASE_IN_PROGRESS: u8 = 1;
const RESTORE_PHASE_COMPLETE: u8 = 2;

impl Default for SchemaRestoreProgress {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaRestoreProgress {
    pub fn new() -> Self {
        Self {
            phase: AtomicU8::new(RESTORE_PHASE_OFF),
            restored: AtomicU64::new(0),
            total: AtomicU64::new(0),
        }
    }

    /// The `/health` wire value: `off` | `in_progress` | `complete`.
    pub fn phase_str(&self) -> &'static str {
        match self.phase.load(Ordering::Relaxed) {
            RESTORE_PHASE_IN_PROGRESS => "in_progress",
            RESTORE_PHASE_COMPLETE => "complete",
            _ => "off",
        }
    }

    pub fn is_in_progress(&self) -> bool {
        self.phase.load(Ordering::Relaxed) == RESTORE_PHASE_IN_PROGRESS
    }

    /// Enter `in_progress` with zeroed counters (replay start).
    pub fn begin(&self) {
        self.restored.store(0, Ordering::Relaxed);
        self.total.store(0, Ordering::Relaxed);
        self.phase
            .store(RESTORE_PHASE_IN_PROGRESS, Ordering::Relaxed);
    }

    /// Publish how many rows this replay will process (post-fetch total).
    pub fn set_total(&self, total: u64) {
        self.total.store(total, Ordering::Relaxed);
    }

    /// One more row reached its end state (restored, or skipped because a
    /// live load/delete since boot already decided the name).
    pub fn note_restored(&self) {
        self.restored.fetch_add(1, Ordering::Relaxed);
    }

    /// Enter `complete` (every replay ending, degraded ones included).
    pub fn finish(&self) {
        self.phase.store(RESTORE_PHASE_COMPLETE, Ordering::Relaxed);
    }

    pub fn restored(&self) -> u64 {
        self.restored.load(Ordering::Relaxed)
    }

    pub fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }
}

/// Ends the restore phase when the replay ends, however it ends: a panic in
/// the background task would otherwise leave `/ready` at 503 for good, on a
/// process that is alive and would never be restarted.
struct FinishRestore<'a>(&'a SchemaRestoreProgress);

impl Drop for FinishRestore<'_> {
    fn drop(&mut self) {
        if self.0.is_in_progress() {
            if std::thread::panicking() {
                log::error!(
                    "background replay stopped early after {} of {} schemas; \
                     the rest are not registered until the next restart",
                    self.0.restored(),
                    self.0.total()
                );
            }
            self.0.finish();
        }
    }
}

/// Readers refuse rows written by a newer registry format instead of guessing
/// at their shape. Bumping this number is the upgrade contract: old servers
/// skip new rows with a warning, new servers read old rows (`registry_version`
/// stays additive so far).
pub const REGISTRY_VERSION: u16 = 1;

/// Who wrote the row. Only `api-load` rows are produced today (the HTTP
/// registration path); replay skips unknown sources/formats with a warning so
/// an older row left in the table can't confuse a newer (or older) server.
pub const SOURCE_API_LOAD: &str = "api-load";

/// Serialization format of `payload`.
pub const FORMAT_YAML: &str = "yaml";

/// Upper bound on one round-trip against the store (every public op — DDL,
/// insert, delete, probe, replay read — runs under it), mapped to the same
/// outcomes a genuinely unreachable store takes: a registration answers
/// `persisted: false`, a boot replay degrades to the no-restore WARN. This
/// replaces the one way a slow or wedged ClickHouse used to hang the API:
/// the table-preparation mutex used to serialize behind a DDL that never
/// answered, which could hold the first registrations past `/health`'s
/// readiness window. A constant, deliberately not an env knob: the value
/// bounds a resource health check, not workload capacity.
///
/// Dropping a timeout's future also drops its in-flight response, so the
/// store call does not keep consuming a connection after the caller gave
/// up. A CREATE that a timeout abandons is `IF NOT EXISTS` — the next
/// attempt either re-runs it or probes past it.
pub const STORE_CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// Names the HTTP surface and the Operational CLI reserve. Accepting them
/// would collide with the registry's own routes (`load`) or the CLI's
/// introspection workflow (`draft`, `introspect`, `discover-prompt`), so
/// `POST /schemas/load` answers 400 for them up front — before any memory
/// or store work — and every other endpoint keeps its pre-feature behavior.
pub const RESERVED_SCHEMA_NAMES: [&str; 4] = ["load", "draft", "introspect", "discover-prompt"];

/// Pure (unit-tested) reserved-name check; exact match, like every other
/// schema-name comparison in this module.
pub fn is_reserved_schema_name(name: &str) -> bool {
    RESERVED_SCHEMA_NAMES.contains(&name)
}

/// Generous caps for the two operator-entered identifiers (`schema_name` on
/// `POST /schemas/load`, `role` on both endpoints). Not storage limits —
/// hygiene: both identifiers can reach operator-facing logs, and a tiny
/// ceiling keeps an API abuser from turning log entries or the store into
/// their dustbin. The ClickHouse identifier limit is a few hundred bytes
/// anyway; these sit above it wherever it is.
const MAX_SCHEMA_NAME_LEN: usize = 512;
const MAX_ROLE_NAME_LEN: usize = 256;

/// Whether a character may not appear in an operator-entered identifier (a
/// schema name, a role) or in a log line that quotes one. Control characters
/// (Unicode `Cc`: `\n`, `\r`, NUL, DEL, the C1 range) forge log entries;
/// the line and paragraph separators (U+2028/U+2029) are line breaks to
/// many log viewers and JSON tooling; the explicit bidirectional embeddings,
/// overrides and isolates (U+202A–U+202E, U+2066–U+2069) make one name read
/// as another (U+202E reverses the text after it), and U+200B, U+2060–U+2064
/// and U+FEFF are invisible. None of them is part of a name anyone types on
/// purpose. Deliberately NOT refused: the zero-width joiner and non-joiner
/// (U+200C/U+200D) and the directional marks (U+200E/U+200F, U+061C) — they
/// are ordinary parts of Persian, Indic and right-to-left text, and a
/// legitimate name must not be turned away.
pub(crate) fn is_unsafe_identifier_char(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{200B}'
                | '\u{2028}'..='\u{202E}'
                | '\u{2060}'..='\u{2064}'
                | '\u{2066}'..='\u{2069}'
                | '\u{FEFF}'
        )
}

/// Pure (unit-tested) schema-name acceptability check, run by both admin
/// endpoints before any gate, registry or store work — and by boot replay
/// on every stored row. `None` = accept. Every rejection is a 400 at the
/// door — an empty name registers (`404`s on GET/DELETE afterwards,
/// unrestorable by construction), and a control character forges log lines
/// ("Cache invalidated for schema: ...\nERROR").
pub fn schema_name_error_if_any(name: &str) -> Option<&'static str> {
    if name.is_empty() {
        Some("schema name must not be empty")
    } else if name.chars().any(is_unsafe_identifier_char) {
        Some("schema name must not contain control or invisible formatting characters")
    } else if name.len() > MAX_SCHEMA_NAME_LEN {
        Some("schema name exceeds the 512-byte limit")
    } else {
        None
    }
}

/// Pure (unit-tested) `role` acceptability check for both endpoints. Empty
/// is deliberately not an error here: callers normalize it away before this
/// check, and an accidental `""` must stay a "no role", not a 400 (the
/// round-one contract). Control characters are refused because the pool
/// logs each first-seen role raw; an absurd length keeps a role from
/// becoming a log-line payload.
pub fn role_error_if_any(role: &str) -> Option<&'static str> {
    if role.chars().any(is_unsafe_identifier_char) {
        Some("role must not contain control or invisible formatting characters")
    } else if role.len() > MAX_ROLE_NAME_LEN {
        Some("role exceeds the 256-byte limit")
    } else {
        None
    }
}

/// The read side's longer bound: a boot replay carries up to the payload
/// byte budget (64 MiB) over a fetch pair (metadata, then payloads over
/// `FINAL`), and a healthy-but-slow store answering a few seconds per
/// statement would spend half the 10 s one and read as an outage at boot.
/// Published for the docs; constructed into every store alongside
/// [`STORE_CALL_TIMEOUT`] — both constants, never knobs: they bound a
/// degenerate store, not workload capacity.
pub const REPLAY_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// How often a delete ClickHouse acknowledged without running is sent (see
/// [`ClickhouseSchemaStore::delete`]). About one delete in 25 was lost with
/// eight running at the same moment, so five in a row means something else.
const DELETE_ATTEMPTS: u32 = 5;

/// The pause after a lost delete, times the attempt: long enough for the
/// mutation it collided with to finish.
const DELETE_RETRY_PAUSE: Duration = Duration::from_millis(20);

/// Whether an op runs under [`STORE_CALL_TIMEOUT`] or
/// [`REPLAY_READ_TIMEOUT`], the elapsed-outcome maps onto the error path
/// every caller already handles. The op name lands in the message for the
/// log/API trail only — values never do. One engine; unit tests reach it
/// with option durations because a `Duration` is an argument, never a
/// caller-visible knob.
async fn with_timeout_within<T>(
    bound: Duration,
    op: &'static str,
    fut: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    match tokio::time::timeout(bound, fut).await {
        Ok(result) => result,
        Err(_elapsed) => Err(format!(
            "registry store unreachable: '{op}' got no answer \
             within {bound:?}"
        )),
    }
}

/// One persisted registration (`registry-v1`).
///
/// `registered_at_ms` is written by the server (never read back as truth):
/// restore order is "oldest first", so a name re-registered twice ends on its
/// latest registration, the way Kafka's compacted config topic ends on the
/// last write. The write path stamps it from
/// [`ClickhouseSchemaStore::next_registered_at_ms`], which is strictly
/// increasing and never steps back with the host clock — the version column
/// of `ReplacingMergeTree` stays trustworthy through an NTP correction or a
/// VM migration, not just through same-millisecond writes.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct Registration {
    pub name: String,
    pub source: String,
    pub format: String,
    pub payload: String,
    pub registry_version: u16,
    pub registered_at_ms: u64,
}

impl Registration {
    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

/// Phase-1 shape of the two-phase replay fetch on Current tables: the
/// bounded metadata read (`payload_len` MATERIALIZED included, payload
/// excluded) that spends the byte budget server-side. The payload itself is
/// fetched only in phase 2 ([`ClickhouseSchemaStore::payloads_for`]), for
/// the rows the gate admits.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct ReplayMetaRow {
    pub name: String,
    pub source: String,
    pub format: String,
    pub registry_version: u16,
    pub registered_at_ms: u64,
    pub payload_len: u64,
}

/// Phase-2 pairing (name → payload) of the two-phase fetch. The row's
/// `registered_at_ms` rides with each payload: phase 2 fetches by
/// (name, timestamp), because a name alone admits a row that was
/// re-registered between the two phases — its new payload landing under
/// the old phase-1 metadata (the client-side budget re-check catches the
/// shape, but the pipe closes at the fetch itself).
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
struct NamePayload {
    name: String,
    registered_at_ms: u64,
    payload: String,
}

/// A replay gate. Four buckets, each conservative:
/// - `restorable`: this server wrote the row (known source) in a version it
///   knows how to read (a `yaml` payload) under a name the admin API accepts.
/// - `future_versioned`: written by a NEWER ClickGraph — never guessed at,
///   never crashed into.
/// - `unknown_source`: correct version, but produced by a writer this server
///   does not claim (`source != api-load` today). The version check wins over
///   the source check: a row from an unknown future server can be either
///   kind, and "future version" is the strictly safer refusal.
/// - `invalid_name`: a row of this server's own kind whose name the admin
///   endpoints would answer 400 (empty, control or invisible characters, over
///   512 bytes) — a hand-written row. Restoring it would register a schema
///   `DELETE /schemas/{name}` can never reach, and its name would reach the
///   log raw; the row is refused instead and named in a WARN with the SQL
///   that removes it.
pub struct ReplayGate {
    pub restorable: Vec<Registration>,
    pub future_versioned: Vec<Registration>,
    pub unknown_source: Vec<Registration>,
    pub invalid_name: Vec<Registration>,
}

/// Gate rows for boot replay (pure — unit-tested): registry version first,
/// then the writer source, then the name.
pub fn gate_for_replay(rows: Vec<Registration>) -> ReplayGate {
    let mut restorable = Vec::new();
    let mut future_versioned = Vec::new();
    let mut unknown_source = Vec::new();
    let mut invalid_name = Vec::new();
    for row in rows {
        if row.registry_version > REGISTRY_VERSION {
            future_versioned.push(row);
        } else if row.source != SOURCE_API_LOAD {
            unknown_source.push(row);
        } else if schema_name_error_if_any(&row.name).is_some() {
            invalid_name.push(row);
        } else {
            restorable.push(row);
        }
    }
    ReplayGate {
        restorable,
        future_versioned,
        unknown_source,
        invalid_name,
    }
}

/// Split replayable rows against the config-defined names (pure —
/// unit-tested).
///
/// `configured_names` are satisfied at boot by `initialize_global_schema`; a
/// persisted row under one of them is deliberately skipped: the config file
/// is declared intent, and after an upgrade that edits the file, stale
/// runtime registrations must not resurrect old shapes. This makes boot
/// resolution deterministic from static inputs alone.
pub fn partition_for_replay(
    rows: Vec<Registration>,
    configured_names: &[String],
) -> (Vec<Registration>, Vec<Registration>) {
    let mut to_restore = Vec::new();
    let mut shadowed = Vec::new();
    for row in rows {
        if configured_names.iter().any(|n| n == &row.name) {
            shadowed.push(row);
        } else {
            to_restore.push(row);
        }
    }
    (to_restore, shadowed)
}

// ------------------------------------------------- multi-instance refresh
//
// The stamp is the pre-existing `registered_at_ms` row field: strictly
// increasing per writing process and seeded from the table high-water mark
// at ensure time (see `next_registered_at_ms`), so no schema change is
// needed. It remains a wall-clock-derived stamp across replicas: two
// replicas can mint the same millisecond, and clock skew can order two
// writes differently than they happened. Ordering is therefore
// last-writer-wins by (stamp, name) — the same order the replay fetch
// already uses — and skew is a documented residual, not a solved problem:
// keep replica clocks NTP-synced. Ties at equal stamp for the same name
// resolve to "already applied" (skip), so a tied rewrite converges on
// whichever copy a replica applied first rather than flapping.

/// What this replica last applied (or deleted) for a schema name, by the
/// store row's `registered_at_ms` stamp. `Deleted` is a *local* marker
/// only — the store itself hard-deletes rows (see `delete_inner`), and
/// deletions propagate to other replicas by absence in a complete
/// re-read, not by tombstone rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppliedStamp {
    /// This replica applied (or itself wrote) the row at this stamp.
    Live(u64),
    /// This replica deleted the name when the store's newest row for it
    /// carried this stamp. A fetched row at or below it must not
    /// resurrect the schema here.
    Deleted(u64),
}

/// One refresh row's verdict (pure — unit-tested).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshDecision {
    Apply,
    SkipConfigured,
    SkipAlreadyApplied,
    SkipDeleted,
    SkipLiveWins,
}

/// Decide one fetched row against this replica's tracker (pure).
///
/// Precedence, in order: config-defined names are never overwritten by the
/// store; a stamp at or below the applied stamp is already applied (for a
/// `Live` marker) or was deleted at/after it (for a `Deleted` marker) —
/// this is the "live registration on this replica wins over older stored
/// rows" rule, and it also makes an older-stamped overwrite from a
/// clock-skewed replica lose; a newer stamp applies (last-writer-wins);
/// with no marker at all, a name that is already live locally keeps the
/// live registration (the background boot-replay skip-live rule — its
/// provenance is local or config, never this store), and a name that is
/// not live applies.
pub fn refresh_decision(
    row_stamp: u64,
    applied: Option<AppliedStamp>,
    live: bool,
    configured: bool,
) -> RefreshDecision {
    if configured {
        return RefreshDecision::SkipConfigured;
    }
    match applied {
        Some(AppliedStamp::Live(stamp)) if stamp >= row_stamp => {
            RefreshDecision::SkipAlreadyApplied
        }
        Some(AppliedStamp::Deleted(stamp)) if stamp >= row_stamp => RefreshDecision::SkipDeleted,
        Some(_) => RefreshDecision::Apply,
        None => {
            if live {
                RefreshDecision::SkipLiveWins
            } else {
                RefreshDecision::Apply
            }
        }
    }
}

/// Whether a replay fetch saw the whole table: every counted row was
/// fetched and none vanished between the metadata and payload reads.
/// Only a complete fetch may drive deletion reconciliation — on a
/// truncated fetch, absence proves nothing.
pub fn fetch_is_complete(fetch: &ReplayFetch) -> bool {
    fetch.total_rows as usize == fetch.fetched && fetch.vanished == 0
}

/// The newest stamp in a fetch, whatever bucket its row is in (0: no rows).
fn newest_stamp(fetch: &ReplayFetch) -> u64 {
    fetch
        .restorable
        .iter()
        .chain(&fetch.future_versioned)
        .chain(&fetch.unknown_source)
        .chain(&fetch.invalid_name)
        .map(|row| row.registered_at_ms)
        .max()
        .unwrap_or(0)
}

/// What one refresh cycle should change in memory (pure — unit-tested).
#[derive(Debug, Default)]
pub struct RefreshPlan {
    /// Rows to (re)load, in fetch order (oldest stamp first).
    pub apply: Vec<Registration>,
    /// Names to remove: locally `Live`-applied, absent from every bucket
    /// of a complete fetch, and not config-defined. Sorted for
    /// deterministic logs/tests.
    pub remove: Vec<String>,
}

/// Plan one refresh cycle (pure): apply = rows `refresh_decision` admits;
/// remove = absence-based deletion, only on a complete fetch. Presence in
/// ANY fetch bucket (restorable, future-versioned, unknown-source,
/// invalid-name) counts as present — a row this server cannot restore is
/// still a row another replica wrote, and deleting the local copy over it
/// would be wrong.
pub fn plan_refresh(
    applied: &HashMap<String, AppliedStamp>,
    configured: &HashSet<String>,
    live: &HashSet<String>,
    fetch: &ReplayFetch,
) -> RefreshPlan {
    let mut apply = Vec::new();
    for row in &fetch.restorable {
        let decision = refresh_decision(
            row.registered_at_ms,
            applied.get(&row.name).copied(),
            live.contains(&row.name),
            configured.contains(&row.name),
        );
        if decision == RefreshDecision::Apply {
            apply.push(row.clone());
        }
    }
    let mut remove = Vec::new();
    if fetch_is_complete(fetch) {
        let present: HashSet<&str> = fetch
            .restorable
            .iter()
            .chain(&fetch.future_versioned)
            .chain(&fetch.unknown_source)
            .chain(&fetch.invalid_name)
            .map(|row| row.name.as_str())
            .collect();
        for (name, stamp) in applied {
            if matches!(stamp, AppliedStamp::Live(_))
                && !present.contains(name.as_str())
                && !configured.contains(name)
            {
                remove.push(name.clone());
            }
        }
        remove.sort();
    }
    RefreshPlan { apply, remove }
}

// -------------------------------------------------------------------- store

/// The durable store strategy. A closed enum instead of a trait object: two
/// variants ship in v1, so calls stay concrete and monomorphic (no `dyn`
/// dispatch, no `async-trait` boxing); a third backend (file) is a new
/// variant plus an impl block.
pub enum SchemaStore {
    /// Persistence off — or the flag is set but this server mode has no
    /// ClickHouse client (the no-client server modes), which the spec falls
    /// back to "inert" on. Every method is a no-op through construction.
    Off,
    Clickhouse(Box<ClickhouseSchemaStore>),
}

impl SchemaStore {
    /// The one construction point: mode from the server config, client and
    /// role pool from whatever built `AppState` this boot. Stays log-quiet:
    /// the boot-time "no client in this server mode" notice belongs to
    /// `replay` (once per boot), and per-request constructions must not
    /// spam it. The role pool rides along (`None` when this server mode has
    /// none) so the endpoint-level `role` can resolve through the same
    /// pools `/query` uses; boot replay itself never touches it.
    pub fn from_parts(
        mode: SchemaPersistenceMode,
        clickhouse_client: Option<Client>,
        role_pool: Option<std::sync::Arc<RoleConnectionPool>>,
    ) -> Self {
        if mode == SchemaPersistenceMode::Clickhouse {
            return match clickhouse_client {
                Some(client) => SchemaStore::Clickhouse(Box::new(
                    ClickhouseSchemaStore::with_role_pool(client, role_pool),
                )),
                None => SchemaStore::Off,
            };
        }
        SchemaStore::Off
    }

    /// The ClickHouse store behind this enum, if any. The refresh loop and
    /// boot replay reach the tracker through here; `Off` has no tracker
    /// because nothing was ever persisted or applied through it.
    pub(crate) fn clickhouse_store(&self) -> Option<&ClickhouseSchemaStore> {
        match self {
            SchemaStore::Off => None,
            SchemaStore::Clickhouse(store) => Some(store.as_ref()),
        }
    }

    /// Persist a YAML registration. `Err` = the store refused — the
    /// registration itself already succeeded in memory (the caller reports
    /// `persisted: false`). `Ok(())` = the row is stored (or the store is
    /// `Off`, which no-ops by construction). `role` names a ClickHouse RBAC
    /// role for the write (resolved through the server's role pool); `None`
    /// or an unwired pool keeps the store's default client.
    pub async fn save_yaml(
        &self,
        name: &str,
        yaml: &str,
        role: Option<&str>,
    ) -> Result<(), String> {
        match self {
            SchemaStore::Off => Ok(()),
            SchemaStore::Clickhouse(store) => {
                store
                    .upsert(name, SOURCE_API_LOAD, FORMAT_YAML, yaml.to_string(), role)
                    .await
            }
        }
    }

    /// Remove a registration row. Returns `Ok(true)` when the row is gone:
    /// the ClickHouse store reports success even when the name never had a
    /// row (`DELETE FROM` matches nothing there) — the end state is the same,
    /// so callers treat both as "not persisted anymore", not as an error.
    /// `role` resolves the same way [`SchemaStore::save_yaml`]'s does; the
    /// `Off` store answers `Ok(false)` (nothing was ever persisted there)
    /// so a memory-path DELETE can still report `persisted: false` honestly.
    pub async fn delete(&self, name: &str, role: Option<&str>) -> Result<bool, String> {
        match self {
            SchemaStore::Off => Ok(false),
            SchemaStore::Clickhouse(store) => store.delete(name, role).await,
        }
    }

    /// Whether a row with this exact name exists. The store-only half of
    /// `DELETE /schemas/{name}`: a failed-at-replay row is remembered by the
    /// store but not loaded into memory, and the boot WARN advertises that
    /// endpoint as its escape hatch — the probe keeps that promise honest
    /// instead of answering 404 for a name that only lives in the store.
    pub async fn exists(&self, name: &str) -> Result<bool, String> {
        match self {
            SchemaStore::Off => Ok(false),
            SchemaStore::Clickhouse(store) => store.exists(name).await,
        }
    }

    /// Boot replay's one read, bounded on BOTH budgets: at most `max_rows`
    /// oldest-first rows whose cumulative payload size also stays within
    /// `max_bytes`. Restoring everything a compartment-compromised or runaway
    /// client ever persisted, unbounded, converts a one-time write burst into
    /// a per-restart cost that can push boot past any readiness window — and
    /// the bound must hold at the fetch itself, not only after the bytes are
    /// already in memory: the select below stops at the cumulative payload
    /// budget inside ClickHouse (a window sum over the replay order), so the
    /// byte budget bounds what a boot restores (the server's peak memory while
    /// fetching is a small multiple of it: phase 2 reads whole parts). Total
    /// rows beyond either cap are counted in [`ReplayFetch`] so the caller
    /// can warn with exact numbers.
    pub async fn load_replay_rows(
        &self,
        max_rows: usize,
        max_bytes: u64,
    ) -> Result<ReplayFetch, String> {
        match self {
            SchemaStore::Off => Ok(ReplayFetch::default()),
            SchemaStore::Clickhouse(store) => store.load_replay_rows(max_rows, max_bytes).await,
        }
    }
}

/// A single bounded replay read.
#[derive(Debug, Default)]
pub struct ReplayFetch {
    /// Current-version, api-load rows, oldest first, within both budgets.
    pub restorable: Vec<Registration>,
    /// Rows whose `registry_version` is newer than this server (never
    /// restored; the store warns with each name at fetch time). Their
    /// payload is not fetched on Current tables (nobody reads it; on Legacy
    /// tables the single-phase select materializes it, as before — see
    /// `load_replay_rows`).
    pub future_versioned: Vec<Registration>,
    /// Current-version rows whose `source` this server does not claim
    /// (`!= api-load`) — never restored either: the writer is unknown, and
    /// unknown writers' payloads are never guessed at. The store warns with
    /// each name and source at fetch time. Same payload note as
    /// `future_versioned`.
    pub unknown_source: Vec<Registration>,
    /// Current-version api-load rows whose name the admin API refuses (see
    /// [`ReplayGate`]) — never restored; the store warns with each name.
    pub invalid_name: Vec<Registration>,
    /// Deduped rows in the table (`FINAL` count) — rows beyond either
    /// budget were never fetched, so this may exceed the vectors' lengths.
    pub total_rows: u64,
    /// Rows the budgeted metadata read returned (`restorable +
    /// future_versioned + unknown_source + invalid_name + vanished`): the
    /// rows within both budgets, whatever became of them afterwards. A row
    /// that vanished between the two reads is still a fetched row — it just
    /// has no payload to restore — so it is counted here and in `vanished`,
    /// never as one the budget left out.
    pub fetched: usize,
    /// Rows the payload pass lost to a concurrent delete or re-register
    /// between the metadata read and the payload read (Current tables only).
    pub vanished: usize,
}

/// What the registry's table is capable of (probed once per process):
/// `Current` carries the `payload_len` column (a MATERIALIZED byte length)
/// and gets the two-phase replay fetch; `Legacy` is any table provisioned
/// without it — by an older server or a hand-written DDL — kept fully
/// working through the single-phase fetch (`load_replay_rows_inner`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TableLayout {
    Legacy,
    Current,
}

/// ClickHouse-backed store. Statement text is fixed; every operator-supplied
/// value rides in as a bound parameter — schema names are operator input and
/// are never interpolated into SQL text.
pub struct ClickhouseSchemaStore {
    /// The default client: boot replay and every role-less op. Built with
    /// `wait_end_of_query` so its DDL answers before the next step runs.
    client: Client,
    /// Role pools for role-scoped writes (`role` on the two registry
    /// endpoints), resolved exactly like `/query` resolves its role. `None`
    /// keeps every write on the default client.
    role_pool: Option<std::sync::Arc<RoleConnectionPool>>,
    /// One-time table preparation. `None` = not yet ensured; a *failed*
    /// ensure stays `None` and the next op retries it, so a least-privilege
    /// boot (no CREATE grant, table absent) degrades its first ops but
    /// recovers on the first op after the table appears — including a
    /// role-privileged one. The mutex serializes the DDL/probe pair so it
    /// runs once per process on success: issuing a CREATE before every op
    /// (the previous design) both blocked the hot path on its mutex and
    /// raced concurrent first-boot registrations against the metadata.
    table_prepared: tokio::sync::Mutex<Option<TableLayout>>,
    /// Floor for `registered_at_ms`: the table's high-water mark at ensure
    /// time, raised by every write this process makes (see
    /// [`ClickhouseSchemaStore::next_registered_at_ms`]).
    registered_at_floor: AtomicU64,
    /// Per-name applied stamps for multi-instance refresh (see
    /// [`AppliedStamp`]): written by this store's own upserts/deletes, by
    /// boot replay's successful restores, and by refresh cycles. Keyed by
    /// schema name; `Deleted` markers are one tiny entry per distinct name
    /// deleted during this process's life, replaced by `Live` if the name
    /// is ever re-applied (refresh prunes a `Live` entry only when it
    /// removes the schema by absence).
    applied_stamps: tokio::sync::Mutex<HashMap<String, AppliedStamp>>,
    /// Names declared by the config file at boot (captured by boot replay
    /// before it restores anything): the store never overwrites or removes
    /// these. Empty until boot replay runs.
    configured_names: tokio::sync::Mutex<HashSet<String>>,
    /// Per-instance op bounds, defaulting to the module constants: the
    /// production paths run the shipped values; unit tests reach the same
    /// call sites with short bounds instead of a free fn that ignores the
    /// store — a test must go red if a call site ever bypasses the bound.
    call_bound: Duration,
    replay_bound: Duration,
}

impl ClickhouseSchemaStore {
    pub fn new(client: Client) -> Self {
        Self::with_role_pool(client, None)
    }

    /// DDL must not be fire-and-forget here: a store that answers before
    /// its table exists makes the first registration racy.
    pub fn with_role_pool(
        client: Client,
        role_pool: Option<std::sync::Arc<RoleConnectionPool>>,
    ) -> Self {
        Self {
            client: client.clone().with_option("wait_end_of_query", "1"),
            role_pool,
            table_prepared: tokio::sync::Mutex::new(None),
            registered_at_floor: AtomicU64::new(0),
            applied_stamps: tokio::sync::Mutex::new(HashMap::new()),
            configured_names: tokio::sync::Mutex::new(HashSet::new()),
            call_bound: STORE_CALL_TIMEOUT,
            replay_bound: REPLAY_READ_TIMEOUT,
        }
    }

    /// The bounded call a store op makes: the same
    /// [`with_timeout_within`] engine the replay read uses, with this
    /// store's per-call duration. Tests construct a store with short
    /// bounds so a wedged route surfaces in milliseconds instead of the
    /// (deliberate, no-knob) 10 s.
    async fn bound_call<T>(
        &self,
        op: &'static str,
        fut: impl Future<Output = Result<T, String>>,
    ) -> Result<T, String> {
        with_timeout_within(self.call_bound, op, fut).await
    }

    /// The client a store write runs under. `None` keeps the default client
    /// (round-1 behavior, `wait_end_of_query` included); a role resolves
    /// through the role pool exactly as `/query` does, with the same
    /// `wait_end_of_query` discipline layered on the per-role client so
    /// first-use DDL stays synchronous. Boot replay deliberately never
    /// resolves a role: a read-only default user must be able to restore.
    async fn client_for_write(&self, role: Option<&str>) -> Client {
        match (role, &self.role_pool) {
            (None, _) | (Some(_), None) => self.client.clone(),
            (Some(role), Some(pool)) => pool
                .get_client(Some(role))
                .await
                .with_option("wait_end_of_query", "1"),
        }
    }

    /// Create the registry table once per process (idempotent by virtue of
    /// `IF NOT EXISTS`). `Err` is not fatal by itself — a least-privilege
    /// user may lack the CREATE grant while the table exists.
    async fn try_create_table(&self, client: &Client) -> Result<(), String> {
        // `payload_len` rides on fresh tables: a MATERIALIZED byte length the
        // replay fetch uses to bound its payload transfer without touching
        // the payloads at all (the two-phase fetch below). Appended last so a
        // full-width insert's column order is unchanged; MATERIALIZED
        // columns are never part of an insert.
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {REGISTRY_TABLE} (\
             name String, \
             source LowCardinality(String), \
             format LowCardinality(String), \
             payload String, \
             registry_version UInt16, \
             registered_at_ms UInt64, \
             payload_len UInt64 MATERIALIZED length(payload)\
             ) ENGINE = ReplacingMergeTree(registered_at_ms) ORDER BY name"
        );
        client
            .query(&create)
            .execute()
            .await
            .map(|_| ())
            .map_err(|e| format!("registry table create failed: {e}"))
    }

    /// One cheap probe pair answers both "does the table exist (and can we
    /// read it)" and "which layout" without depending on `system.columns`
    /// (some hardened setups restrict system tables). The LIMIT 0 on the
    /// column probe keeps it metadata-only.
    async fn detect_layout(&self, client: &Client) -> Result<TableLayout, String> {
        match client
            .query(&format!("SELECT payload_len FROM {REGISTRY_TABLE} LIMIT 0"))
            .execute()
            .await
        {
            Ok(_) => Ok(TableLayout::Current),
            Err(_) => client
                .query(&format!("SELECT name FROM {REGISTRY_TABLE} LIMIT 0"))
                .execute()
                .await
                .map(|_| TableLayout::Legacy)
                .map_err(|e| format!("registry table probe failed: {e}")),
        }
    }

    /// Prepare the registry table exactly once per process. The CREATE is
    /// attempted first; when it fails (no CREATE grant, in-flight DDL, DDL
    /// contention) the read probe decides whether the table already exists —
    /// the least-privilege path a DBA-provisioned table takes, and the
    /// reason a server whose user cannot CREATE still boots, replays, and
    /// persists. The ensure succeeds only when the table reads AND the
    /// monotonic clock seeds from it: a success is cached for the process's
    /// lifetime, and a failed seed, like a failed create/probe pair, stays
    /// uncached and is retried by the next op — otherwise a floor of 0 (or
    /// whatever a warned seed left) would be frozen into the process and a
    /// re-registration of an old name could stamp a row BELOW the table's
    /// high-water mark with `persisted: true`, which a restart then serves.
    async fn ensure_table(&self, client: &Client) -> Result<TableLayout, String> {
        let mut prepared = self.table_prepared.lock().await;
        if let Some(layout) = *prepared {
            return Ok(layout);
        }

        let create = self.try_create_table(client).await;
        match self.detect_layout(client).await {
            Ok(layout) => match self.seed_registered_at_floor(client).await {
                Ok(()) => {
                    *prepared = Some(layout);
                    Ok(layout)
                }
                Err(seed_err) => Err(format!(
                    "registry registered-at seed failed: {seed_err}\n\
                     (the table answered its probe; the high-water read \
                      did not - the write's registered_at_ms floor must \
                      not be assumed 0)"
                )),
            },
            Err(probe_err) => match create {
                Ok(()) => Err(probe_err),
                Err(create_err) => Err(format!("{create_err} (table probe: {probe_err})")),
            },
        }
    }

    /// Raise the monotonic floor to the table's high-water mark, so values
    /// this process writes are never below what any earlier process wrote —
    /// the fix for a host clock that stepped back between boots. `max` with
    /// the floor is read over all parts (no `FINAL`): any part's value can
    /// only raise it, and a higher floor is always safe. An unreadable
    /// high-water mark is an ERROR, not a warning: the floor is load-bearing
    /// (a row stamped below the table high-water can win `ReplacingMergeTree`'s
    /// collapse against every row written after it), so the ensure that owns
    /// this read must not cache itself past the failure.
    async fn seed_registered_at_floor(&self, client: &Client) -> Result<(), String> {
        client
            .query(&format!(
                "SELECT max(registered_at_ms) FROM {REGISTRY_TABLE}"
            ))
            .fetch_one::<u64>()
            .await
            .map(|high_water| {
                self.registered_at_floor
                    .fetch_max(high_water, Ordering::Relaxed);
            })
            .map_err(|e| format!("the table's registered-at high-water mark is unreadable ({e})"))
    }

    /// Strictly increasing, even when the host clock steps back: each call
    /// returns `max(now, floor + 1)` under a CAS loop, so a boot whose clock
    /// regressed writes values above the table's high-water mark instead of
    /// randomly losing `ReplacingMergeTree`'s collapse to an old row. Within
    /// one boot the values can only rise (`floor` is carried by every
    /// successful CAS). The `+1` saturates: a hand-edited row with
    /// `registered_at_ms = u64::MAX` must fold the floor to a standstill,
    /// not wrap it to 0 (a release-mode overflow would).
    fn next_registered_at_ms(&self) -> u64 {
        let now = Registration::now_ms();
        let mut current = self.registered_at_floor.load(Ordering::Relaxed);
        loop {
            let next = if now > current {
                now
            } else {
                current.saturating_add(1)
            };
            match self.registered_at_floor.compare_exchange(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return next,
                Err(actual) => current = actual,
            }
        }
    }

    /// Keep this process's next stamps above every stamp seen in the store.
    /// Another replica's clock can be ahead; without this, a row written here
    /// afterwards would carry a lower stamp and lose to the older row, while
    /// the caller is told it was persisted.
    fn raise_registered_at_floor(&self, seen: u64) {
        self.registered_at_floor.fetch_max(seen, Ordering::Relaxed);
    }

    // ------------------------------------------------------- refresh tracker

    /// Record that this replica now serves the store row `name` at `stamp`
    /// (own upsert, boot-replay restore, or refresh apply). Own upserts
    /// record here so a later refresh re-reading that same row is an
    /// idempotent skip, not a reload.
    pub(crate) async fn record_applied(&self, name: &str, stamp: u64) {
        self.applied_stamps
            .lock()
            .await
            .insert(name.to_string(), AppliedStamp::Live(stamp));
    }

    /// Record a local delete: the marker blocks resurrection from a stale
    /// fetch snapshot taken before the delete landed in the store.
    pub(crate) async fn record_deleted(&self, name: &str, stamp: u64) {
        self.applied_stamps
            .lock()
            .await
            .insert(name.to_string(), AppliedStamp::Deleted(stamp));
    }

    /// Drop a name's tracker entry (refresh confirmed it absent from a
    /// complete fetch and removed it locally; a future registration of the
    /// name then applies from scratch).
    pub(crate) async fn prune_applied(&self, name: &str) {
        self.applied_stamps.lock().await.remove(name);
    }

    /// Boot replay's capture of the config-declared names (taken before any
    /// restore, so only config-file schemas are in it).
    pub(crate) async fn note_configured_names(&self, names: &[String]) {
        *self.configured_names.lock().await = names.iter().cloned().collect();
    }

    pub(crate) async fn applied_snapshot(&self) -> HashMap<String, AppliedStamp> {
        self.applied_stamps.lock().await.clone()
    }

    pub(crate) async fn configured_snapshot(&self) -> HashSet<String> {
        self.configured_names.lock().await.clone()
    }

    async fn upsert(
        &self,
        name: &str,
        source: &str,
        format: &str,
        payload: String,
        role: Option<&str>,
    ) -> Result<(), String> {
        self.bound_call("registry upsert", async {
            self.upsert_inner(name, source, format, payload, role).await
        })
        .await
    }

    async fn upsert_inner(
        &self,
        name: &str,
        source: &str,
        format: &str,
        payload: String,
        role: Option<&str>,
    ) -> Result<(), String> {
        let client = self.client_for_write(role).await;
        self.ensure_table(&client).await?;
        let stamp = self.next_registered_at_ms();
        let row = Registration {
            name: name.to_string(),
            source: source.to_string(),
            format: format.to_string(),
            payload,
            registry_version: REGISTRY_VERSION,
            registered_at_ms: stamp,
        };
        let mut insert = client
            .insert(REGISTRY_TABLE)
            .map_err(|e| format!("registry insert failed: {e}"))?;
        insert
            .write(&row)
            .await
            .map_err(|e| format!("registry insert failed: {e}"))?;
        insert
            .end()
            .await
            .map_err(|e| format!("registry insert failed: {e}"))?;
        // This replica wrote (and serves) exactly this row: a refresh
        // re-reading it must skip, not reload. Recorded only on success —
        // a failed write leaves the tracker at the previous stamp.
        self.record_applied(name, stamp).await;
        Ok(())
    }

    /// Whether a row with this exact name exists (deduped read via
    /// `FINAL`). Deliberately does **not** `ensure_table`: probing a name on
    /// a database that never registered anything must answer "no", not
    /// create the table — write-on-read would turn every failed DELETE
    /// probe into a DDL side effect. A missing table errors; the caller
    /// treats that as `false` (nothing was ever persisted there).
    pub async fn exists(&self, name: &str) -> Result<bool, String> {
        self.bound_call("registry exists probe", self.exists_inner(name))
            .await
    }

    async fn exists_inner(&self, name: &str) -> Result<bool, String> {
        let count: u64 = self
            .client
            .query(&format!(
                "SELECT count() FROM {REGISTRY_TABLE} FINAL WHERE name = ?"
            ))
            .bind(name.to_string())
            .fetch_one::<u64>()
            .await
            .map_err(|e| format!("registry read failed: {e}"))?;
        Ok(count > 0)
    }

    /// `FINAL` collapses superseded rows of the same name to the last write
    /// (ReplacingMergeTree's compaction, read live — the same idiom the
    /// legacy `graph_catalog` read uses). The version column
    /// (`registered_at_ms`) makes the collapse deterministic: two same-name
    /// writes can land in the same millisecond, and — with the monotonic
    /// stamping of [`ClickhouseSchemaStore::next_registered_at_ms`] — a
    /// clock that stepped back cannot hand the collapse to an older row.
    ///
    /// Both budgets bound the fetch itself, whatever the table's layout:
    /// the byte cap cuts inside the statement, before any payload
    /// transfer, and a boot with a 64 MiB budget pulls at most 64 MiB of
    /// payload over the wire, whatever the table holds — the cap cannot be
    /// outflanked by a fat table. Rows beyond either cap are counted in
    /// `total_rows` vs `fetched`, never silently dropped.
    ///
    /// Two fetch shapes (layout detected once per process at
    /// [`ensure_table`]):
    /// - Current tables (`payload_len` column): a **two-phase** fetch. Phase
    ///   1 reads only metadata plus `payload_len` — no payload crosses the
    ///   wire — and spends the byte budget server-side with a cumulative
    ///   `sum(payload_len)` window over the replay order. Phase 2 fetches
    ///   payloads (by bound name) for the rows that can actually restore.
    ///   Future-versioned and foreign-sourced rows spend budget but never
    ///   pay the payload transfer, and the server reads payloads only for the
    ///   rows that can restore (a 300-row × 900 KiB table peaked at ~1.13 GiB
    ///   server-side with the single-phase read, ~180 MiB at a 64 MiB budget
    ///   with this one).
    /// - Legacy tables: the single-phase select that reads payload with the
    ///   metadata (`sum(length(payload))` window), exactly as earlier
    ///   versions of this module did — a provisioned table keeps working,
    ///   with the older memory profile.
    ///
    /// Budget spend stays shared by every fetched row kind in both shapes:
    /// the bound is on boot work, not only on restoration.
    pub async fn load_replay_rows(
        &self,
        max_rows: usize,
        max_bytes: u64,
    ) -> Result<ReplayFetch, String> {
        with_timeout_within(
            self.replay_bound,
            "registry replay read",
            self.load_replay_rows_inner(max_rows, max_bytes),
        )
        .await
    }

    async fn load_replay_rows_inner(
        &self,
        max_rows: usize,
        max_bytes: u64,
    ) -> Result<ReplayFetch, String> {
        let layout = self.ensure_table(&self.client).await?;

        // Count first so "N rows skipped over the budget" is an exact
        // statement, not a guess. Two small reads instead of one unbounded
        // one: the count on FINAL is cheap on this table (one row per
        // registration, boot-time only), and the select below then bounds
        // payload transfer regardless of what is in the table.
        let total_rows: u64 = self
            .client
            .query(&format!("SELECT count() FROM {REGISTRY_TABLE} FINAL"))
            .fetch_one::<u64>()
            .await
            .map_err(|e| format!("registry read failed: {e}"))?;

        // Phase 1 (both layouts): the budgeted, ordered row set. A Current
        // table reads metadata + payload_len only and hands the payloads to
        // phase 2; a Legacy table reads payload along with the metadata —
        // the one shape change between them.
        let mut rows: Vec<Registration> = match layout {
            TableLayout::Current => {
                let select = format!(
                    "SELECT name, source, format, registry_version, \
                     registered_at_ms, payload_len FROM (\
                     SELECT name, source, format, registry_version, \
                            registered_at_ms, payload_len, \
                            sum(payload_len) OVER (ORDER BY registered_at_ms, \
                             name) AS cum_bytes \
                     FROM {REGISTRY_TABLE} FINAL\
                     ) WHERE cum_bytes <= {max_bytes} \
                     ORDER BY registered_at_ms, name LIMIT {max_rows}"
                );
                let meta: Vec<ReplayMetaRow> = self
                    .client
                    .query(&select)
                    .fetch_all::<ReplayMetaRow>()
                    .await
                    .map_err(|e| format!("registry read failed: {e}"))?;
                // Payloads are not known yet (phase 2 fills them, restorable
                // rows only); the gate runs on the metadata columns, which
                // is all it consults.
                meta.into_iter()
                    .map(|meta| Registration {
                        name: meta.name,
                        source: meta.source,
                        format: meta.format,
                        payload: String::new(),
                        registry_version: meta.registry_version,
                        registered_at_ms: meta.registered_at_ms,
                    })
                    .collect()
            }
            TableLayout::Legacy => {
                let select = format!(
                    "SELECT name, source, format, payload, registry_version, \
                     registered_at_ms FROM (\
                     SELECT name, source, format, payload, registry_version, \
                            registered_at_ms, \
                            sum(length(payload)) OVER (ORDER BY registered_at_ms, \
                             name) AS cum_bytes \
                     FROM {REGISTRY_TABLE} FINAL\
                     ) WHERE cum_bytes <= {max_bytes} \
                     ORDER BY registered_at_ms, name LIMIT {max_rows}"
                );
                self.client
                    .query(&select)
                    .fetch_all::<Registration>()
                    .await
                    .map_err(|e| format!("registry read failed: {e}"))?
            }
        };

        let mut gate = gate_for_replay(std::mem::take(&mut rows));
        for row in &gate.invalid_name {
            log::warn!(
                "registry row '{}' has a name the admin API refuses (empty, \
                 control or invisible characters, or over {MAX_SCHEMA_NAME_LEN} \
                 bytes), so it is not restored and DELETE /schemas/{{name}} \
                 cannot reach it; remove it with ALTER TABLE {REGISTRY_TABLE} \
                 DELETE WHERE name = <that name>",
                log_safe(&row.name)
            );
        }
        for row in &gate.future_versioned {
            log::warn!(
                "registry row '{}' was written by registry_version {} \
                 (newer than this server's {REGISTRY_VERSION}); skipping it",
                log_safe(&row.name),
                row.registry_version
            );
        }
        for row in &gate.unknown_source {
            log::warn!(
                "registry row '{}' was written by an unclaimed source '{}' \
                 (this server restores only '{SOURCE_API_LOAD}') — skipping it",
                log_safe(&row.name),
                log_safe(&row.source)
            );
        }

        // Rows the budgeted metadata read returned, before any of them is
        // lost to the payload pass below.
        let fetched = gate.restorable.len()
            + gate.future_versioned.len()
            + gate.unknown_source.len()
            + gate.invalid_name.len();
        let mut vanished = 0usize;

        // Phase 2 (Current tables only): payload transfer for the rows the
        // gate admits — the only rows whose payload anyone reads. A name
        // that vanished between the two reads (a concurrent delete or
        // rewrite) is dropped with an exact WARN rather than restored
        // empty; rows beyond the budget were never in phase 1 at all.
        if matches!(layout, TableLayout::Current) {
            let payloads = self.payloads_for(&gate.restorable).await?;
            let mut with_payload = Vec::with_capacity(gate.restorable.len());
            for row in std::mem::take(&mut gate.restorable) {
                match payloads.get(&(row.name.clone(), row.registered_at_ms)) {
                    Some(payload) => {
                        let mut row = row;
                        row.payload = payload.clone();
                        with_payload.push(row);
                    }
                    None => {
                        vanished += 1;
                        log::warn!(
                            "registry row '{}' vanished or was rewritten \
                             between the replay's metadata and payload \
                             reads; not restored this boot",
                            log_safe(&row.name)
                        );
                    }
                }
            }
            gate.restorable = with_payload;
            if vanished > 0 {
                log::warn!(
                    "replay's payload pass lost {vanished} row(s) to \
                     concurrent changes"
                );
            }
        }

        Ok(ReplayFetch {
            fetched,
            restorable: gate.restorable,
            future_versioned: gate.future_versioned,
            unknown_source: gate.unknown_source,
            invalid_name: gate.invalid_name,
            total_rows,
            vanished,
        })
    }

    /// Phase 2 of the two-phase fetch: payloads for exactly these rows, by
    /// bound (name, registered_at_ms) pairs — names and timestamps are
    /// operator input, never interpolated into SQL text. The pair list is
    /// capped by phase 1's `max_rows`, so the statement stays small however
    /// fat the table is. The timestamp in every key is what closes a
    /// re-register between the two phases: a name whose row now carries a
    /// newer timestamp no longer matches, so the vanishing logic below
    /// (drop, WARN, exact count) instead restores nothing, and a later boot
    /// replays the rewrite — never the rewrite's payload under the old
    /// metadata's timestamp.
    async fn payloads_for(
        &self,
        rows: &[Registration],
    ) -> Result<HashMap<(String, u64), String>, String> {
        if rows.is_empty() {
            return Ok(HashMap::new());
        }
        let pairs_sql = rows.iter().map(|_| "(?, ?)").collect::<Vec<_>>().join(", ");
        let mut query = self.client.query(&format!(
            "SELECT name, registered_at_ms, payload FROM {REGISTRY_TABLE} FINAL \
             WHERE (name, registered_at_ms) IN ({pairs_sql})"
        ));
        for row in rows {
            query = query.bind(row.name.clone()).bind(row.registered_at_ms);
        }
        let pairs: Vec<NamePayload> = query
            .fetch_all::<NamePayload>()
            .await
            .map_err(|e| format!("registry read failed: {e}"))?;
        Ok(pairs
            .into_iter()
            .map(|pair| ((pair.name, pair.registered_at_ms), pair.payload))
            .collect())
    }

    /// Removes the name's rows and checks that they are gone, because
    /// ClickHouse can acknowledge a delete it never ran: when two mutations
    /// reach a table at the same moment, the later one can be applied first
    /// and the earlier one then counts as done (ClickHouse#124167). The admin
    /// gate keeps one server's deletes apart, not those of two servers
    /// sharing a registry. A surviving row is deleted again, up to
    /// [`DELETE_ATTEMPTS`] times, and is an error after that: the next boot
    /// would restore it.
    ///
    /// Only rows up to the newest stamp the name had when the delete began
    /// are deleted and checked, so a retry cannot remove what another server
    /// registered since. The stamp and the check read as the default user,
    /// the one boot replay reads as.
    ///
    /// Success is reported even when the name has no row (an idempotent end
    /// state), and note the write-on-read surprise: on a database where
    /// nothing was ever registered, this creates the (empty) registry table.
    /// `role` resolves the write client (see
    /// [`ClickhouseSchemaStore::client_for_write`]).
    pub async fn delete(&self, name: &str, role: Option<&str>) -> Result<bool, String> {
        self.bound_call("registry delete", self.delete_inner(name, role))
            .await
    }

    async fn delete_inner(&self, name: &str, role: Option<&str>) -> Result<bool, String> {
        let client = self.client_for_write(role).await;
        self.ensure_table(&client).await?;
        // `max` over no rows is 0: nothing to outlive the delete.
        let newest: u64 = self
            .client
            .query(&format!(
                "SELECT max(registered_at_ms) FROM {REGISTRY_TABLE} WHERE name = ?"
            ))
            .bind(name.to_string())
            .fetch_one()
            .await
            .map_err(|e| format!("registry read before the delete failed: {e}"))?;
        for attempt in 1..=DELETE_ATTEMPTS {
            Self::send_delete(&client, name, newest).await?;
            // Without `FINAL`: a newer row must not hide a surviving one.
            let survivors: u64 = self
                .client
                .query(&format!(
                    "SELECT count() FROM {REGISTRY_TABLE} \
                     WHERE name = ? AND registered_at_ms <= ?"
                ))
                .bind(name.to_string())
                .bind(newest)
                .fetch_one()
                .await
                .map_err(|e| format!("registry read after the delete failed: {e}"))?;
            if survivors == 0 {
                // Local deletion marker at the newest stamp the delete
                // removed: a refresh holding a pre-delete fetch snapshot
                // must not resurrect the name from it. (Other replicas
                // learn of the delete by absence in a complete re-read;
                // the store row itself stays hard-deleted, as before.)
                self.record_deleted(name, newest).await;
                return Ok(true);
            }
            log::warn!(
                "ClickHouse acknowledged the delete of the stored row for \
                 schema '{}' but the row is still there (attempt {attempt} of \
                 {DELETE_ATTEMPTS})",
                log_safe(name)
            );
            tokio::time::sleep(DELETE_RETRY_PAUSE * attempt).await;
        }
        Err(format!(
            "registry delete was acknowledged {DELETE_ATTEMPTS} times but the \
             row is still there"
        ))
    }

    /// One delete of the name's rows up to `newest`: `DELETE FROM`
    /// (lightweight delete) first, and the mutation-based `ALTER TABLE ...
    /// DELETE` for servers that disable lightweight deletes. Both wait for
    /// ClickHouse to report the delete as done.
    async fn send_delete(client: &Client, name: &str, newest: u64) -> Result<(), String> {
        let lightweight = client
            .query(&format!(
                "DELETE FROM {REGISTRY_TABLE} WHERE name = ? AND registered_at_ms <= ?"
            ))
            .bind(name.to_string())
            .bind(newest)
            .with_option("wait_end_of_query", "1")
            .execute()
            .await;
        if lightweight.is_ok() {
            return Ok(());
        }
        client
            .query(&format!(
                "ALTER TABLE {REGISTRY_TABLE} DELETE \
                 WHERE name = ? AND registered_at_ms <= ?"
            ))
            .bind(name.to_string())
            .bind(newest)
            .with_option("mutations_sync", "1")
            .execute()
            .await
            .map_err(|e| format!("registry delete failed: {e}"))
    }
}

// -------------------------------------------------------------- write paths

/// What `POST /schemas/load` reports about durability. `persisted` is the
/// round-1 field, unchanged; `unrestorable_reason` is additive (upgrades
/// only ever add fields — old clients ignore it, the off-mode body stays
/// byte-identical): when set, the caller emits `restorable: false` next to
/// `persisted: true`, for a row that stored fine but can never boot-restore
/// under the current configuration.
pub struct PersistOutcome {
    pub persisted: bool,
    /// `None` = ordinary restorable row (no extra response fields).
    pub unrestorable_reason: Option<String>,
}

/// The deterministic part of "can this row ever restore": a single payload
/// whose own bytes already exceed the byte budget spends more than the
/// whole budget by itself (the cumulative window sums over its own row),
/// so no boot's fetch can admit it. Config-shadowing of a configured name
/// is deliberately NOT predicted here — the config file can change between
/// now and the next boot, and boot replay's `config-shadowed` bucket (spec
/// §Replay) is the authoritative, documented resolution for it. The
/// response states what this server guarantees, not a guess about future
/// operator edits.
fn unrestorable_reason_if_any(yaml_len: usize, max_bytes: u64) -> Option<String> {
    (yaml_len as u64 > max_bytes).then(|| {
        format!(
            "payload of {yaml_len} bytes exceeds CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES \
             ({max_bytes}); the stored row can never be fetched at boot under \
             the current configuration"
        )
    })
}

/// Persist after a successful `POST /schemas/load`.
///
/// Takes the server's one shared store (`AppState.schema_store`) — hoisting
/// the instance is what makes the table-preparation ensure per process
/// instead of per request. The config rides along to keep the observable
/// contract exact: with `clickhouse` mode on a server that carries no
/// ClickHouse client (the embedded and other no-client modes — see
/// `run_server`'s `AppState` construction), the answer is
/// `Some(persisted: false)` with a debug trail — the attempt was real, the
/// mode just has nothing to persist into — while a genuinely disabled mode
/// answers `None` so the response body stays byte-identical to a server
/// without the feature.
///
/// `None` = persistence is off (the caller must leave the response body
/// byte-identical to a server without the feature). `Some` = the attempt
/// happened; `persisted` says whether the store took the row. Store
/// failures degrade to `persisted: false` plus a WARN: the schema itself
/// is live either way, and a flaky store must not make the registration
/// API flaky. `role` is the optional ClickHouse RBAC role for the store
/// write (`role` on the request body); boot replay never uses it.
pub async fn persist_yaml_after_load(
    config: &ServerConfig,
    store: &SchemaStore,
    schema_name: &str,
    yaml_content: &str,
    role: Option<&str>,
) -> Option<PersistOutcome> {
    match (config.schema_persistence, store) {
        (SchemaPersistenceMode::Off, _) => None,
        // `clickhouse` mode but no client in this server mode: the shared
        // store is `Off` by construction (`from_parts`). Per-request paths
        // must not re-WARN (boot's `replay` logged the condition once); a
        // persisted:false response is the contract surface, debug keeps the
        // trail for support.
        (SchemaPersistenceMode::Clickhouse, SchemaStore::Off) => {
            log::debug!(
                "schema persistence: no ClickHouse client in this server \
                 mode — '{}' stays memory-only",
                log_safe(schema_name)
            );
            Some(PersistOutcome {
                persisted: false,
                unrestorable_reason: None,
            })
        }
        (SchemaPersistenceMode::Clickhouse, SchemaStore::Clickhouse(clickhouse_store)) => {
            let outcome = clickhouse_store
                .upsert(
                    schema_name,
                    SOURCE_API_LOAD,
                    FORMAT_YAML,
                    yaml_content.to_string(),
                    role,
                )
                .await;
            if let Err(e) = &outcome {
                log::warn!(
                    "schema '{}' could not be persisted for restart ({e}); \
                     the registration is live, it just will not survive one",
                    log_safe(schema_name)
                );
            }
            // The never-restorable note rides only on an actually stored
            // row (a persisted:false answer already says what happened).
            Some(PersistOutcome {
                persisted: outcome.is_ok(),
                unrestorable_reason: outcome
                    .is_ok()
                    .then(|| {
                        unrestorable_reason_if_any(
                            yaml_content.len(),
                            config.schema_replay_max_bytes,
                        )
                    })
                    .flatten(),
            })
        }
    }
}

// --------------------------------------------------------------- boot replay

/// One replay row's end state.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReplayRowOutcome {
    Restored,
    Failed(String),
    /// Background mode only: the name was live-registered since boot, so
    /// the live registration wins and the fetched payload is dropped.
    SkippedAlreadyRegistered,
    /// Background mode only: the stored row was deleted since boot (live
    /// `DELETE` won), so restoring the fetched payload would resurrect it.
    SkippedDeletedFromStore,
}

/// Restore one fetched row.
///
/// Background mode (`background`): take `schema_registry_gate` once for
/// the row — the same lock the live load/delete handlers hold across
/// their memory + store changes — then decide under it: already
/// live-registered ⇒ skip (the live load wins); stored row gone ⇒ skip
/// (the live delete wins). Inline mode takes no gate and decides nothing:
/// nothing can be live yet before the listener binds.
pub(crate) async fn replay_one_row(
    app_state: &super::AppState,
    row: &Registration,
    background: bool,
) -> ReplayRowOutcome {
    let _gate = if background {
        Some(app_state.schema_registry_gate.clone().lock_owned().await)
    } else {
        None
    };
    if background {
        if graph_catalog::schema_exists(&row.name).await {
            log::info!(
                "background replay: schema '{}' was already registered live \
                 since boot — keeping the live registration and skipping \
                 the persisted row",
                log_safe(&row.name)
            );
            return ReplayRowOutcome::SkippedAlreadyRegistered;
        }
        if matches!(*app_state.schema_store, SchemaStore::Clickhouse(_)) {
            match app_state.schema_store.exists(&row.name).await {
                Ok(false) => {
                    log::info!(
                        "background replay: schema '{}' was deleted live \
                         since boot — skipping the persisted row instead \
                         of resurrecting it",
                        log_safe(&row.name)
                    );
                    return ReplayRowOutcome::SkippedDeletedFromStore;
                }
                Ok(true) => {}
                Err(e) => {
                    log::warn!(
                        "background replay: could not re-check stored row \
                         for schema '{}' ({e}); restoring the fetched row",
                        log_safe(&row.name)
                    );
                }
            }
        }
    }
    match row.format.as_str() {
        FORMAT_YAML => {
            match graph_catalog::load_schema_from_content(
                &row.name,
                &row.payload,
                app_state.clickhouse_client.clone(),
                false,
            )
            .await
            {
                Ok(()) => {
                    // Seed the refresh tracker while the row's turn still
                    // holds: this replica now serves the row at its stamp, so
                    // a refresh skips it until a newer one appears. A failed
                    // restore records nothing, and the refresh retries it.
                    if let Some(store) = app_state.schema_store.clickhouse_store() {
                        store.record_applied(&row.name, row.registered_at_ms).await;
                    }
                    ReplayRowOutcome::Restored
                }
                Err(e) => ReplayRowOutcome::Failed(e),
            }
        }
        other => ReplayRowOutcome::Failed(format!(
            "unknown registry format '{other}'; \
             skipping it — rows written by another source/format \
             are never guessed at"
        )),
    }
}

/// Restore runtime registrations after `initialize_global_schema`.
///
/// Call exactly once per boot (single site: `run_server`): inline before
/// the listener binds, or — with `CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND` —
/// from one background task spawned after the listeners bind. No-op when
/// the flag is unset, or when the server mode has no ClickHouse client —
/// the guaranteed behavior there is today's behavior.
///
/// Bounded: restores at most `CLICKGRAPH_SCHEMA_REPLAY_MAX_ROWS` rows whose
/// cumulative payload stays under `CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES`, in
/// `registered_at_ms` order (oldest first). Every row left un-restored by a
/// budget is named in a WARN with the exact count — bounded work at boot is
/// the point, silent truncation would be a data-loss bug pretending to be a
/// cap.
pub async fn replay(app_state: &super::AppState, config: &ServerConfig) {
    let configured_names = graph_catalog::list_available_schemas().await;
    replay_over(app_state, config, configured_names).await;
}

/// [`replay`] over the names the config file declared. A background replay
/// gets them from before the listeners bound: read later, they would include
/// schemas a client has registered since.
pub async fn replay_over(
    app_state: &super::AppState,
    config: &ServerConfig,
    configured_names: Vec<String>,
) {
    let _finish = FinishRestore(&app_state.schema_restore);
    // The boot notice lives here (not on the per-request write paths — they
    // share the hoisted store and never warn about this) so a no-client mode
    // logs it exactly once: `replay` itself runs once per boot.
    if config.schema_persistence == SchemaPersistenceMode::Clickhouse
        && app_state.clickhouse_client.is_none()
    {
        log::warn!(
            "CLICKGRAPH_SCHEMA_PERSISTENCE=clickhouse but this server mode \
             has no ClickHouse client — schema persistence stays off: nothing \
             is stored or replayed (no-client server modes carry none)"
        );
    }

    let store = &app_state.schema_store;
    // Off stays fully silent (byte-for-byte the pre-feature boot).
    if matches!(**store, SchemaStore::Off) {
        return;
    }
    // Background mode: the flag is on and a real store exists (the early
    // return above is the "replay unnecessary" case, phase stays `off`).
    // The refresh loop must never overwrite or remove a schema the config file
    // declares. Before the fetch, so that it also knows them when that fails.
    if let Some(clickhouse_store) = store.clickhouse_store() {
        clickhouse_store
            .note_configured_names(&configured_names)
            .await;
    }
    // `_finish` ends the phase on every exit — degraded endings (fetch
    // failure, failed/skipped rows, a panic) end `complete`, never stuck.
    let background = config.schema_replay_background;
    if background {
        app_state.schema_restore.begin();
    }
    let mut fetch = match store
        .load_replay_rows(
            config.schema_replay_max_rows,
            config.schema_replay_max_bytes,
        )
        .await
    {
        Ok(fetch) => fetch,
        Err(e) => {
            log::warn!(
                "schema persistence: could not read {REGISTRY_TABLE} ({e}) — \
                 booting without restoring runtime registrations"
            );
            // The spec's degraded-boot contract: one knockout line, all
            // zeros, so log scrapers see the same shape they see on a
            // successful pass.
            log::info!(
                "schema persistence: 0 restored / 0 config-shadowed / 0 failed \
                 (store unreachable at boot)"
            );
            return;
        }
    };

    // Rows the budgets never fetched: the count and the bounded select
    // disagree under a concurrent write between the two reads (and the byte
    // cap cuts rows the row cap alone would have admitted) — saturate so a
    // transient disagreement can never wrap into a bogus seven-figure WARN.
    let over_budget = fetch.total_rows.saturating_sub(fetch.fetched as u64);
    if over_budget > 0 {
        log::warn!(
            "registry holds {total} rows but the replay budget allows only \
             {fetched} (CLICKGRAPH_SCHEMA_REPLAY_MAX_ROWS={max}, \
             CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES={bytes}) — the {over} \
             newest rows were not fetched and will not be restored; raise \
             the budget or clean {REGISTRY_TABLE}",
            total = fetch.total_rows,
            fetched = fetch.fetched,
            max = config.schema_replay_max_rows,
            bytes = config.schema_replay_max_bytes,
            over = over_budget,
        );
    }

    // Names the config file already satisfied this boot; the replay restores
    // through the *same* load path a live registration uses, so alias and
    // cache semantics are identical by construction.
    let (to_restore, shadowed) =
        partition_for_replay(std::mem::take(&mut fetch.restorable), &configured_names);
    for row in &shadowed {
        log::info!(
            "config-defined schema '{}' shadows a persisted registration; \
             the config file wins (edit the file to change the schema)",
            log_safe(&row.name)
        );
    }

    if background {
        // `/ready`'s total: the rows this replay will process (config-
        // shadowed rows never enter the loop, so they are not counted).
        app_state.schema_restore.set_total(to_restore.len() as u64);
    }

    let mut restored = 0usize;
    let mut byte_skipped = 0usize;
    let mut used_bytes = 0u64;
    let mut failed_names: Vec<String> = Vec::new();
    for row in &to_restore {
        // Byte budget, re-checked here in replay order — normally a no-op,
        // because the fetch itself stops at the same cumulative budget
        // server-side (a window sum over this exact order); kept as a
        // belt-and-suspenders net against a store that does not honor it.
        // Stop before a row would exceed it and skip the deterministic
        // remainder (a newer registration that fits drops nothing from the
        // budget already used), counting what is left so the WARN tells an
        // exact number.
        let row_bytes = row.payload.len() as u64;
        if used_bytes + row_bytes > config.schema_replay_max_bytes {
            byte_skipped = to_restore.len() - restored - failed_names.len();
            log::warn!(
                "replay payload budget exhausted before '{}': \
                 {} of {} bytes used, {} remaining rows not restored \
                 (CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES={})",
                log_safe(&row.name),
                used_bytes,
                config.schema_replay_max_bytes,
                byte_skipped,
                config.schema_replay_max_bytes
            );
            break;
        }
        used_bytes += row_bytes;

        let row_start = std::time::Instant::now();
        let outcome = replay_one_row(app_state, row, background).await;
        let restored_ok = matches!(outcome, ReplayRowOutcome::Restored);
        // Skipped rows count in the `restored` bucket: each reached its
        // live-intent end state (registered live, or deleted live), so the
        // summary buckets still account for every fetched row with the
        // unchanged one-line shape.
        let skipped_live = matches!(
            outcome,
            ReplayRowOutcome::SkippedAlreadyRegistered | ReplayRowOutcome::SkippedDeletedFromStore
        );
        match outcome {
            ReplayRowOutcome::Restored
            | ReplayRowOutcome::SkippedAlreadyRegistered
            | ReplayRowOutcome::SkippedDeletedFromStore => {
                restored += 1;
                if background {
                    app_state.schema_restore.note_restored();
                }
            }
            ReplayRowOutcome::Failed(e) => {
                failed_names.push(row.name.clone());
                // `e` can embed the stored name ("Failed to load schema
                // '<name>': …"), so it is scrubbed like the name itself.
                let reason = log_safe(&e);
                log::warn!(
                    "persisted schema '{}' could not be restored ({reason}) — \
                     register it again, or drop it with DELETE /schemas/{}",
                    log_safe(&row.name),
                    log_safe(&row.name)
                );
            }
        }
        // Boot-replay audit event (#1561, §2.4): principal `system`.
        // Skipped-live rows get none: replay loaded nothing (the live
        // load/delete already recorded its own event).
        if app_state.security.audit.is_some() && !skipped_live {
            let mut event = super::security::AuditEvent::new(
                super::security::AuditKind::SchemaLoad,
                "system",
                super::security::PrincipalSource::System,
            );
            event.action = Some(super::security::Action::SchemaLoad);
            // RBAC (§3.2): `system` bypasses the policy; the stamp records
            // the allow decision (null decision while RBAC is off).
            event.stamp_rbac(
                &super::security::Principal {
                    id: "system".to_string(),
                    source: super::security::PrincipalSource::System,
                    role: None,
                },
                app_state.security.rbac_on(),
                None,
            );
            event.schema = Some(row.name.clone());
            event.schema_content_hash = super::security::schema_content_hash(&row.name).await;
            if !restored_ok {
                event.failed("exec");
            }
            event.duration_ms = row_start.elapsed().as_secs_f64() * 1000.0;
            app_state.security.record_audit(&event);
        }
    }

    // The summary accounts for every stored row — restored, shadowed,
    // failed, over either budget, newer-versioned, unknown-sourced, refused
    // for its name, lost between the two reads — so nothing crosses the
    // fetch and vanishes between the buckets: total_rows = restored +
    // config-shadowed + failed + skipped over replay budget + newer-version
    // skipped + unknown-source skipped + invalid-name skipped + lost between
    // reads.
    log::info!(
        "{}",
        ReplaySummary {
            restored,
            config_shadowed: shadowed.len(),
            failed: failed_names.len(),
            skipped_over_budget: over_budget + byte_skipped as u64,
            newer_version: fetch.future_versioned.len(),
            unknown_source: fetch.unknown_source.len(),
            invalid_name: fetch.invalid_name.len(),
            lost_between_reads: fetch.vanished,
            failed_names: &failed_names,
        }
    );
}

// ------------------------------------------------------------ refresh loop

/// One multi-instance refresh cycle: re-read the shared store under the
/// boot-replay budgets, plan against this replica's tracker
/// ([`plan_refresh`]), and execute the plan — each row under the same
/// `schema_registry_gate` the admin handlers hold, re-deciding under the
/// gate so a local load/delete that landed between the fetch and the lock
/// wins. Boot-replay progress state is deliberately NOT touched: refresh
/// is steady-state convergence, not restoration.
///
/// Cost, honestly: every cycle transfers up to the full replay budgets
/// (500 rows / 64 MiB) of payloads even when nothing changed — the
/// two-phase fetch only saves the payloads of rows the gate refuses, and
/// restorable rows' payloads always cross the wire. At the shipped caps
/// that is one bounded read per interval per replica; a watermark
/// (`registered_at_ms > last`) fetch would avoid it but cannot express
/// deletions, which is why the full re-read wins at this scale.
///
/// Convergence races are bounded by the next cycle: a row deleted on
/// another replica between this cycle's fetch and its gate turn can be
/// applied once (stamp recorded), then removed by the next complete
/// fetch's absence reconciliation.
pub async fn refresh_once(
    app_state: &super::AppState,
    config: &ServerConfig,
) -> Result<(), String> {
    let Some(store) = app_state.schema_store.clickhouse_store() else {
        return Ok(());
    };
    // A background boot replay restores the same rows; let it finish first.
    if app_state.schema_restore.is_in_progress() {
        return Ok(());
    }
    // Before the fetch: a schema registered while it runs is not in the
    // fetched rows, and must not look like one that was deleted.
    let applied = store.applied_snapshot().await;
    let fetch = store
        .load_replay_rows(
            config.schema_replay_max_rows,
            config.schema_replay_max_bytes,
        )
        .await?;
    store.raise_registered_at_floor(newest_stamp(&fetch));
    let complete = fetch_is_complete(&fetch);
    if !complete {
        log::warn!(
            "schema refresh: fetch incomplete ({fetched} of {total} rows, \
             {vanished} vanished) — deletion reconciliation skipped this round",
            fetched = fetch.fetched,
            total = fetch.total_rows,
            vanished = fetch.vanished,
        );
    }
    let live: HashSet<String> = graph_catalog::list_available_schemas()
        .await
        .into_iter()
        .collect();
    let configured = store.configured_snapshot().await;
    let plan = plan_refresh(&applied, &configured, &live, &fetch);

    let mut n_applied = 0usize;
    for row in &plan.apply {
        let _gate = app_state.schema_registry_gate.clone().lock_owned().await;
        // Re-decide under the gate against fresh tracker/live state: a
        // local load or delete that raced the fetch wins over this row.
        let live_now = graph_catalog::schema_exists(&row.name).await;
        let applied_now = store.applied_snapshot().await;
        let decision = refresh_decision(
            row.registered_at_ms,
            applied_now.get(&row.name).copied(),
            live_now,
            configured.contains(&row.name),
        );
        if decision != RefreshDecision::Apply {
            continue;
        }
        let outcome = match row.format.as_str() {
            FORMAT_YAML => {
                graph_catalog::load_schema_from_content(
                    &row.name,
                    &row.payload,
                    app_state.clickhouse_client.clone(),
                    false,
                )
                .await
            }
            other => Err(format!("unknown registry format '{other}'")),
        };
        match outcome {
            Ok(()) => {
                store.record_applied(&row.name, row.registered_at_ms).await;
                invalidate_query_cache(&row.name);
                n_applied += 1;
                log::info!(
                    "schema refresh: applied '{}' from another replica (stamp {})",
                    log_safe(&row.name),
                    row.registered_at_ms
                );
            }
            Err(e) => {
                // No tracker record: the next cycle retries this row.
                log::warn!(
                    "schema refresh: could not apply '{}' ({reason}); will retry next cycle",
                    log_safe(&row.name),
                    reason = log_safe(&e)
                );
            }
        }
    }

    let mut n_removed = 0usize;
    for name in &plan.remove {
        let _gate = app_state.schema_registry_gate.clone().lock_owned().await;
        // Re-check under the gate: the plan holds only for the registration
        // it was made for. A load or delete here since then has changed the
        // stamp, and the next cycle decides about that one.
        if store.applied_snapshot().await.get(name) != applied.get(name) {
            continue;
        }
        match graph_catalog::remove_schema(name).await {
            Ok(()) => {
                store.prune_applied(name).await;
                invalidate_query_cache(name);
                n_removed += 1;
                log::info!(
                    "schema refresh: removed '{}' (deleted on another replica)",
                    log_safe(name)
                );
            }
            Err(_) if !graph_catalog::schema_exists(name).await => {
                // Already gone locally (e.g. a local delete pruned nothing
                // because the handler path records Deleted — converge the
                // tracker anyway so the name does not linger as Live).
                store.prune_applied(name).await;
            }
            Err(e) => {
                log::warn!(
                    "schema refresh: could not remove '{}' ({reason}); will retry next cycle",
                    log_safe(name),
                    reason = log_safe(&e)
                );
            }
        }
    }

    if n_applied > 0 || n_removed > 0 {
        log::info!("schema refresh: applied {n_applied}, removed {n_removed}");
    }
    Ok(())
}

fn invalidate_query_cache(schema_name: &str) {
    if let Some(cache) = super::GLOBAL_QUERY_CACHE.get() {
        cache.invalidate_schema(schema_name);
        log::info!("Cache invalidated for schema: {}", log_safe(schema_name));
    }
}

/// Spawn the periodic refresh loop when `CLICKGRAPH_SCHEMA_REFRESH_SECS > 0`
/// and this server mode has a persistent store. Call once per boot, after
/// boot replay (the initial pass still applies first — refresh is
/// steady-state convergence on top of it). The task ends with the process;
/// a failed cycle logs WARN and the loop continues.
pub fn spawn_refresh_loop(app_state: &super::AppState, config: &ServerConfig) {
    if config.schema_refresh_secs == 0 {
        return;
    }
    if app_state.schema_store.clickhouse_store().is_none() {
        log::warn!(
            "CLICKGRAPH_SCHEMA_REFRESH_SECS={} but this server has no persistent \
             schema store (mode '{:?}' or no ClickHouse client) — periodic schema \
             refresh stays off; it requires CLICKGRAPH_SCHEMA_PERSISTENCE=clickhouse",
            config.schema_refresh_secs,
            config.schema_persistence,
        );
        return;
    }
    let state = app_state.clone();
    let cfg = config.clone();
    let interval = Duration::from_secs(config.schema_refresh_secs);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await; // first cycle after one full interval
        loop {
            ticker.tick().await;
            if let Err(e) = refresh_once(&state, &cfg).await {
                log::warn!("schema refresh cycle failed ({e}); will retry next interval");
            }
        }
    });
    log::info!(
        "schema refresh: multi-instance convergence on every {}s \
         (CLICKGRAPH_SCHEMA_REFRESH_SECS)",
        config.schema_refresh_secs
    );
}

/// The boot replay's one INFO line: a count per bucket, in a fixed order,
/// so a log scraper sees the same shape on every boot and every stored row
/// lands in exactly one segment.
struct ReplaySummary<'a> {
    restored: usize,
    config_shadowed: usize,
    failed: usize,
    skipped_over_budget: u64,
    newer_version: usize,
    unknown_source: usize,
    invalid_name: usize,
    lost_between_reads: usize,
    failed_names: &'a [String],
}

impl std::fmt::Display for ReplaySummary<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "schema persistence: {} restored / {} config-shadowed / {} failed \
             / {} skipped over replay budget / {} newer-version skipped \
             / {} unknown-source skipped / {} invalid-name skipped \
             / {} lost between reads (failed: {:?})",
            self.restored,
            self.config_shadowed,
            self.failed,
            self.skipped_over_budget,
            self.newer_version,
            self.unknown_source,
            self.invalid_name,
            self.lost_between_reads,
            self.failed_names
        )
    }
}

/// A schema name is operator input routed into log lines: replace control
/// and invisible formatting characters (see [`is_unsafe_identifier_char`]) so
/// a `\n` in a name cannot forge entries after this one. Names
/// in `Vec/Option` debug output (`{:?}`) are already escaped by the formatter
/// and need no scrubbing.
pub(crate) fn log_safe(name: &str) -> String {
    name.chars()
        .map(|c| if is_unsafe_identifier_char(c) { '?' } else { c })
        .collect()
}

// --------------------------------------------------------------------- tests

#[cfg(test)]
mod tests {
    use super::*;

    fn row(name: &str, at_ms: u64) -> Registration {
        Registration {
            name: name.to_string(),
            source: SOURCE_API_LOAD.to_string(),
            format: FORMAT_YAML.to_string(),
            payload: "nodes: {}".to_string(),
            registry_version: REGISTRY_VERSION,
            registered_at_ms: at_ms,
        }
    }

    #[test]
    fn future_registry_version_is_skipped_not_booted() {
        let gate = gate_for_replay(vec![
            row("ok", 1),
            Registration {
                registry_version: REGISTRY_VERSION + 1,
                ..row("from-the-future", 2)
            },
        ]);
        assert_eq!(gate.restorable.len(), 1);
        assert_eq!(gate.restorable[0].name, "ok");
        assert_eq!(gate.future_versioned.len(), 1);
        assert_eq!(gate.future_versioned[0].name, "from-the-future");
    }

    #[test]
    fn unknown_source_rows_are_never_restored() {
        // The write path only ever stamps SOURCE_API_LOAD; anything else in
        // the column is an operator hand-edit or another tool's write, and
        // its payload is never guessed at.
        let gate = gate_for_replay(vec![Registration {
            source: "not-api-load".to_string(),
            ..row("hand-written", 1)
        }]);
        assert!(
            gate.restorable.is_empty(),
            "an unclaimed source must never restore"
        );
        assert_eq!(gate.unknown_source.len(), 1);
        assert_eq!(gate.unknown_source[0].name, "hand-written");
        assert_eq!(gate.unknown_source[0].source, "not-api-load");
        assert!(gate.future_versioned.is_empty());
    }

    #[test]
    fn unknown_version_wins_over_unknown_source() {
        // A row from an unknown future server can be EITHER foreign-sourced
        // or future-versioned; the version refusal is the strictly safer
        // bucket, so the version check runs first.
        let gate = gate_for_replay(vec![Registration {
            source: "not-api-load".to_string(),
            registry_version: REGISTRY_VERSION + 1,
            ..row("doubly-unknown", 1)
        }]);
        assert_eq!(gate.future_versioned.len(), 1);
        assert!(
            gate.unknown_source.is_empty() && gate.restorable.is_empty(),
            "one row, exactly one refusal bucket"
        );
    }

    #[test]
    fn empty_source_is_still_unknown() {
        // Cheap-defect probe: an empty string is a source this server does
        // not claim and must not restore.
        let gate = gate_for_replay(vec![Registration {
            source: String::new(),
            ..row("blank-stamp", 1)
        }]);
        assert_eq!(gate.unknown_source.len(), 1);
        assert!(gate.restorable.is_empty());
    }

    #[test]
    fn rows_the_admin_api_would_refuse_are_never_restored() {
        let names = [
            String::new(),
            "forged\nentry".to_string(),
            "reversed\u{202E}name".to_string(),
            "x".repeat(MAX_SCHEMA_NAME_LEN + 1),
        ];
        let mut rows = vec![row("fine", 1)];
        rows.extend(names.iter().map(|name| row(name, 2)));
        let gate = gate_for_replay(rows);
        assert_eq!(gate.restorable.len(), 1);
        assert_eq!(gate.restorable[0].name, "fine");
        assert_eq!(
            gate.invalid_name.len(),
            names.len(),
            "each unsafe name lands in the invalid-name bucket"
        );
        // The version and the source verdicts come first: a foreign or
        // future row is reported as that, whatever its name.
        let gate = gate_for_replay(vec![
            Registration {
                registry_version: REGISTRY_VERSION + 1,
                ..row("", 1)
            },
            Registration {
                source: "not-api-load".to_string(),
                ..row("", 2)
            },
        ]);
        assert_eq!(gate.future_versioned.len(), 1);
        assert_eq!(gate.unknown_source.len(), 1);
        assert!(gate.invalid_name.is_empty());
    }

    #[test]
    fn invisible_formatting_characters_are_refused_in_names_and_roles() {
        for unsafe_char in [
            '\u{2028}', '\u{2029}', '\u{202A}', '\u{202E}', '\u{200B}', '\u{FEFF}', '\u{2066}',
            '\u{2069}', '\u{2060}', '\u{0085}', '\0', '\u{7f}',
        ] {
            let name = format!("a{unsafe_char}b");
            assert!(
                schema_name_error_if_any(&name).is_some(),
                "name with U+{:04X}",
                unsafe_char as u32
            );
            assert!(
                role_error_if_any(&name).is_some(),
                "role with U+{:04X}",
                unsafe_char as u32
            );
            assert!(
                !log_safe(&name).contains(unsafe_char),
                "log_safe must scrub U+{:04X}",
                unsafe_char as u32
            );
        }
        // Ordinary non-ASCII names stay legal — including the joiners and
        // directional marks that Persian, Indic and right-to-left text use.
        assert_eq!(schema_name_error_if_any("réseau-社交"), None);
        assert_eq!(log_safe("réseau-社交"), "réseau-社交");
        for legit in [
            "نام\u{200C}گذاری",
            "क्\u{200D}ष",
            "abc\u{200E}123",
            "\u{061C}ب",
        ] {
            assert_eq!(schema_name_error_if_any(legit), None, "{legit:?}");
            assert_eq!(role_error_if_any(legit), None, "{legit:?}");
            assert_eq!(log_safe(legit), legit, "{legit:?}");
        }
    }

    #[test]
    fn the_boot_summary_names_every_bucket_in_a_fixed_order() {
        let failed = vec!["broken".to_string()];
        let line = ReplaySummary {
            restored: 1,
            config_shadowed: 2,
            failed: 3,
            skipped_over_budget: 4,
            newer_version: 5,
            unknown_source: 6,
            invalid_name: 7,
            lost_between_reads: 8,
            failed_names: &failed,
        }
        .to_string();
        assert_eq!(
            line,
            "schema persistence: 1 restored / 2 config-shadowed / 3 failed \
             / 4 skipped over replay budget / 5 newer-version skipped \
             / 6 unknown-source skipped / 7 invalid-name skipped \
             / 8 lost between reads (failed: [\"broken\"])"
        );
    }

    #[test]
    fn the_refused_character_ranges_have_their_documented_edges() {
        // Inside each documented range: refused.
        for refused in [
            '\u{2061}', '\u{2062}', '\u{2063}', '\u{2064}', '\u{202B}', '\u{202C}', '\u{202D}',
            '\u{2067}', '\u{2068}',
        ] {
            assert!(
                schema_name_error_if_any(&format!("a{refused}b")).is_some(),
                "U+{:04X} is documented as refused",
                refused as u32
            );
        }
        // Just outside, and the marks the docs promise stay legal.
        for legal in [
            '\u{2027}', '\u{202F}', '\u{205F}', '\u{200C}', '\u{200D}', '\u{200E}', '\u{200F}',
            '\u{061C}',
        ] {
            assert_eq!(
                schema_name_error_if_any(&format!("a{legal}b")),
                None,
                "U+{:04X} is documented as legal",
                legal as u32
            );
        }
    }

    #[test]
    fn the_role_cap_counts_bytes_like_the_name_cap() {
        // 'é' is two bytes: 128 of them are 256 bytes (at the cap), 129 over.
        assert_eq!(role_error_if_any(&"é".repeat(128)), None);
        assert!(role_error_if_any(&"é".repeat(129)).is_some());
    }

    #[test]
    fn the_shipped_store_bounds_are_ten_and_sixty_seconds() {
        // The docs, the CHANGELOG and CLAUDE.md all state these two values;
        // a store built the production way must carry them.
        assert_eq!(STORE_CALL_TIMEOUT, Duration::from_secs(10));
        assert_eq!(REPLAY_READ_TIMEOUT, Duration::from_secs(60));
        let store = ClickhouseSchemaStore::new(clickhouse::Client::default());
        assert_eq!(store.call_bound, STORE_CALL_TIMEOUT);
        assert_eq!(store.replay_bound, REPLAY_READ_TIMEOUT);
    }

    #[test]
    fn the_name_cap_counts_bytes() {
        // 'é' is two bytes: 256 of them are 512 bytes (at the cap), 257 are
        // 514 (over it) — the limit, the message and the docs all say bytes.
        assert_eq!(schema_name_error_if_any(&"é".repeat(256)), None);
        assert!(schema_name_error_if_any(&"é".repeat(257)).is_some());
    }

    #[test]
    fn the_timestamp_stamp_saturates_instead_of_wrapping() {
        // A hand-edited row can carry u64::MAX; the floor +1 must hold at
        // the ceiling, not wrap to 0 and stamp below everything.
        let store = ClickhouseSchemaStore::new(clickhouse::Client::default());
        store.registered_at_floor.store(u64::MAX, Ordering::Relaxed);
        assert_eq!(store.next_registered_at_ms(), u64::MAX);
        assert_eq!(store.next_registered_at_ms(), u64::MAX);
    }

    #[test]
    fn config_defined_names_shadow_persisted_ones() {
        let rows = vec![row("from-file", 1), row("from-api", 2), row("default", 3)];
        let (restore, shadowed) = partition_for_replay(rows, &["from-file".to_string()]);
        assert_eq!(restore.len(), 2);
        assert_eq!(shadowed.len(), 1);
        assert_eq!(shadowed[0].name, "from-file");
    }

    #[test]
    fn shadowing_is_by_exact_name() {
        let rows = vec![row("MySchema", 1)];
        let (restore, shadowed) = partition_for_replay(rows, &["myschema".to_string()]);
        assert_eq!(restore.len(), 1);
        assert_eq!(shadowed.len(), 0, "case must match exactly");
    }

    #[test]
    fn serialization_round_trips_through_row_fields() {
        let row = Registration {
            name: "a'b\"c`d".to_string(), // adversarial: a name, never SQL
            source: SOURCE_API_LOAD.to_string(),
            format: FORMAT_YAML.to_string(),
            payload: "{}".to_string(),
            registry_version: 1,
            registered_at_ms: 42,
        };
        let json = serde_json::to_string(&row).unwrap();
        let back: Registration = serde_json::from_str(&json).unwrap();
        assert_eq!(back.name, "a'b\"c`d");
        assert_eq!(back.registered_at_ms, 42);
    }

    #[test]
    fn log_safe_strips_newlines_from_operated_names() {
        // Log-forging: the "name" is a second log line smuggled in via \n.
        assert_eq!(
            log_safe("legit\n2024-01-01 ERROR injected"),
            "legit?2024-01-01 ERROR injected"
        );
        assert_eq!(log_safe("carriage-return\r"), "carriage-return?");
        assert_eq!(log_safe("normal-name.0"), "normal-name.0");
    }

    // ------------------------------------------- multi-instance refresh (RED pins, task 48)

    #[test]
    fn refresh_decision_is_stamp_ordered_last_writer_wins() {
        // Newer stored stamp applies over an older applied registration.
        assert_eq!(
            refresh_decision(200, Some(AppliedStamp::Live(100)), true, false),
            RefreshDecision::Apply
        );
        // Equal stamp: already applied — idempotent skip.
        assert_eq!(
            refresh_decision(100, Some(AppliedStamp::Live(100)), true, false),
            RefreshDecision::SkipAlreadyApplied
        );
        // Older stored stamp loses to this replica's newer registration
        // (clock-skewed overwrite on another replica must not regress us).
        assert_eq!(
            refresh_decision(50, Some(AppliedStamp::Live(100)), true, false),
            RefreshDecision::SkipAlreadyApplied
        );
        // No applied entry + not live: a schema learned from another replica.
        assert_eq!(
            refresh_decision(100, None, false, false),
            RefreshDecision::Apply
        );
        // No applied entry + live locally: the live registration wins over
        // the stored row (background boot-replay skip-live rule), whatever
        // the stored stamp — we never applied this name from the store, so
        // its provenance is local/config and a refresh must not clobber it.
        assert_eq!(
            refresh_decision(999, None, true, false),
            RefreshDecision::SkipLiveWins
        );
        // Config-defined names are never overwritten by the store.
        assert_eq!(
            refresh_decision(999, Some(AppliedStamp::Live(1)), true, true),
            RefreshDecision::SkipConfigured
        );
        assert_eq!(
            refresh_decision(999, None, false, true),
            RefreshDecision::SkipConfigured
        );
    }

    #[test]
    fn refresh_decision_deleted_marker_blocks_stale_rows_but_not_recreations() {
        // A locally deleted name (marker at the deleted row's stamp): a
        // stale fetched copy at or below the marker must not resurrect it.
        assert_eq!(
            refresh_decision(100, Some(AppliedStamp::Deleted(100)), false, false),
            RefreshDecision::SkipDeleted
        );
        assert_eq!(
            refresh_decision(90, Some(AppliedStamp::Deleted(100)), false, false),
            RefreshDecision::SkipDeleted
        );
        // A genuinely newer re-registration after the delete applies.
        assert_eq!(
            refresh_decision(101, Some(AppliedStamp::Deleted(100)), false, false),
            RefreshDecision::Apply
        );
    }

    fn fetch_of(rows: Vec<Registration>, total: u64, vanished: usize) -> ReplayFetch {
        let fetched = rows.len();
        ReplayFetch {
            restorable: rows,
            future_versioned: Vec::new(),
            unknown_source: Vec::new(),
            invalid_name: Vec::new(),
            total_rows: total,
            fetched,
            vanished,
        }
    }

    #[test]
    fn plan_refresh_removes_absent_names_only_on_a_complete_fetch() {
        let applied: HashMap<String, AppliedStamp> = [("gone".to_string(), AppliedStamp::Live(10))]
            .into_iter()
            .collect();
        let configured = std::collections::HashSet::new();
        let live: std::collections::HashSet<String> = ["gone".to_string()].into_iter().collect();

        // Complete fetch, name absent everywhere: another replica deleted it.
        let plan = plan_refresh(&applied, &configured, &live, &fetch_of(vec![], 0, 0));
        assert_eq!(plan.remove, vec!["gone".to_string()]);
        assert!(plan.apply.is_empty());

        // Truncated fetch (over budget): absence proves nothing — no removal.
        let plan = plan_refresh(&applied, &configured, &live, &fetch_of(vec![], 5, 0));
        assert!(
            plan.remove.is_empty(),
            "truncated fetch must skip deletion reconciliation"
        );

        // A row lost between the metadata and payload reads: also incomplete.
        let plan = plan_refresh(&applied, &configured, &live, &fetch_of(vec![], 0, 1));
        assert!(
            plan.remove.is_empty(),
            "vanished rows make the fetch incomplete"
        );

        // Present in a non-restorable bucket still counts as present.
        let mut fetch = fetch_of(vec![], 1, 0);
        fetch.future_versioned = vec![row("gone", 10)];
        fetch.fetched = 1;
        let plan = plan_refresh(&applied, &configured, &live, &fetch);
        assert!(
            plan.remove.is_empty(),
            "present (future-versioned) is not absent"
        );
    }

    #[test]
    fn plan_refresh_never_removes_configured_names() {
        let applied: HashMap<String, AppliedStamp> = [("cfg".to_string(), AppliedStamp::Live(10))]
            .into_iter()
            .collect();
        let configured: std::collections::HashSet<String> =
            ["cfg".to_string()].into_iter().collect();
        let live: std::collections::HashSet<String> = ["cfg".to_string()].into_iter().collect();
        let plan = plan_refresh(&applied, &configured, &live, &fetch_of(vec![], 0, 0));
        assert!(
            plan.remove.is_empty(),
            "config file wins: never removed by refresh"
        );
    }

    /// Two simulated replicas sharing one fake store (a name → row map).
    /// Each replica has its own memory map and applied-stamp tracker, exactly
    /// the per-process state the production refresh maintains; the plan/apply
    /// logic under test is the production `plan_refresh`.
    #[test]
    fn two_replicas_converge_through_the_shared_store() {
        struct Replica {
            memory: HashMap<String, String>,
            applied: HashMap<String, AppliedStamp>,
            configured: std::collections::HashSet<String>,
        }
        impl Replica {
            fn new(configured: &[&str]) -> Self {
                Self {
                    memory: HashMap::new(),
                    applied: HashMap::new(),
                    configured: configured.iter().map(|s| s.to_string()).collect(),
                }
            }
            fn local_load(&mut self, store: &mut HashMap<String, Registration>, r: &Registration) {
                self.memory.insert(r.name.clone(), r.payload.clone());
                self.applied
                    .insert(r.name.clone(), AppliedStamp::Live(r.registered_at_ms));
                store.insert(r.name.clone(), r.clone());
            }
            fn local_delete(
                &mut self,
                store: &mut HashMap<String, Registration>,
                name: &str,
                deleted_stamp: u64,
            ) {
                self.memory.remove(name);
                self.applied
                    .insert(name.to_string(), AppliedStamp::Deleted(deleted_stamp));
                store.remove(name);
            }
            fn refresh(&mut self, store: &HashMap<String, Registration>) {
                let rows: Vec<Registration> = store.values().cloned().collect();
                let total = rows.len() as u64;
                let fetch = fetch_of(rows, total, 0);
                let live: std::collections::HashSet<String> = self.memory.keys().cloned().collect();
                let plan = plan_refresh(&self.applied, &self.configured, &live, &fetch);
                for row in plan.apply {
                    self.memory.insert(row.name.clone(), row.payload.clone());
                    self.applied
                        .insert(row.name.clone(), AppliedStamp::Live(row.registered_at_ms));
                }
                for name in plan.remove {
                    self.memory.remove(&name);
                    self.applied.remove(&name);
                }
            }
        }

        let mut store: HashMap<String, Registration> = HashMap::new();
        let mut a = Replica::new(&["cfg"]);
        let mut b = Replica::new(&["cfg"]);
        let mk = |name: &str, payload: &str, stamp: u64| Registration {
            payload: payload.to_string(),
            ..row(name, stamp)
        };

        // A loads X; B gains it on refresh without restart.
        a.local_load(&mut store, &mk("x", "x-v1", 100));
        b.refresh(&store);
        assert_eq!(b.memory.get("x").map(String::as_str), Some("x-v1"));

        // A overwrites X with an OLDER stamp: B keeps its newer content.
        store.insert("x".into(), mk("x", "x-stale", 50));
        b.refresh(&store);
        assert_eq!(b.memory.get("x").map(String::as_str), Some("x-v1"));

        // A overwrites X with a newer stamp: B sees the new content.
        a.local_load(&mut store, &mk("x", "x-v2", 200));
        b.refresh(&store);
        assert_eq!(b.memory.get("x").map(String::as_str), Some("x-v2"));

        // A deletes X: B loses it on the next refresh (complete fetch).
        a.local_delete(&mut store, "x", 200);
        b.refresh(&store);
        assert!(
            !b.memory.contains_key("x"),
            "deletion must propagate: {:?}",
            b.memory
        );

        // Live-wins: B loads Y locally without a store write (no applied
        // entry from B's perspective afterwards simulate by forgetting the
        // tracker entry), a stored Y exists — refresh must not clobber.
        b.memory.insert("y".into(), "y-live".into());
        store.insert("y".into(), mk("y", "y-stored", 10));
        b.refresh(&store);
        assert_eq!(b.memory.get("y").map(String::as_str), Some("y-live"));

        // Deleted-marker: B deletes Y (marker 10); a stale stored copy at
        // stamp 10 reappearing must not resurrect it on B.
        b.local_delete(&mut store, "y", 10);
        store.insert("y".into(), mk("y", "y-stored", 10));
        b.refresh(&store);
        assert!(!b.memory.contains_key("y"));
    }

    #[test]
    fn replay_fetch_reports_bounds_for_off_store() {
        let fetch = ReplayFetch::default();
        assert_eq!(fetch.total_rows, 0);
        assert_eq!(fetch.fetched, 0);
        assert!(fetch.restorable.is_empty());
        assert!(fetch.future_versioned.is_empty());
        assert!(fetch.unknown_source.is_empty());
        assert!(fetch.invalid_name.is_empty());
        assert_eq!(fetch.vanished, 0);
    }

    // ------------------------------------------------ registration clock

    #[test]
    fn timestamps_rise_even_in_the_same_millisecond() {
        // Many rapid calls land in one millisecond: wall time alone would
        // tie. The server-side floor makes every stamp strictly higher than
        // the last (the CAS loop carries it).
        let store = ClickhouseSchemaStore::new(clickhouse::Client::default());
        let mut last = 0u64;
        for _ in 0..1_000 {
            let stamp = store.next_registered_at_ms();
            assert!(stamp > last, "timestamps must strictly increase");
            last = stamp;
        }
    }

    #[test]
    fn a_seeded_floor_never_steps_back_below_the_table() {
        // Simulates a boot whose host clock stepped back since the last
        // process: the floor carries the table's high-water mark (seeded at
        // ensure time), so the next stamp is above anything earlier boots
        // wrote — an older row cannot win ReplacingMergeTree's collapse.
        let store = ClickhouseSchemaStore::new(clickhouse::Client::default());
        let high_water = 9_000_000_000_000u64; // far past wall-clock ms today
        store
            .registered_at_floor
            .fetch_max(high_water, Ordering::Relaxed);
        assert!(
            store.next_registered_at_ms() > high_water,
            "the floor must push every stamp past {high_water}"
        );
    }

    #[test]
    fn contended_timestamps_never_repeat() {
        // Eight threads stamping concurrently: the CAS loop must hand out a
        // single strictly-increasing chain across all of them (two writers
        // in the same millisecond is exactly the old tie case).
        use std::sync::Arc;
        let store = Arc::new(ClickhouseSchemaStore::new(clickhouse::Client::default()));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let store = store.clone();
                std::thread::spawn(move || {
                    (0..250)
                        .map(|_| store.next_registered_at_ms())
                        .collect::<Vec<u64>>()
                })
            })
            .collect();
        let mut all: Vec<u64> = handles
            .into_iter()
            .flat_map(|handle| handle.join().expect("stamp thread"))
            .collect();
        all.sort_unstable();
        assert!(
            all.windows(2).all(|pair| pair[0] < pair[1]),
            "2000 contended stamps must form one strictly-increasing chain"
        );
    }

    // ------------------------------------------------------- response truth

    #[test]
    fn reserved_names_are_rejected_up_front() {
        for name in RESERVED_SCHEMA_NAMES {
            assert!(is_reserved_schema_name(name));
        }
        assert!(!is_reserved_schema_name("loads"), "exact match only");
        assert!(!is_reserved_schema_name("Load "), "exact match only");
        assert!(!is_reserved_schema_name("my-load"), "exact match only");
    }

    #[test]
    fn unrestorable_reason_only_appears_past_the_byte_budget() {
        assert!(unrestorable_reason_if_any(10, 100).is_none());
        assert!(unrestorable_reason_if_any(100, 100).is_none(), "equal fits");
        let reason = unrestorable_reason_if_any(101, 100).expect("over budget");
        assert!(
            reason.contains("CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES"),
            "the reason must name the knob: {reason}"
        );
    }

    // -------------------------------------------------- store-call timeout

    #[tokio::test]
    async fn a_store_call_that_never_answers_lands_in_the_unreachable_error() {
        let err = with_timeout_within(
            Duration::from_millis(20),
            "upsert",
            std::future::pending::<Result<(), String>>(),
        )
        .await
        .expect_err("a pending store call must hit the bound");
        assert!(
            err.contains("store unreachable"),
            "the mapped error feeds the shipped persisted:false path: {err}"
        );
        assert!(
            err.contains("'upsert'"),
            "the op name trails for logs: {err}"
        );
    }

    #[tokio::test]
    async fn a_store_call_within_the_bound_passes_through_unchanged() {
        let ok: Result<u32, String> =
            with_timeout_within(Duration::from_secs(10), "exists-probe", async { Ok(7) }).await;
        assert_eq!(ok, Ok(7), "success values are untouched");
        let inner: Result<u32, String> =
            with_timeout_within(Duration::from_secs(10), "replay-read", async {
                Err("inner detail".to_string())
            })
            .await;
        assert_eq!(
            inner.unwrap_err(),
            "inner detail",
            "an inner error must not be rewritten as a timeout"
        );
    }
}

// =====================================================================
// Mutation-red tests for the round-3 review — a fake ClickHouse wire
// server so every mutation the review names turns at least one test red
// at the call site it would corrupt:
//
//   - removing the handlers' registry gate   → racing_load_and_delete…
//   - bypassing `with_timeout_within` at a
//     call site                              → a_wedged_store_statement…
//   - ignoring `role` on the write path      → the_endpoint_role_rides…
//   - issuing CREATE on every operation      → the_registry_table_is_created…
//   - failing the ensure on a failed CREATE  → a_failed_create_falls…
//   - making the floor seed a no-op          → a_floor_left_unseeded…
//   - breaking the legacy-layout select      → the_legacy_layout_restores…
//   - (name-only) phase-2 fetch              → phase_two_fetches_payloads…
//   - caching past a failed seed (item 1)    → a_failed_high_water_seed…
//
// The fake speaks exactly the shapes clickhouse-0.13.3 puts on the wire
// (verified against the crate's sources): fetches are GETs with the SQL in
// the `query=` URL parameter; non-fetch statements are POSTs with the SQL
// as the body; INSERTs are POSTs with the SQL in the `query=` parameter and
// the rows in a RowBinary body; binds are substituted client-side, so
// statements arrive with their literals; RowBinary strings are LEB128
// length-prefixed, numbers little-endian fixed-width; every option,
// including an endpoint's `role`, rides as a URL parameter.
#[cfg(test)]
mod mutation_tests {
    use super::*;

    use crate::executor::{ExecutorError, QueryExecutor};
    use crate::server::handlers::{
        delete_schema_handler, load_schema_handler, DeleteSchemaParams, LoadSchemaRequest,
    };
    use crate::server::AppState;
    use axum::extract::{Path, Query, State};
    use axum::http::{StatusCode, Uri};
    use axum::Json;
    use std::sync::atomic::{AtomicBool, AtomicU64};
    use std::sync::{Arc, Mutex};
    use tokio::sync::Notify;

    // ------------------------------------------------------------- plumbing

    fn yaml_with_label(name: &str, label: &str) -> String {
        format!(
            "name: {name}\n\
             graph_schema:\n\
             \x20 nodes:\n\
             \x20   - label: {label}\n\
             \x20     database: mutation_tests\n\
             \x20     table: it_dummy_table\n\
             \x20     node_id: id\n\
             \x20     property_mappings:\n\
             \x20 id: id\n\
             \x20 edges: []",
        )
    }

    #[tokio::test]
    async fn a_panic_in_the_background_replay_ends_the_restore_phase() {
        let progress = Arc::new(SchemaRestoreProgress::new());
        progress.begin();
        let task = progress.clone();
        let ended = tokio::spawn(async move {
            let _finish = FinishRestore(&task);
            panic!("a row's load panics");
        })
        .await;
        assert!(ended.is_err(), "the task panicked");
        assert_eq!(progress.phase_str(), "complete", "`/ready` must not hang");

        // A replay that had nothing to do leaves the phase as it was.
        let idle = SchemaRestoreProgress::new();
        drop(FinishRestore(&idle));
        assert_eq!(idle.phase_str(), "off");
    }

    #[tokio::test]
    async fn replay_row_skips_name_already_live_registered() {
        // Background replay: a live load since boot wins over the stale
        // persisted payload fetched at boot — the row is skipped under the
        // gate and the live registration is left untouched. A name with no
        // live registration restores normally (control).
        ensure_globals().await;
        let app = app_state_persistence_off();

        let live_name = unique_name("live-wins");
        graph_catalog::load_schema_from_content(
            &live_name,
            &yaml_with_label(&live_name, "Doc"),
            None,
            false,
        )
        .await
        .expect("live registration");
        let stale = Registration {
            payload: yaml_with_label(&live_name, "StaleDoc"),
            ..stored_row(&live_name, 1)
        };
        let outcome = replay_one_row(&app, &stale, true).await;
        assert_eq!(outcome, ReplayRowOutcome::SkippedAlreadyRegistered);
        let live = graph_catalog::get_graph_schema_by_name(&live_name)
            .await
            .expect("live schema still registered");
        assert!(
            live.all_node_schemas().contains_key("Doc"),
            "the live registration wins: {:?}",
            live.all_node_schemas().keys().collect::<Vec<_>>()
        );
        assert!(
            !live.all_node_schemas().contains_key("StaleDoc"),
            "the stale persisted payload must not overwrite the live load"
        );

        let fresh_name = unique_name("fresh-restores");
        let fresh = Registration {
            payload: yaml_with_label(&fresh_name, "Doc"),
            ..stored_row(&fresh_name, 2)
        };
        let outcome = replay_one_row(&app, &fresh, true).await;
        assert_eq!(outcome, ReplayRowOutcome::Restored);
        assert!(
            graph_catalog::get_graph_schema_by_name(&fresh_name)
                .await
                .is_ok(),
            "an unregistered name still restores"
        );
    }

    /// The schema-lifecycle endpoints never invoke the executor.
    struct StubExecutor;

    #[async_trait::async_trait]
    impl QueryExecutor for StubExecutor {
        async fn execute_json(
            &self,
            _sql: &str,
            _role: Option<&str>,
        ) -> Result<Vec<serde_json::Value>, ExecutorError> {
            Ok(vec![])
        }
        async fn execute_text(
            &self,
            _sql: &str,
            _format: &str,
            _role: Option<&str>,
        ) -> Result<String, ExecutorError> {
            Ok(String::new())
        }
    }

    /// The global once-cells a load needs (idempotent, first-initializer
    /// wins; the same pattern the integration suite uses).
    async fn ensure_globals() {
        use crate::server::graph_catalog::initialize_global_schema;
        use crate::server::{GLOBAL_SCHEMAS, GLOBAL_SCHEMA_CONFIGS};
        use tokio::sync::RwLock;
        let _ = GLOBAL_SCHEMAS
            .get_or_init(|| async { RwLock::new(HashMap::new()) })
            .await;
        let _ = GLOBAL_SCHEMA_CONFIGS
            .get_or_init(|| async { RwLock::new(HashMap::new()) })
            .await;
        let _ = initialize_global_schema(None, false).await;
    }

    fn persisted_config() -> ServerConfig {
        ServerConfig {
            schema_persistence: SchemaPersistenceMode::Clickhouse,
            ..ServerConfig::default()
        }
    }

    /// A tiny valid schema in the config grammar's list form. The database
    /// is never contacted (`validate_schema` stays off), so the name is a
    /// plain placeholder.
    fn tiny_yaml(name: &str) -> String {
        format!(
            "name: {name}\n\
             graph_schema:\n\
             \x20 nodes:\n\
             \x20   - label: Doc\n\
             \x20     database: mutation_tests\n\
             \x20     table: it_dummy_table\n\
             \x20     node_id: id\n\
             \x20     property_mappings:\n\
             \x20       id: id\n\
             \x20 edges: []",
        )
    }

    /// Process-unique names: two parallel tests must not collide on the
    /// in-memory registries (the integration suite learned this the hard way).
    fn unique_name(tag: &str) -> String {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        format!(
            "mutation_{tag}_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// The load path auto-discovers columns through a `Some(client)`, so the
    /// test state carries `None` (the offline build's shape) and only the
    /// schema_store points at the fake — exactly the half the gate and the
    /// store write under test use.
    fn app_state(
        store_client: Client,
        role_pool: Option<Arc<RoleConnectionPool>>,
        config: ServerConfig,
    ) -> Arc<AppState> {
        let store = SchemaStore::Clickhouse(Box::new(ClickhouseSchemaStore::with_role_pool(
            store_client,
            role_pool.clone(),
        )));
        Arc::new(AppState {
            executor: Arc::new(StubExecutor),
            clickhouse_client: None,
            config,
            query_semaphore: None,
            pool: role_pool,
            schema_store: Arc::new(store),
            schema_registry_gate: Arc::new(tokio::sync::Mutex::new(())),
            schema_restore: Arc::new(SchemaRestoreProgress::new()),
            security: std::sync::Arc::new(crate::server::security::SecurityServices::env_default()),
        })
    }

    /// A server with persistence off (the default): the `Off` store, so no
    /// registry statement can ever reach any ClickHouse.
    fn app_state_persistence_off() -> Arc<AppState> {
        Arc::new(AppState {
            executor: Arc::new(StubExecutor),
            clickhouse_client: None,
            config: ServerConfig::default(),
            query_semaphore: None,
            pool: None,
            schema_store: Arc::new(SchemaStore::Off),
            schema_registry_gate: Arc::new(tokio::sync::Mutex::new(())),
            schema_restore: Arc::new(SchemaRestoreProgress::new()),
            security: std::sync::Arc::new(crate::server::security::SecurityServices::env_default()),
        })
    }

    async fn role_pool_for(fake_url: &str) -> Arc<RoleConnectionPool> {
        Arc::new(
            RoleConnectionPool::new_with_params(
                fake_url,
                "fake-user",
                "fake-pass",
                Some("default"),
                None,
                100,
            )
            .await
            .expect("role pool"),
        )
    }

    fn load_request(name: &str, role: Option<&str>) -> LoadSchemaRequest {
        LoadSchemaRequest {
            schema_name: name.to_string(),
            config_content: tiny_yaml(name),
            validate_schema: None,
            role: role.map(str::to_string),
        }
    }

    fn stored_row(name: &str, at_ms: u64) -> Registration {
        Registration {
            name: name.to_string(),
            source: SOURCE_API_LOAD.to_string(),
            format: FORMAT_YAML.to_string(),
            payload: format!("payload-of-{name}"),
            registry_version: REGISTRY_VERSION,
            registered_at_ms: at_ms,
        }
    }

    // ------------------------------------------------- RowBinary wire codecs

    /// LEB128 (unsigned, the RowBinary String/variable padding actually on
    /// the wire) length prefix + UTF-8 bytes.
    fn write_string(s: &str, out: &mut Vec<u8>) {
        let mut len = s.len() as u64;
        loop {
            let mut byte = (len & 0x7f) as u8;
            len >>= 7;
            if len != 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if len == 0 {
                break;
            }
        }
        out.extend_from_slice(s.as_bytes());
    }

    fn read_varint(bytes: &[u8], pos: &mut usize) -> Option<u64> {
        let mut value = 0u64;
        let mut shift = 0u32;
        loop {
            let byte = *bytes.get(*pos)?;
            *pos += 1;
            value |= ((byte & 0x7f) as u64) << shift;
            if byte & 0x80 == 0 {
                return Some(value);
            }
            shift += 7;
            if shift > 63 {
                return None;
            }
        }
    }

    fn read_string(bytes: &[u8], pos: &mut usize) -> Option<String> {
        let len = read_varint(bytes, pos)? as usize;
        let end = *pos + len;
        let text = String::from_utf8_lossy(bytes.get(*pos..end)?).into_owned();
        *pos = end;
        Some(text)
    }

    /// One body = exactly one `Registration` row's RowBinary encoding (a
    /// single `write` + `end`), strings LEB-prefixed, numbers LE.
    fn decode_insert_row(body: &[u8]) -> Option<Registration> {
        let mut pos = 0usize;
        let name = read_string(body, &mut pos)?;
        let source = read_string(body, &mut pos)?;
        let format = read_string(body, &mut pos)?;
        let payload = read_string(body, &mut pos)?;
        if pos + 2 > body.len() {
            return None;
        }
        let registry_version = u16::from_le_bytes([body[pos], body[pos + 1]]);
        pos += 2;
        if pos + 8 > body.len() {
            return None;
        }
        let mut ms = [0u8; 8];
        ms.copy_from_slice(&body[pos..pos + 8]);
        let registered_at_ms = u64::from_le_bytes(ms);
        pos += 8;
        if pos != body.len() {
            return None;
        }
        Some(Registration {
            name,
            source,
            format,
            payload,
            registry_version,
            registered_at_ms,
        })
    }

    fn encode_meta_row(row: &Registration) -> Vec<u8> {
        let mut out = Vec::new();
        write_string(&row.name, &mut out);
        write_string(&row.source, &mut out);
        write_string(&row.format, &mut out);
        out.extend_from_slice(&row.registry_version.to_le_bytes());
        out.extend_from_slice(&row.registered_at_ms.to_le_bytes());
        out.extend_from_slice(&(row.payload.len() as u64).to_le_bytes());
        out
    }

    fn encode_legacy_row(row: &Registration) -> Vec<u8> {
        let mut out = Vec::new();
        write_string(&row.name, &mut out);
        write_string(&row.source, &mut out);
        write_string(&row.format, &mut out);
        write_string(&row.payload, &mut out);
        out.extend_from_slice(&row.registry_version.to_le_bytes());
        out.extend_from_slice(&row.registered_at_ms.to_le_bytes());
        out
    }

    fn encode_u64(value: u64) -> Vec<u8> {
        value.to_le_bytes().to_vec()
    }

    // ------------------------------------------------------- the fake server

    struct Recorded {
        sql: String,
        /// The `role=` URL parameter (an endpoint's role rides there).
        role: Option<String>,
        /// Decoded INSERT row (`None` on every other statement).
        inserted: Option<Registration>,
    }

    struct FakeShared {
        /// The "table" — ReplacingMergeTree+FINAL semantics applied at write:
        /// one row per name, the higher `registered_at_ms` wins. A held
        /// INSERT is NOT here yet (a not-yet-answered write is invisible to
        /// reads, as it is in ClickHouse).
        rows: Mutex<Vec<Registration>>,
        /// Every statement, in wire order.
        requests: Mutex<Vec<Recorded>>,
        create_fails: AtomicBool,
        seed_fails: AtomicBool,
        delete_fails: AtomicBool,
        legacy_layout: AtomicBool,
        hang_create: AtomicBool,
        hold_inserts: AtomicBool,
        /// Every INSERT is answered 500.
        insert_fails: AtomicBool,
        /// `DELETE FROM` is answered 500 while `ALTER TABLE ... DELETE`
        /// still works (a server with lightweight deletes disabled).
        lightweight_delete_fails: AtomicBool,
        /// This many deletes are answered 200 and remove nothing
        /// (ClickHouse#124167).
        lost_deletes: AtomicU64,
        /// A row another server registers while the first delete runs.
        registered_during_delete: Mutex<Option<Registration>>,
        /// A non-INSERT statement containing this text parks until the test
        /// releases the fake (a wedged statement of exactly one kind).
        hang_on: Mutex<Option<String>>,
        /// A statement containing this text is answered 500.
        fail_on: Mutex<Option<String>>,
        /// Every statement is answered this many milliseconds late (a
        /// healthy but slow store).
        delay_ms: AtomicU64,
        /// Once the replay's metadata read is answered, the row of this name
        /// disappears (a delete landing between the two replay reads).
        vanish_after_phase1: Mutex<Option<String>>,
        /// The `SELECT max(registered_at_ms)` answer (the floor's high-water).
        high_water: AtomicU64,
        /// Steers a held INSERT (and a hung CREATE) back to life — the tests
        /// release once their mid-flight assertions ran.
        release: Notify,
        released: AtomicBool,
    }

    impl FakeShared {
        // The release steering lives in `park_until_released` below.
    }

    /// A fake ClickHouse HTTP endpoint on an ephemeral loopback port, one
    /// per test. Route keys are SQL substrings (mutually exclusive by
    /// construction, asserted implicitly by the tests' greenness).
    struct FakeClickHouse {
        url: String,
        shared: Arc<FakeShared>,
    }

    impl FakeClickHouse {
        async fn spawn() -> Self {
            let shared = Arc::new(FakeShared {
                rows: Mutex::new(Vec::new()),
                requests: Mutex::new(Vec::new()),
                create_fails: AtomicBool::new(false),
                seed_fails: AtomicBool::new(false),
                delete_fails: AtomicBool::new(false),
                legacy_layout: AtomicBool::new(false),
                hang_create: AtomicBool::new(false),
                hold_inserts: AtomicBool::new(false),
                insert_fails: AtomicBool::new(false),
                lightweight_delete_fails: AtomicBool::new(false),
                lost_deletes: AtomicU64::new(0),
                registered_during_delete: Mutex::new(None),
                hang_on: Mutex::new(None),
                fail_on: Mutex::new(None),
                delay_ms: AtomicU64::new(0),
                vanish_after_phase1: Mutex::new(None),
                high_water: AtomicU64::new(1_700_000_000_000),
                release: Notify::new(),
                released: AtomicBool::new(false),
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("fake bind");
            let addr = listener.local_addr().expect("fake addr");
            let app = axum::Router::new()
                .route("/", axum::routing::get(fake_handle).post(fake_handle))
                .with_state(shared.clone());
            tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            Self {
                url: format!("http://{addr}"),
                shared,
            }
        }

        fn client(&self) -> Client {
            Client::default().with_url(&self.url)
        }

        fn set_create_fails(&self, on: bool) {
            self.shared.create_fails.store(on, Ordering::Relaxed);
        }
        fn set_seed_fails(&self, on: bool) {
            self.shared.seed_fails.store(on, Ordering::Relaxed);
        }
        fn set_delete_fails(&self, on: bool) {
            self.shared.delete_fails.store(on, Ordering::Relaxed);
        }
        fn set_legacy_layout(&self, on: bool) {
            self.shared.legacy_layout.store(on, Ordering::Relaxed);
        }
        fn set_hang_create(&self, on: bool) {
            self.shared.hang_create.store(on, Ordering::Relaxed);
        }
        fn set_hold_inserts(&self, on: bool) {
            self.shared.hold_inserts.store(on, Ordering::Relaxed);
        }
        fn set_high_water(&self, value: u64) {
            self.shared.high_water.store(value, Ordering::Relaxed);
        }
        fn set_insert_fails(&self, on: bool) {
            self.shared.insert_fails.store(on, Ordering::Relaxed);
        }
        fn set_lightweight_delete_fails(&self, on: bool) {
            self.shared
                .lightweight_delete_fails
                .store(on, Ordering::Relaxed);
        }
        fn set_lost_deletes(&self, count: u64) {
            self.shared.lost_deletes.store(count, Ordering::Relaxed);
        }
        fn set_registered_during_delete(&self, row: Registration) {
            *self.shared.registered_during_delete.lock().unwrap() = Some(row);
        }
        fn set_hang_on(&self, sql_part: &str) {
            *self.shared.hang_on.lock().unwrap() = Some(sql_part.to_string());
        }
        fn set_fail_on(&self, sql_part: &str) {
            *self.shared.fail_on.lock().unwrap() = Some(sql_part.to_string());
        }
        fn set_delay_ms(&self, millis: u64) {
            self.shared.delay_ms.store(millis, Ordering::Relaxed);
        }
        fn set_vanish_after_phase1(&self, name: &str) {
            *self.shared.vanish_after_phase1.lock().unwrap() = Some(name.to_string());
        }

        /// Let a held INSERT (or a hung CREATE) finish: the world resumes.
        fn release(&self) {
            self.shared.released.store(true, Ordering::SeqCst);
            self.shared.release.notify_waiters();
        }

        fn rows_snapshot(&self) -> Vec<Registration> {
            self.shared.rows.lock().unwrap().clone()
        }

        fn requests_snapshot(&self) -> Vec<Recorded> {
            // Recorded is not Clone; snapshot to owned values.
            self.shared
                .requests
                .lock()
                .unwrap()
                .iter()
                .map(|recorded| Recorded {
                    sql: recorded.sql.clone(),
                    role: recorded.role.clone(),
                    inserted: recorded.inserted.clone(),
                })
                .collect()
        }

        fn create_count(&self) -> usize {
            self.requests_snapshot()
                .iter()
                .filter(|r| r.sql.contains("CREATE TABLE IF NOT EXISTS"))
                .count()
        }

        fn insert_count(&self) -> usize {
            self.requests_snapshot()
                .iter()
                .filter(|r| r.inserted.is_some())
                .count()
        }

        fn inserted_rows(&self) -> Vec<Registration> {
            self.requests_snapshot()
                .iter()
                .filter_map(|r| r.inserted.clone())
                .collect()
        }

        /// DELETE-shaped store traffic: the DELETE statements themselves, the
        /// reads around them, and the exists probe a store-only delete runs
        /// first.
        fn delete_traffic_count(&self) -> usize {
            self.requests_snapshot()
                .iter()
                .filter(|r| {
                    r.sql.contains("DELETE FROM")
                        || r.sql.contains("ALTER TABLE")
                        || ((r.sql.contains("SELECT count() FROM")
                            || r.sql.contains("SELECT max(registered_at_ms)"))
                            && r.sql.contains("WHERE name ="))
                })
                .count()
        }

        /// Statements that actually remove a row (not the exists probe a
        /// store-only delete runs before them).
        fn delete_statement_count(&self) -> usize {
            self.requests_snapshot()
                .iter()
                .filter(|r| r.sql.contains("DELETE FROM") || r.sql.contains("ALTER TABLE"))
                .count()
        }

        async fn wait_for(
            &self,
            what: &str,
            deadline: Duration,
            pred: impl Fn(&[Recorded]) -> bool,
        ) {
            let start = std::time::Instant::now();
            while !pred(&self.requests_snapshot()) {
                assert!(
                    start.elapsed() < deadline,
                    "fake server never observed {what} within {deadline:?}"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        /// Give a row directly to the "table" (bypassing the INSERT route —
        /// the state a hand-written row or a prior boot left behind).
        fn push_row(&self, row: Registration) {
            let mut rows = self.shared.rows.lock().unwrap();
            match rows.iter().position(|r| r.name == row.name) {
                Some(idx) if rows[idx].registered_at_ms <= row.registered_at_ms => {
                    rows[idx] = row;
                }
                Some(_) => {}
                None => rows.push(row),
            }
        }
    }

    /// Park until the test releases the fake, re-checking the flag around
    /// the await so the release can never be lost in the tiny race window.
    async fn park_until_released(shared: &FakeShared) {
        while !shared.released.load(Ordering::SeqCst) {
            let notified = shared.release.notified();
            if shared.released.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }

    fn ok(body: Vec<u8>) -> (StatusCode, Vec<u8>) {
        (StatusCode::OK, body)
    }

    fn fail(message: &str) -> (StatusCode, Vec<u8>) {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            message.as_bytes().to_vec(),
        )
    }

    fn query_param(uri: &Uri, name: &str) -> Option<String> {
        for pair in uri.query()?.split('&') {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            if key == name {
                return Some(percent_decode(value));
            }
        }
        None
    }

    fn percent_decode(text: &str) -> String {
        let bytes = text.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                out.push(u8::from_str_radix(&text[i + 1..i + 3], 16).unwrap_or(b'%'));
                i += 3;
            } else if bytes[i] == b'+' {
                // form-urlencoded spaces ride as '+'
                out.push(b' ');
                i += 1;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    fn digits_after(sql: &str, needle: &str) -> Option<u64> {
        let start = sql.find(needle)? + needle.len();
        let rest = &sql[start..];
        let len = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        rest[..len].parse().ok()
    }

    fn single_quoted_after(sql: &str, needle: &str) -> Option<String> {
        let start = sql.find(needle)? + needle.len();
        let rest = &sql[start..];
        let open = rest.find('\'')?;
        let close = rest[open + 1..].find('\'')?;
        Some(rest[open + 1..open + 1 + close].to_string())
    }

    /// The (name, registered_at_ms) bind pairs of a phase-2 fetch, parsed off
    /// the client-substituted literals: `(('n1', 111), ('n2', 222))`. The
    /// crate suffixes fetched SQL with `FORMAT RowBinaryWithNamesAndTypes`
    /// (verified in the crate's `sql::SqlBuilder::finish`), so everything
    /// from that marker on is stripped first.
    fn phase2_pairs(sql: &str) -> Vec<(String, u64)> {
        let sql = match sql.find(" FORMAT ") {
            Some(cut) => &sql[..cut],
            None => sql,
        };
        let Some(start) = sql.find("IN (") else {
            return Vec::new();
        };
        let inner = sql[start + 4..].trim_start();
        let inner = inner.strip_suffix(')').unwrap_or(inner);
        inner
            .split("), (")
            .map(|piece| {
                let piece = piece.trim().trim_start_matches('(');
                let piece = piece.trim_end_matches(')').trim();
                let (name_part, ms_part) = piece.split_once(',').unwrap_or(("", ""));
                (
                    name_part.trim().trim_matches('\'').to_string(),
                    ms_part.trim().parse().unwrap_or(0),
                )
            })
            .collect()
    }

    /// The one router: answers every statement shape the registry store
    /// emits, honoring the fake's fault flags, and records everything.
    async fn fake_handle(
        State(shared): State<Arc<FakeShared>>,
        uri: Uri,
        body: axum::body::Bytes,
    ) -> (StatusCode, Vec<u8>) {
        let param_sql = query_param(&uri, "query");
        let sql = match param_sql {
            Some(sql) => sql,
            None => String::from_utf8_lossy(&body).into_owned(),
        };
        let role = query_param(&uri, "role");

        let delay = shared.delay_ms.load(Ordering::Relaxed);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }

        // ---------------------------------------------------- INSERT (held?)
        if sql.contains("INSERT INTO") && sql.contains("FORMAT RowBinary") {
            let row = match decode_insert_row(&body) {
                Some(row) => row,
                None => {
                    return fail("fake: undecodable INSERT body (wire shape drift)");
                }
            };
            shared.requests.lock().unwrap().push(Recorded {
                sql: sql.clone(),
                role,
                inserted: Some(row.clone()),
            });
            if shared.insert_fails.load(Ordering::Relaxed) {
                return fail("fake: INSERT rejected (CH-INSERT-FAULT)");
            }
            if shared.hold_inserts.load(Ordering::SeqCst) {
                park_until_released(&shared).await;
            }
            // Apply only after any hold: a not-yet-answered write is
            // invisible to reads, as it is in ClickHouse.
            let mut rows = shared.rows.lock().unwrap();
            match rows.iter().position(|r| r.name == row.name) {
                Some(idx) if rows[idx].registered_at_ms <= row.registered_at_ms => {
                    rows[idx] = row;
                }
                Some(_) => {}
                None => rows.push(row),
            }
            drop(rows);
            return ok(Vec::new());
        }

        shared.requests.lock().unwrap().push(Recorded {
            sql: sql.clone(),
            role,
            inserted: None,
        });

        // ---------------------------------------- statement-scoped faults
        let hang_part = shared.hang_on.lock().unwrap().clone();
        if hang_part.is_some_and(|part| sql.contains(&part)) {
            park_until_released(&shared).await;
        }
        let fail_part = shared.fail_on.lock().unwrap().clone();
        if fail_part.is_some_and(|part| sql.contains(&part)) {
            return fail("fake: statement rejected (CH-STATEMENT-FAULT)");
        }

        // ------------------------------------------------ table preparation
        if sql.contains("CREATE TABLE IF NOT EXISTS") {
            if shared.hang_create.load(Ordering::SeqCst) {
                park_until_released(&shared).await;
            }
            if shared.create_fails.load(Ordering::SeqCst) {
                return fail("fake: CREATE rejected - unsigned privilege (CH-CREATE-FAULT)");
            }
            return ok(Vec::new());
        }

        // ---------------------------------------------------------- deletes
        if sql.contains("DELETE FROM") {
            if shared.lightweight_delete_fails.load(Ordering::Relaxed) {
                return fail("fake: lightweight DELETE is disabled (CH-LIGHTWEIGHT-FAULT)");
            }
            if shared.delete_fails.load(Ordering::SeqCst) {
                return fail("fake: DELETE rejected - CH-FAULT d34dbeef mutations are disabled");
            }
            let name = match single_quoted_after(&sql, "WHERE name =") {
                Some(name) => name,
                None => return fail("fake: unparseable DELETE name"),
            };
            apply_delete(&shared, &sql, &name);
            return ok(Vec::new());
        }
        if sql.contains("ALTER TABLE") {
            if shared.delete_fails.load(Ordering::SeqCst) {
                return fail(
                    "fake: ALTER DELETE rejected - CH-FAULT d34dbeef mutations are disabled",
                );
            }
            let name = match single_quoted_after(&sql, "WHERE name =") {
                Some(name) => name,
                None => return fail("fake: unparseable ALTER DELETE name"),
            };
            apply_delete(&shared, &sql, &name);
            return ok(Vec::new());
        }

        // ------------------------------------------------- layout detection
        if sql.contains("SELECT payload_len FROM") {
            if shared.legacy_layout.load(Ordering::SeqCst) {
                return fail("fake: no column payload_len (column probe fault)");
            }
            return ok(Vec::new());
        }
        if sql.contains("SELECT name FROM") {
            return ok(Vec::new());
        }

        // ------------------------------------------------------- replay read
        if sql.contains("sum(payload_len) OVER") {
            let max_bytes = digits_after(&sql, "cum_bytes <= ").unwrap_or(0);
            let limit = digits_after(&sql, "LIMIT ").unwrap_or(0) as usize;
            let mut rows = shared.rows.lock().unwrap().clone();
            rows.sort_by(|a, b| (a.registered_at_ms, &a.name).cmp(&(b.registered_at_ms, &b.name)));
            let mut out = Vec::new();
            let mut cum = 0u64;
            for row in rows {
                cum += row.payload.len() as u64;
                if cum > max_bytes {
                    break;
                }
                if out.len() == limit {
                    break;
                }
                out.extend_from_slice(&encode_meta_row(&row));
            }
            let vanishing = shared.vanish_after_phase1.lock().unwrap().clone();
            if let Some(name) = vanishing {
                shared.rows.lock().unwrap().retain(|r| r.name != name);
            }
            return ok(out);
        }
        if sql.contains("sum(length(payload)) OVER") {
            let max_bytes = digits_after(&sql, "cum_bytes <= ").unwrap_or(0);
            let limit = digits_after(&sql, "LIMIT ").unwrap_or(0) as usize;
            let mut rows = shared.rows.lock().unwrap().clone();
            rows.sort_by(|a, b| (a.registered_at_ms, &a.name).cmp(&(b.registered_at_ms, &b.name)));
            let mut out = Vec::new();
            let mut cum = 0u64;
            for row in rows {
                cum += row.payload.len() as u64;
                if cum > max_bytes {
                    break;
                }
                if out.len() == limit {
                    break;
                }
                out.extend_from_slice(&encode_legacy_row(&row));
            }
            return ok(out);
        }
        if sql.contains("SELECT name, registered_at_ms, payload") {
            let pairs = phase2_pairs(&sql);
            let rows = shared.rows.lock().unwrap().clone();
            let mut out = Vec::new();
            for (name, at_ms) in pairs {
                for row in &rows {
                    if row.name == name && row.registered_at_ms == at_ms {
                        let mut encoded = Vec::new();
                        write_string(&row.name, &mut encoded);
                        encoded.extend_from_slice(&row.registered_at_ms.to_le_bytes());
                        write_string(&row.payload, &mut encoded);
                        out.extend_from_slice(&encoded);
                    }
                }
            }
            return ok(out);
        }

        // --------------------------------------- the newest stamp of a name
        if sql.contains("SELECT max(registered_at_ms)") && sql.contains("WHERE name =") {
            let name = match single_quoted_after(&sql, "WHERE name =") {
                Some(name) => name,
                None => return fail("fake: unparseable max name"),
            };
            let rows = shared.rows.lock().unwrap();
            let newest = rows
                .iter()
                .filter(|r| r.name == name)
                .map(|r| r.registered_at_ms)
                .max();
            return ok(encode_u64(newest.unwrap_or(0)));
        }

        // ------------------------------------------------------ floor seed
        if sql.contains("SELECT max(registered_at_ms)") {
            if shared.seed_fails.load(Ordering::SeqCst) {
                return fail("fake: high-water read rejected - CH-FAULT b7adwater");
            }
            return ok(encode_u64(shared.high_water.load(Ordering::Relaxed)));
        }

        // ------------------------------------------------------------ counts
        if sql.contains("SELECT count() FROM") && sql.contains("WHERE name =") {
            let name = match single_quoted_after(&sql, "WHERE name =") {
                Some(name) => name,
                None => return fail("fake: unparseable count name"),
            };
            let up_to = digits_after(&sql, "registered_at_ms <= ").unwrap_or(u64::MAX);
            let count = shared
                .rows
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r.name == name && r.registered_at_ms <= up_to)
                .count() as u64;
            return ok(encode_u64(count));
        }
        if sql.contains("SELECT count() FROM") {
            let count = shared.rows.lock().unwrap().len() as u64;
            return ok(encode_u64(count));
        }

        fail("fake: unmatched statement — the store emitted SQL the fake (and the tests) do not know")
    }

    /// Runs a delete on the fake's table, or loses it the way ClickHouse
    /// does: acknowledged, and the row stays.
    fn apply_delete(shared: &FakeShared, sql: &str, name: &str) {
        let up_to = digits_after(sql, "registered_at_ms <= ").unwrap_or(u64::MAX);
        let arrived = shared.registered_during_delete.lock().unwrap().take();
        let mut rows = shared.rows.lock().unwrap();
        rows.extend(arrived);
        let lost = shared
            .lost_deletes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            });
        if lost.is_err() {
            rows.retain(|r| r.name != name || r.registered_at_ms > up_to);
        }
    }

    // ------------------------------------------------------------ ::: tests

    async fn body_json(
        result: Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)>,
    ) -> Result<serde_json::Value, (StatusCode, serde_json::Value)> {
        match result {
            Ok(Json(value)) => Ok(value),
            Err((status, Json(value))) => Err((status, value)),
        }
    }

    /// `body_json` for handlers whose error is a full `Response` (delete —
    /// its 503-while-restoring needs a `Retry-After` header a tuple cannot
    /// carry): same `(status, json)` outcome, body read off the response.
    async fn body_json_resp(
        result: Result<Json<serde_json::Value>, axum::response::Response>,
    ) -> Result<serde_json::Value, (StatusCode, serde_json::Value)> {
        match result {
            Ok(Json(value)) => Ok(value),
            Err(resp) => {
                let status = resp.status();
                let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .expect("read error body");
                let value = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
                Err((status, value))
            }
        }
    }

    #[tokio::test]
    async fn a_schema_registered_while_a_refresh_reads_the_store_stays_registered() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let app = app_state(fake.client(), None, persisted_config());
        let (before, during) = (unique_name("before"), unique_name("during"));
        register(&app, &before).await;

        // The refresh has read which rows there are, and waits for their
        // payloads, when the second schema is registered.
        fake.set_hang_on("SELECT name, registered_at_ms, payload");
        let refreshing = tokio::spawn({
            let app = app.clone();
            async move { refresh_once(&app, &app.config).await }
        });
        fake.wait_for("the payload read", Duration::from_secs(10), |reqs| {
            reqs.iter()
                .any(|r| r.sql.contains("SELECT name, registered_at_ms, payload"))
        })
        .await;
        register(&app, &during).await;
        fake.release();
        refreshing.await.expect("joins").expect("refreshes");

        for name in [&before, &during] {
            assert!(
                graph_catalog::schema_exists(name).await,
                "'{name}' is registered here and stored: a refresh must keep it"
            );
        }
    }

    #[tokio::test]
    async fn a_refresh_waits_for_a_background_restore_and_then_removes_what_is_gone() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let app = app_state(
            fake.client(),
            None,
            ServerConfig {
                schema_replay_background: true,
                ..persisted_config()
            },
        );
        let name = unique_name("restored");
        fake.shared.rows.lock().unwrap().push(Registration {
            payload: tiny_yaml(&name),
            ..stored_row(&name, 1_700_000_000_001)
        });

        app.schema_restore.begin();
        refresh_once(&app, &app.config).await.expect("waits");
        assert!(
            fake.requests_snapshot().is_empty(),
            "no read while restoring"
        );

        // Restored from the store, so a delete on another replica removes it.
        replay_over(&app, &app.config, Vec::new()).await;
        assert!(graph_catalog::schema_exists(&name).await, "restored");
        refresh_once(&app, &app.config).await.expect("refreshes");
        assert!(graph_catalog::schema_exists(&name).await, "still stored");
        fake.shared.rows.lock().unwrap().clear();
        refresh_once(&app, &app.config).await.expect("refreshes");
        assert!(!graph_catalog::schema_exists(&name).await, "deleted there");
    }

    #[tokio::test]
    async fn an_overwrite_here_outranks_a_row_from_a_replica_whose_clock_is_ahead() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let app = app_state(fake.client(), None, persisted_config());
        // This process has seeded its stamps before the other row appears.
        register(&app, &unique_name("seeds-the-floor")).await;
        let name = unique_name("skewed");
        let ahead = Registration::now_ms() + 3_600_000;
        fake.shared.rows.lock().unwrap().push(Registration {
            payload: tiny_yaml(&name),
            ..stored_row(&name, ahead)
        });
        refresh_once(&app, &app.config).await.expect("refreshes");

        register(&app, &name).await;
        let stored = fake.rows_snapshot();
        let row = stored.iter().find(|r| r.name == name).expect("stored");
        assert!(
            row.registered_at_ms > ahead,
            "the overwrite must replace the older row, not lose to it"
        );
    }

    /// Register a schema the way `POST /schemas/load` does.
    async fn register(app: &Arc<AppState>, name: &str) {
        let body = body_json(
            load_schema_handler(State(app.clone()), Json(load_request(name, None))).await,
        )
        .await
        .expect("load 200");
        assert_eq!(body["persisted"], serde_json::json!(true), "{body}");
    }

    #[tokio::test]
    async fn racing_load_and_delete_of_one_name_cannot_leave_memory_and_store_disagreeing() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        fake.set_hold_inserts(true);
        let app = app_state(fake.client(), None, persisted_config());

        let name = unique_name("gate");
        let app_post = app.clone();
        let post_payload = LoadSchemaRequest {
            schema_name: name.clone(),
            config_content: tiny_yaml(&name),
            validate_schema: None,
            role: None,
        };
        let post = tokio::spawn(async move {
            body_json(load_schema_handler(State(app_post), Json(post_payload)).await).await
        });
        // The load is mid-write: the promise is that no concurrent DELETE can
        // interleave a store statement past this point.
        fake.wait_for("the held INSERT", Duration::from_secs(10), |reqs| {
            reqs.iter().any(|r| r.inserted.is_some())
        })
        .await;

        let app_delete = app.clone();
        let name_delete = name.clone();
        let delete = tokio::spawn(async move {
            body_json_resp(
                delete_schema_handler(
                    State(app_delete),
                    Path(name_delete),
                    Query(DeleteSchemaParams { role: None }),
                )
                .await,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            fake.delete_traffic_count(),
            0,
            "no DELETE-shaped store traffic may arrive while the load's \
             INSERT is still held — remove either handler's \
             `schema_registry_gate.lock()` and the DELETE races the held \
             write (this assert is that mutation's half)"
        );

        fake.release();
        let post_body = post.await.expect("post task").expect("post 200");
        let delete_body = delete.await.expect("delete task").expect("delete 200");
        assert_eq!(
            post_body["persisted"],
            serde_json::json!(true),
            "{post_body}"
        );
        assert_eq!(
            delete_body["persisted"],
            serde_json::json!(true),
            "{delete_body}"
        );

        // The money assert, memory against the fake's FINAL-collapsed table:
        // after the DELETE both sides agree the name is gone. The race
        // mutation ends `memory = gone, store = row` here (a restart would
        // resurrect a schema the operator deleted).
        let store_names: Vec<String> = fake.rows_snapshot().into_iter().map(|r| r.name).collect();
        assert!(
            store_names.is_empty(),
            "the store must hold nothing for the deleted name: {store_names:?}"
        );
        assert!(
            graph_catalog::get_graph_schema_by_name(&name)
                .await
                .is_err(),
            "memory must hold nothing for the deleted name"
        );
    }

    #[tokio::test]
    async fn the_endpoint_role_rides_on_the_registry_write() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let pool = Arc::new(
            RoleConnectionPool::new_with_params(
                &fake.url,
                "fake-user",
                "fake-pass",
                Some("default"),
                None,
                100,
            )
            .await
            .expect("role pool"),
        );
        let app = app_state(fake.client(), Some(pool), persisted_config());

        // Role-less write: the write client must not claim a role.
        let plain_name = unique_name("role-plain");
        let plain_body = body_json(
            load_schema_handler(
                State(app.clone()),
                Json(LoadSchemaRequest {
                    schema_name: plain_name.clone(),
                    config_content: tiny_yaml(&plain_name),
                    validate_schema: None,
                    role: None,
                }),
            )
            .await,
        )
        .await;
        fake.wait_for("the role-less INSERT", Duration::from_secs(10), |reqs| {
            reqs.iter().any(|r| r.inserted.is_some())
        })
        .await;
        assert_eq!(
            plain_body.expect("plain post 200")["persisted"],
            serde_json::json!(true)
        );

        // Role'd write: the endpoint's role must reach the write path.
        let writer_name = unique_name("role-writer");
        let writer_body = body_json(
            load_schema_handler(
                State(app.clone()),
                Json(LoadSchemaRequest {
                    schema_name: writer_name.clone(),
                    config_content: tiny_yaml(&writer_name),
                    validate_schema: None,
                    role: Some("writer".to_string()),
                }),
            )
            .await,
        )
        .await;
        fake.wait_for("the role'd INSERT", Duration::from_secs(10), |reqs| {
            reqs.iter().filter(|r| r.inserted.is_some()).count() >= 2
        })
        .await;
        assert_eq!(
            writer_body.expect("writer post 200")["persisted"],
            serde_json::json!(true)
        );

        let snapshot = fake.requests_snapshot();
        let inserts: Vec<&Recorded> = snapshot.iter().filter(|r| r.inserted.is_some()).collect();
        assert_eq!(inserts.len(), 2, "two plain INSERT statements expected");
        assert!(
            inserts[0].role.is_none(),
            "a registry write without `role` must not claim one (mutation: \
             ignore role → default client): {:?}",
            inserts[0].sql
        );
        assert_eq!(
            inserts[1].role.as_deref(),
            Some("writer"),
            "the write must run as the endpoint's role — a mutation that \
             drops `role` from `client_for_write` turns this red: {:?}",
            inserts[1].role
        );
    }

    #[tokio::test]
    async fn the_registry_table_is_created_once_per_process_not_per_operation() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let app = app_state(fake.client(), None, persisted_config());

        let names: Vec<String> = vec![unique_name("create-once-a"), unique_name("create-once-b")];
        for name in &names {
            let body = body_json(
                load_schema_handler(
                    State(app.clone()),
                    Json(LoadSchemaRequest {
                        schema_name: name.clone(),
                        config_content: tiny_yaml(name),
                        validate_schema: None,
                        role: None,
                    }),
                )
                .await,
            )
            .await;
            assert_eq!(
                body.expect("post 200")["persisted"],
                serde_json::json!(true)
            );
        }

        // A memory-path delete rides the same cached preparation.
        let delete_name = fake.rows_snapshot()[0].name.clone();
        let delete_body = body_json_resp(
            delete_schema_handler(
                State(app.clone()),
                Path(delete_name.clone()),
                Query(DeleteSchemaParams { role: None }),
            )
            .await,
        )
        .await;
        assert_eq!(
            delete_body.expect("delete 200")["persisted"],
            serde_json::json!(true)
        );

        assert_eq!(
            fake.create_count(),
            1,
            "issuing a CREATE before every operation (the round-1 design the \
             review called out) makes this 3; the process prepares its table \
             exactly once"
        );
        let store_names: Vec<String> = fake.rows_snapshot().into_iter().map(|r| r.name).collect();
        let survivor = names
            .iter()
            .find(|candidate| **candidate != delete_name)
            .expect("exactly one registration survives the delete");
        assert_eq!(
            store_names,
            vec![survivor.clone()],
            "the surviving registration stays stored: {store_names:?}"
        );
        assert!(
            graph_catalog::get_graph_schema_by_name(&delete_name)
                .await
                .is_err(),
            "the deleted schema must be gone from memory"
        );
    }

    #[tokio::test]
    async fn a_failed_create_falls_through_to_the_probe_and_still_stores() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        fake.set_create_fails(true);
        let app = app_state(fake.client(), None, persisted_config());

        let name = unique_name("least-privilege");
        let body = body_json(
            load_schema_handler(
                State(app),
                Json(LoadSchemaRequest {
                    schema_name: name.clone(),
                    config_content: tiny_yaml(&name),
                    validate_schema: None,
                    role: None,
                }),
            )
            .await,
        )
        .await;
        let body = body.expect("post 200");
        assert_eq!(
            body["persisted"],
            serde_json::json!(true),
            "a user without the CREATE grant must still persist (the \
             DBA-provisioned-table path); mutation: a failed CREATE fails \
             the ensure → body: {body}"
        );
        assert_eq!(
            fake.create_count(),
            1,
            "the CREATE was attempted, then the probes settled the layout"
        );
        assert!(
            fake.rows_snapshot().into_iter().any(|r| r.name == name),
            "sanity: the row is stored"
        );
    }

    #[tokio::test]
    async fn a_wedged_store_statement_degrades_within_the_bound() {
        let fake = FakeClickHouse::spawn().await;
        let mut inner = ClickhouseSchemaStore::new(fake.client());
        inner.call_bound = Duration::from_millis(20);
        inner.replay_bound = Duration::from_millis(60);
        // save_yaml lives on the SchemaStore enum (the handlers' door), not
        // on the concrete Clickhouse store.
        let store = SchemaStore::Clickhouse(Box::new(inner));
        fake.set_hang_create(true);

        let saved = tokio::time::timeout(
            Duration::from_secs(5),
            store.save_yaml(&unique_name("wedged"), "name: wedged", None),
        )
        .await;
        let outcome = saved.expect(
            "every store op must be bounded at ITS call site (`bound_call`): \
             save_yaml hung past the harness deadline, meaning the op itself \
             was left unbounded — remove `with_timeout_within` at a call \
             site and this assertion fires instead of the API hanging",
        );
        let outcome =
            outcome.expect_err("a wedged server must surface the bounded-call error, not success");
        assert!(
            outcome.contains("store unreachable"),
            "the wedged CREATE must surface as the mapped error, not the raw \
             one: {outcome}"
        );
        assert!(
            outcome.contains("'registry upsert'"),
            "the op name trails for the log trail: {outcome}"
        );
    }

    #[tokio::test]
    async fn a_failed_high_water_seed_never_caches_the_preparation_and_never_writes() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        fake.set_seed_fails(true);
        let app = app_state(fake.client(), None, persisted_config());

        let first = unique_name("seed-fail");
        let body = body_json(
            load_schema_handler(
                State(app.clone()),
                Json(LoadSchemaRequest {
                    schema_name: first.clone(),
                    config_content: tiny_yaml(&first),
                    validate_schema: None,
                    role: None,
                }),
            )
            .await,
        )
        .await;
        let body = body.expect("post 200");
        assert_eq!(
            body["persisted"],
            serde_json::json!(false),
            "item 1: the ensure fails when the floor's high-water read \
             fails; the write never happens — body: {body}"
        );
        assert_eq!(
            fake.insert_count(),
            0,
            "a seed that cannot be read must stop the write: the floor is \
             load-bearing (a row stamped below the table high-water wins the \
             collapse and a restart serves a stale schema)"
        );

        // The failure was NOT cached: fixing the store makes the very next
        // op succeed, having re-run the whole preparation.
        fake.set_seed_fails(false);
        let second = unique_name("seed-ok");
        let body = body_json(
            load_schema_handler(
                State(app),
                Json(LoadSchemaRequest {
                    schema_name: second.clone(),
                    config_content: tiny_yaml(&second),
                    validate_schema: None,
                    role: None,
                }),
            )
            .await,
        )
        .await;
        assert_eq!(
            body.expect("post 200")["persisted"],
            serde_json::json!(true)
        );
        assert_eq!(
            fake.create_count(),
            2,
            "the failed ensure ran once, its retry ran again — caching past \
             a failed seed (the pre-round-3 bug) answers false retries"
        );
        assert_eq!(fake.insert_count(), 1, "exactly the retry succeeds");
    }

    #[tokio::test]
    async fn a_floor_left_unseeded_cannot_stamp_below_the_table_high_water() {
        let fake = FakeClickHouse::spawn().await;
        let store = SchemaStore::Clickhouse(Box::new(ClickhouseSchemaStore::new(fake.client())));
        // 100 seconds past this process's wall clock: a stamp below this can
        // only come from a no-op seed (the mutation).
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let high_water = now_ms + 100_000_000;
        fake.set_high_water(high_water);

        let name = unique_name("seeded-floor");
        store
            .save_yaml(&name, "name: seeded-floor", None)
            .await
            .expect("the store write succeeds on a healthy fake");

        let inserted = fake.inserted_rows();
        assert_eq!(inserted.len(), 1, "exactly one write");
        assert!(
            inserted[0].registered_at_ms >= high_water,
            "the write's stamp ({}) must carry the SEEDED floor (= {high_water} \
             here, then strict-increase): a no-op seed leaves it at wall \
             clock and the row loses ReplacingMergeTree's collapse to an \
             older row",
            inserted[0].registered_at_ms
        );
    }

    #[tokio::test]
    async fn the_legacy_layout_restores_through_the_single_phase_select() {
        let fake = FakeClickHouse::spawn().await;
        fake.set_legacy_layout(true);
        let store = ClickhouseSchemaStore::new(fake.client());

        let first = Registration {
            name: "legacy-alpha".to_string(),
            source: SOURCE_API_LOAD.to_string(),
            format: FORMAT_YAML.to_string(),
            payload: "alpha-legacy-payload".to_string(),
            registry_version: REGISTRY_VERSION,
            registered_at_ms: 111,
        };
        let second = Registration {
            name: "legacy-bravo".to_string(),
            payload: "bravo-legacy-payload".to_string(),
            registered_at_ms: 222,
            ..first.clone()
        };
        fake.push_row(first);
        fake.push_row(second);

        let fetch = store
            .load_replay_rows(500, 16_777_216)
            .await
            .expect("a legacy table keeps restoring");
        assert_eq!(
            fetch.total_rows, 2,
            "the count read sees both rows before any budget math"
        );
        assert_eq!(fetch.fetched, 2);
        assert_eq!(fetch.restorable.len(), 2, "both rows are restorable");
        let payloads: Vec<&str> = fetch
            .restorable
            .iter()
            .map(|row| row.payload.as_str())
            .collect();
        assert!(
            payloads.contains(&"alpha-legacy-payload")
                && payloads.contains(&"bravo-legacy-payload"),
            "the legacy select carries the payloads themselves (mutation: a \
             legacy-layout select broken → empty payloads or an error): \
             {payloads:?}"
        );

        let snapshot = fake.requests_snapshot();
        let replay_reads: Vec<&str> = snapshot
            .iter()
            .map(|r| r.sql.as_str())
            .filter(|sql| sql.contains("sum("))
            .collect();
        assert_eq!(
            replay_reads.len(),
            1,
            "one layout probe fell through to the legacy shape: \
             {replay_reads:?}"
        );
        assert!(
            replay_reads[0].contains("sum(length(payload))"),
            "the legacy fetch answers through the single-phase select: {}",
            replay_reads[0]
        );
        assert!(
            !replay_reads[0].contains("sum(payload_len)"),
            "the legacy table has no payload_len column: {}",
            replay_reads[0]
        );
    }

    #[tokio::test]
    async fn phase_two_fetches_payloads_by_name_and_registered_at_ms() {
        let fake = FakeClickHouse::spawn().await;
        let store = ClickhouseSchemaStore::new(fake.client());

        fake.push_row(Registration {
            name: "pair-alpha".to_string(),
            source: SOURCE_API_LOAD.to_string(),
            format: FORMAT_YAML.to_string(),
            payload: "alpha-current-payload".to_string(),
            registry_version: REGISTRY_VERSION,
            registered_at_ms: 123,
        });
        fake.push_row(Registration {
            name: "pair-bravo".to_string(),
            source: SOURCE_API_LOAD.to_string(),
            format: FORMAT_YAML.to_string(),
            payload: "bravo-current-payload".to_string(),
            registry_version: REGISTRY_VERSION,
            registered_at_ms: 456,
        });

        let fetch = store.load_replay_rows(500, 16_777_216).await.expect("read");
        assert_eq!(fetch.restorable.len(), 2);
        for row in &fetch.restorable {
            let expected = match row.name.as_str() {
                "pair-alpha" => "alpha-current-payload",
                "pair-bravo" => "bravo-current-payload",
                other => panic!("unexpected row {other}"),
            };
            assert_eq!(
                row.payload, expected,
                "the payload must land on ITS (name, registered_at_ms) row"
            );
        }

        let snapshot = fake.requests_snapshot();
        let phase2_sqls: Vec<&str> = snapshot
            .iter()
            .map(|r| r.sql.as_str())
            .filter(|sql| sql.contains("SELECT name, registered_at_ms, payload"))
            .collect();
        assert_eq!(phase2_sqls.len(), 1, "one phase-2 fetch");
        let sql = phase2_sqls[0];
        assert!(
            sql.contains("(name, registered_at_ms) IN ("),
            "the phase-2 fetch keys rows by BOTH columns — reverting to a \
             name-only IN restores a rewritten row under stale metadata \
             (the round-3 note): {sql}"
        );
        assert!(
            sql.contains("('pair-alpha', 123)") && sql.contains("('pair-bravo', 456)"),
            "the binds arrive as client-substituted literals: {sql}"
        );
    }

    #[tokio::test]
    async fn a_failed_store_only_delete_answers_500_without_leaking_the_clickhouse_error() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        fake.set_delete_fails(true);
        // A row in the store, deliberately absent from memory: exactly the
        // state a failed replay leaves behind.
        fake.push_row(Registration {
            name: "store-only-faulty".to_string(),
            source: SOURCE_API_LOAD.to_string(),
            format: FORMAT_YAML.to_string(),
            payload: "rows".to_string(),
            registry_version: REGISTRY_VERSION,
            registered_at_ms: 42,
        });
        let app = app_state(fake.client(), None, persisted_config());

        let attempted = body_json_resp(
            delete_schema_handler(
                State(app),
                Path("store-only-faulty".to_string()),
                Query(DeleteSchemaParams { role: None }),
            )
            .await,
        )
        .await;
        let Err((status, body)) = attempted else {
            panic!("a failing store must not answer 200: {attempted:?}");
        };
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        let error = body["error"].as_str().expect("error body");
        assert!(
            error.contains("could not be deleted") && error.contains("registry store answered"),
            "item 4: the fixed message promises nothing about the store \
             internals — body: {error}"
        );
        assert!(
            !error.contains("d34dbeef"),
            "the ClickHouse-side fault detail stays in the log (the WARN), \
             never in an API body: {error}"
        );
    }

    #[test]
    fn the_endpoint_validators_refuse_what_the_registry_cannot_record_safely() {
        // The good cases first: the happy path must not trip anything.
        assert_eq!(schema_name_error_if_any("good-name2"), None);
        assert_eq!(schema_name_error_if_any(&"x".repeat(512)), None, "at cap");
        assert_eq!(role_error_if_any("writer"), None);
        // An empty role is NOT a validator error: both endpoints normalize ''
        // to no-role before the check (the round-one contract), and a stray
        // empty string must stay a default write, not a 400.
        assert_eq!(role_error_if_any(""), None);

        // Names: empty, control characters, over-cap — all refusals.
        assert!(schema_name_error_if_any("").is_some(), "empty name");
        assert!(
            schema_name_error_if_any("forged\nlog-line").is_some(),
            "a control character forges log lines"
        );
        assert!(schema_name_error_if_any("f\u{7}orged").is_some());
        assert!(
            schema_name_error_if_any(&"x".repeat(513)).is_some(),
            "past the cap"
        );

        // Roles: control characters and over-cap — refusals.
        assert!(
            role_error_if_any("candidate\nrole").is_some(),
            "the pool logs a first-seen role verbatim"
        );
        assert!(role_error_if_any(&"x".repeat(257)).is_some());
        assert_eq!(role_error_if_any(&"x".repeat(256)), None, "at cap");
    }
    // ----------------------------------------- round-four maintainer tests

    #[tokio::test]
    async fn a_dropped_post_does_not_abandon_its_store_write() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        fake.set_hold_inserts(true);
        let app = app_state(fake.client(), None, persisted_config());
        let name = unique_name("dropped-post");

        let request = tokio::spawn({
            let app = app.clone();
            let payload = load_request(&name, None);
            async move { load_schema_handler(State(app), Json(payload)).await.is_ok() }
        });
        fake.wait_for("the held INSERT", Duration::from_secs(10), |reqs| {
            reqs.iter().any(|r| r.inserted.is_some())
        })
        .await;

        // The client hangs up: axum drops the handler future.
        request.abort();
        let _ = request.await;
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(
            app.schema_registry_gate.clone().try_lock_owned().is_err(),
            "the in-flight store write still owns the gate (mutation: the \
             guard stays with the dropped handler and the next request \
             races the write)"
        );
        fake.release();
        let start = std::time::Instant::now();
        while !fake.rows_snapshot().iter().any(|r| r.name == name) {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "the store write was abandoned with the request: memory \
                 holds the schema, the store does not, and a restart serves \
                 the old one (mutation: await the store half in the handler \
                 instead of running it as its own task)"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::timeout(
            Duration::from_secs(5),
            app.schema_registry_gate.clone().lock_owned(),
        )
        .await
        .expect("the gate is free again once the store write ended");
    }

    #[tokio::test]
    async fn a_dropped_delete_does_not_leave_the_stored_row_behind() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let app = app_state(fake.client(), None, persisted_config());
        let name = unique_name("dropped-delete");
        body_json(load_schema_handler(State(app.clone()), Json(load_request(&name, None))).await)
            .await
            .expect("load 200");
        assert!(fake.rows_snapshot().iter().any(|r| r.name == name));

        fake.set_hang_on("DELETE FROM");
        let request = tokio::spawn({
            let app = app.clone();
            let name = name.clone();
            async move {
                delete_schema_handler(
                    State(app),
                    Path(name),
                    Query(DeleteSchemaParams { role: None }),
                )
                .await
                .is_ok()
            }
        });
        fake.wait_for("the held DELETE", Duration::from_secs(10), |reqs| {
            reqs.iter().any(|r| r.sql.contains("DELETE FROM"))
        })
        .await;
        request.abort();
        let _ = request.await;
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(
            app.schema_registry_gate.clone().try_lock_owned().is_err(),
            "the in-flight store delete still owns the gate"
        );
        fake.release();
        let start = std::time::Instant::now();
        while fake.rows_snapshot().iter().any(|r| r.name == name) {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "memory dropped the schema but the stored row survived the \
                 hung-up client: the next boot would resurrect it"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn a_dropped_store_only_delete_keeps_the_gate_and_still_deletes() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        // A row with no memory entry: the state a failed replay leaves.
        fake.push_row(stored_row("store-only-dropped", 7));
        let app = app_state(fake.client(), None, persisted_config());

        fake.set_hang_on("DELETE FROM");
        let request = tokio::spawn({
            let app = app.clone();
            async move {
                delete_schema_handler(
                    State(app),
                    Path("store-only-dropped".to_string()),
                    Query(DeleteSchemaParams { role: None }),
                )
                .await
                .is_ok()
            }
        });
        fake.wait_for("the held DELETE", Duration::from_secs(10), |reqs| {
            reqs.iter().any(|r| r.sql.contains("DELETE FROM"))
        })
        .await;
        request.abort();
        let _ = request.await;
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(
            app.schema_registry_gate.clone().try_lock_owned().is_err(),
            "the store-only delete's task owns the gate (mutation: the \
             store-only branch gets no gate, or awaits inline and the guard \
             dies with the dropped handler)"
        );
        fake.release();
        let start = std::time::Instant::now();
        while !fake.rows_snapshot().is_empty() {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "the store-only delete was abandoned with the request"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn the_store_only_delete_holds_the_gate_through_its_probe() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        fake.push_row(stored_row("store-only-probe", 7));
        let app = app_state(fake.client(), None, persisted_config());

        fake.set_hang_on("FINAL WHERE name =");
        let request = tokio::spawn({
            let app = app.clone();
            async move {
                body_json_resp(
                    delete_schema_handler(
                        State(app),
                        Path("store-only-probe".to_string()),
                        Query(DeleteSchemaParams { role: None }),
                    )
                    .await,
                )
                .await
            }
        });
        fake.wait_for("the held exists probe", Duration::from_secs(10), |reqs| {
            reqs.iter().any(|r| r.sql.contains("FINAL WHERE name ="))
        })
        .await;
        assert!(
            app.schema_registry_gate.clone().try_lock_owned().is_err(),
            "the gate is held across the probe -> delete pair (mutation: \
             the guard is dropped before the probe)"
        );
        fake.release();
        let body = request.await.expect("task").expect("store-only delete 200");
        assert_eq!(body["store_only"], serde_json::json!(true), "{body}");
        assert!(fake.rows_snapshot().is_empty());
    }

    #[tokio::test]
    async fn with_persistence_off_the_admin_gate_is_never_taken() {
        ensure_globals().await;
        let app = app_state_persistence_off();
        // A wedged load would hold the gate; with no store there is nothing
        // to keep in step, so no other call may queue behind it.
        let _held = app.schema_registry_gate.clone().lock_owned().await;

        let name = unique_name("gate-off");
        let loaded = tokio::time::timeout(
            Duration::from_secs(10),
            load_schema_handler(State(app.clone()), Json(load_request(&name, None))),
        )
        .await
        .expect("a load with persistence off must not queue behind the gate");
        let body = body_json(loaded).await.expect("load 200");
        assert!(
            body.get("persisted").is_none(),
            "off mode keeps the pre-feature body: {body}"
        );
        let deleted = tokio::time::timeout(
            Duration::from_secs(10),
            delete_schema_handler(
                State(app.clone()),
                Path(name),
                Query(DeleteSchemaParams { role: None }),
            ),
        )
        .await
        .expect("a delete with persistence off must not queue behind the gate");
        body_json_resp(deleted).await.expect("delete 200");
    }

    #[tokio::test]
    async fn with_persistence_on_a_held_gate_queues_the_call() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let app = app_state(fake.client(), None, persisted_config());
        let held = app.schema_registry_gate.clone().lock_owned().await;

        let name = unique_name("gate-on");
        let queued = tokio::time::timeout(
            Duration::from_millis(300),
            load_schema_handler(State(app.clone()), Json(load_request(&name, None))),
        )
        .await;
        assert!(
            queued.is_err(),
            "with a store the load must wait for the gate (mutation: gate \
             never taken)"
        );
        drop(held);
        body_json(load_schema_handler(State(app), Json(load_request(&name, None))).await)
            .await
            .expect("load 200 once the gate is free");
        assert_eq!(fake.insert_count(), 1, "only the call that ran wrote");
    }

    #[tokio::test]
    async fn the_handlers_refuse_unsafe_identifiers_before_any_store_contact() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let app = app_state(fake.client(), None, persisted_config());

        let too_long = "x".repeat(513);
        let bad_names = [
            "",
            "a\nb",
            "a\u{202E}b",
            "a\u{2028}b",
            "a\0b",
            too_long.as_str(),
        ];
        for bad in bad_names {
            let posted = body_json(
                load_schema_handler(State(app.clone()), Json(load_request(bad, None))).await,
            )
            .await;
            let Err((status, _)) = posted else {
                panic!("POST of name {bad:?} must be refused: {posted:?}");
            };
            assert_eq!(status, StatusCode::BAD_REQUEST, "POST name {bad:?}");

            let deleted = body_json_resp(
                delete_schema_handler(
                    State(app.clone()),
                    Path(bad.to_string()),
                    Query(DeleteSchemaParams { role: None }),
                )
                .await,
            )
            .await;
            let Err((status, _)) = deleted else {
                panic!("DELETE of name {bad:?} must be refused: {deleted:?}");
            };
            assert_eq!(status, StatusCode::BAD_REQUEST, "DELETE name {bad:?}");
        }

        let long_role = "r".repeat(257);
        for bad_role in ["a\nb", "a\u{202E}b", long_role.as_str()] {
            let posted = body_json(
                load_schema_handler(
                    State(app.clone()),
                    Json(load_request(&unique_name("bad-role"), Some(bad_role))),
                )
                .await,
            )
            .await;
            let Err((status, _)) = posted else {
                panic!("POST with role {bad_role:?} must be refused: {posted:?}");
            };
            assert_eq!(status, StatusCode::BAD_REQUEST, "POST role {bad_role:?}");

            let deleted = body_json_resp(
                delete_schema_handler(
                    State(app.clone()),
                    Path("fine-name".to_string()),
                    Query(DeleteSchemaParams {
                        role: Some(bad_role.to_string()),
                    }),
                )
                .await,
            )
            .await;
            let Err((status, _)) = deleted else {
                panic!("DELETE with role {bad_role:?} must be refused: {deleted:?}");
            };
            assert_eq!(status, StatusCode::BAD_REQUEST, "DELETE role {bad_role:?}");
        }

        assert!(
            fake.requests_snapshot().is_empty(),
            "a refused identifier must not reach the store (mutation: a \
             handler's validator removed): {:?}",
            fake.requests_snapshot()
                .iter()
                .map(|r| r.sql.clone())
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn the_delete_role_rides_on_the_registry_delete() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let pool = role_pool_for(&fake.url).await;
        let app = app_state(fake.client(), Some(pool), persisted_config());

        // Memory path: the schema is registered, then retired with a role.
        let with_role = unique_name("del-role");
        let without_role = unique_name("del-plain");
        for name in [&with_role, &without_role] {
            body_json(
                load_schema_handler(State(app.clone()), Json(load_request(name, None))).await,
            )
            .await
            .expect("load 200");
        }
        body_json_resp(
            delete_schema_handler(
                State(app.clone()),
                Path(with_role.clone()),
                Query(DeleteSchemaParams {
                    role: Some("writer".to_string()),
                }),
            )
            .await,
        )
        .await
        .expect("delete 200");
        body_json_resp(
            delete_schema_handler(
                State(app.clone()),
                Path(without_role.clone()),
                Query(DeleteSchemaParams { role: None }),
            )
            .await,
        )
        .await
        .expect("delete 200");

        // Store-only path: a row with no memory entry.
        let store_only = unique_name("del-store-only");
        fake.push_row(stored_row(&store_only, 42));
        body_json_resp(
            delete_schema_handler(
                State(app.clone()),
                Path(store_only.clone()),
                Query(DeleteSchemaParams {
                    role: Some("writer".to_string()),
                }),
            )
            .await,
        )
        .await
        .expect("store-only delete 200");

        let role_of_delete = |name: &str| -> Option<Option<String>> {
            fake.requests_snapshot()
                .into_iter()
                .find(|r| r.sql.contains("DELETE FROM") && r.sql.contains(name))
                .map(|r| r.role)
        };
        assert_eq!(
            role_of_delete(&with_role),
            Some(Some("writer".to_string())),
            "the memory-path delete must run as the endpoint's role"
        );
        assert_eq!(
            role_of_delete(&without_role),
            Some(None),
            "a delete without `role` must not claim one"
        );
        assert_eq!(
            role_of_delete(&store_only),
            Some(Some("writer".to_string())),
            "the store-only delete must run as the endpoint's role"
        );
    }

    #[tokio::test]
    async fn every_store_op_is_bounded_at_its_own_call_site() {
        for (op, hung_statement) in [
            ("exists", "FINAL WHERE name ="),
            ("delete", "DELETE FROM"),
            ("replay read", "sum(payload_len) OVER"),
        ] {
            let fake = FakeClickHouse::spawn().await;
            fake.set_hang_on(hung_statement);
            let mut store = ClickhouseSchemaStore::new(fake.client());
            store.call_bound = Duration::from_millis(40);
            store.replay_bound = Duration::from_millis(80);

            let outcome = tokio::time::timeout(Duration::from_secs(5), async {
                match op {
                    "exists" => store.exists("n").await.map(|_| ()),
                    "delete" => store.delete("n", None).await.map(|_| ()),
                    _ => store.load_replay_rows(500, 1 << 20).await.map(|_| ()),
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{op}: a wedged statement hung past the harness deadline — \
                     the op is unbounded at its call site"
                )
            });
            let err = outcome.expect_err("a wedged statement must not succeed");
            assert!(
                err.contains("store unreachable"),
                "{op}: the bound maps to the unreachable error: {err}"
            );
        }
    }

    #[tokio::test]
    async fn the_replay_read_runs_under_its_own_longer_bound() {
        let fake = FakeClickHouse::spawn().await;
        fake.push_row(stored_row("slow-a", 1));
        fake.push_row(stored_row("slow-b", 2));
        // A healthy, slow link: each statement answers in 40 ms, the replay
        // makes six of them. The write bound would call that an outage.
        fake.set_delay_ms(40);
        let mut store = ClickhouseSchemaStore::new(fake.client());
        store.call_bound = Duration::from_millis(100);
        store.replay_bound = Duration::from_secs(10);

        let fetch = store
            .load_replay_rows(500, 1 << 20)
            .await
            .expect("the replay read is bounded by replay_bound, not call_bound");
        assert_eq!(fetch.restorable.len(), 2);
    }

    #[tokio::test]
    async fn a_store_that_refuses_lightweight_deletes_falls_back_to_alter_delete() {
        let fake = FakeClickHouse::spawn().await;
        fake.set_lightweight_delete_fails(true);
        fake.push_row(stored_row("fallback", 1));
        let store = ClickhouseSchemaStore::new(fake.client());

        store
            .delete("fallback", None)
            .await
            .expect("the ALTER ... DELETE fallback must retire the row");
        assert!(fake.rows_snapshot().is_empty(), "the row is gone");
        assert!(
            fake.requests_snapshot()
                .iter()
                .any(|r| r.sql.contains("ALTER TABLE")),
            "the fallback statement was issued"
        );
    }

    #[tokio::test]
    async fn a_delete_clickhouse_acknowledged_but_lost_is_sent_again() {
        for lightweight_fails in [false, true] {
            let fake = FakeClickHouse::spawn().await;
            fake.set_lightweight_delete_fails(lightweight_fails);
            fake.push_row(stored_row("lost", 5));
            fake.push_row(stored_row("other", 6));
            fake.set_lost_deletes(2);
            let store = ClickhouseSchemaStore::new(fake.client());

            assert_eq!(store.delete("lost", None).await, Ok(true));
            let left: Vec<String> = fake.rows_snapshot().into_iter().map(|r| r.name).collect();
            assert_eq!(
                left,
                ["other"],
                "an acknowledged delete left its row (mutation: trust the \
                 acknowledgement instead of reading the table)"
            );
        }
    }

    #[tokio::test]
    async fn a_delete_that_never_takes_effect_is_an_error() {
        let fake = FakeClickHouse::spawn().await;
        fake.push_row(stored_row("stuck", 5));
        fake.set_lost_deletes(u64::MAX);
        let store = ClickhouseSchemaStore::new(fake.client());

        let err = store
            .delete("stuck", None)
            .await
            .expect_err("the row is still there: the delete did not succeed");
        assert!(err.contains("still there"), "{err}");
        assert_eq!(fake.delete_statement_count(), DELETE_ATTEMPTS as usize);
    }

    #[tokio::test]
    async fn a_retried_delete_keeps_what_another_server_registered_since() {
        let fake = FakeClickHouse::spawn().await;
        fake.push_row(stored_row("shared", 5));
        fake.set_registered_during_delete(stored_row("shared", 9));
        fake.set_lost_deletes(1);
        let store = ClickhouseSchemaStore::new(fake.client());

        assert_eq!(store.delete("shared", None).await, Ok(true));
        let left: Vec<u64> = fake
            .rows_snapshot()
            .into_iter()
            .map(|r| r.registered_at_ms)
            .collect();
        assert_eq!(
            left,
            [9],
            "the old row goes, the newer registration stays (mutation: the \
             retry deletes by name alone)"
        );
    }

    #[tokio::test]
    async fn a_failing_store_delete_after_the_memory_removal_is_a_200_not_persisted() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        let app = app_state(fake.client(), None, persisted_config());
        let name = unique_name("del-store-fails");
        body_json(load_schema_handler(State(app.clone()), Json(load_request(&name, None))).await)
            .await
            .expect("load 200");

        fake.set_delete_fails(true);
        let body = body_json_resp(
            delete_schema_handler(
                State(app),
                Path(name.clone()),
                Query(DeleteSchemaParams { role: None }),
            )
            .await,
        )
        .await
        .expect("the schema is gone from memory: the retirement is a 200");
        assert_eq!(body["persisted"], serde_json::json!(false), "{body}");
        assert!(
            !body.to_string().contains("d34dbeef"),
            "no ClickHouse text in the body: {body}"
        );
        assert!(
            graph_catalog::get_graph_schema_by_name(&name)
                .await
                .is_err(),
            "memory no longer holds it"
        );
    }

    #[tokio::test]
    async fn an_unreadable_exists_probe_is_a_404_not_a_delete() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        fake.push_row(stored_row("probe-unreadable", 1));
        fake.set_fail_on("FINAL WHERE name =");
        let app = app_state(fake.client(), None, persisted_config());

        let attempted = body_json_resp(
            delete_schema_handler(
                State(app),
                Path("probe-unreadable".to_string()),
                Query(DeleteSchemaParams { role: None }),
            )
            .await,
        )
        .await;
        let Err((status, _)) = attempted else {
            panic!("an unprovable row must not be reported deleted: {attempted:?}");
        };
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            fake.delete_statement_count(),
            0,
            "no DELETE statement may follow a probe that could not read"
        );
    }

    #[tokio::test]
    async fn a_rejected_insert_answers_persisted_false() {
        ensure_globals().await;
        let fake = FakeClickHouse::spawn().await;
        fake.set_insert_fails(true);
        let app = app_state(fake.client(), None, persisted_config());
        let name = unique_name("insert-fails");

        let body =
            body_json(load_schema_handler(State(app), Json(load_request(&name, None))).await)
                .await
                .expect("a failed store never fails the registration");
        assert_eq!(body["persisted"], serde_json::json!(false), "{body}");
        assert!(fake.rows_snapshot().is_empty(), "nothing was stored");
        assert!(
            graph_catalog::get_graph_schema_by_name(&name).await.is_ok(),
            "the schema is live in memory"
        );
    }

    #[tokio::test]
    async fn a_row_lost_between_the_replay_reads_is_counted_not_restored_empty() {
        let fake = FakeClickHouse::spawn().await;
        fake.push_row(stored_row("stays", 1));
        fake.push_row(stored_row("vanishes", 2));
        fake.set_vanish_after_phase1("vanishes");
        let store = ClickhouseSchemaStore::new(fake.client());

        let fetch = store.load_replay_rows(500, 1 << 20).await.expect("read");
        assert_eq!(fetch.restorable.len(), 1, "{:?}", fetch.restorable);
        assert_eq!(fetch.restorable[0].name, "stays");
        assert_eq!(fetch.vanished, 1);
        assert_eq!(
            fetch.fetched, 2,
            "a row lost between the reads was still fetched: it is not one \
             the budget left out"
        );
    }

    #[tokio::test]
    async fn stored_rows_with_names_the_api_refuses_are_skipped_not_restored() {
        let fake = FakeClickHouse::spawn().await;
        fake.push_row(stored_row("fine", 1));
        fake.push_row(stored_row("", 2));
        fake.push_row(stored_row("forged\nentry", 3));
        let store = ClickhouseSchemaStore::new(fake.client());

        let fetch = store.load_replay_rows(500, 1 << 20).await.expect("read");
        assert_eq!(fetch.restorable.len(), 1);
        assert_eq!(fetch.restorable[0].name, "fine");
        assert_eq!(fetch.invalid_name.len(), 2);
        assert_eq!(fetch.fetched, 3);
    }
}
