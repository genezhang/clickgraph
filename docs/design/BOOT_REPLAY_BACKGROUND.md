# Spec: Background Boot Replay (listen first, restore after)

Status: implemented (2026-12-31): #1674 (background restore, `/ready`), #1675 (ClickHouse ping). Open: Bolt and `POST /query/sql` during a restore, and the Helm chart's readiness probe.
Owner: hari2353
Extends: `docs/design/SCHEMA_PERSISTENCE.md` (boot replay, section "Boot replay")

## Objective

With `CLICKGRAPH_SCHEMA_PERSISTENCE=clickhouse`, `run_server` runs `schema_registry::replay` to completion before it binds the HTTP and Bolt listeners. Replay restores one schema at a time (`load_schema_from_content`, one ClickHouse engine-detection round trip per table). Startup time therefore grows linearly with the number of registered schemas.

Production evidence (US CAI PRD, 281 tenant schemas, Dec 2026): about 0.95 s per schema, about 280 s from container start to "listening". A Kubernetes liveness probe on `/health` (60 s initial delay, 3 failures at 10 s) kills the pod at about 110 s, mid-replay. The pod restarts into the same replay and never becomes ready (CrashLoopBackOff, about 270 restarts).

Objective: the process opens its listeners within seconds of start regardless of how many schemas are persisted, and finishes the restore in the background, while keeping the existing guarantee that a client is never served a wrong answer for a persisted schema.

Who: operators running ClickGraph as a service with many persisted schemas, and orchestrators (Kubernetes) that probe the process.

## Behavior

Opt-in, so default behavior stays byte-for-byte unchanged:

`CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND = false (default) | true`.

When true:

1. `run_server` binds HTTP (and Bolt if enabled) first, then spawns replay as one background task. When replay is unnecessary (persistence off, no client) nothing changes.
2. `GET /health` keeps returning 200 as soon as the process is up (liveness: the process is alive, not stuck). The JSON gains one additive field `schema_restore: "off" | "in_progress" | "complete"`.
3. New `GET /ready` (readiness): 503 with `{"status":"restoring","restored":N,"total":M}` until replay finishes, then 200 `{"status":"ready"}`. Replay finishing with failed or skipped rows still ends in `complete` (same degraded-boot contract as today: one bad row never blocks the boot). `/ready` also pings ClickHouse (`SELECT 1`, one second) whether or not the flag is on, and answers 503 `unavailable` when it fails; Databricks and embedded mode are not pinged.
4. While replay is `in_progress`, a request for a schema name that is not registered yet returns 503 + `Retry-After: 5` and `"schema restore in progress"` instead of 404. After `complete` the existing 404 behavior returns. (Prevents a client from treating a not-yet-restored tenant as nonexistent.) `GET /schemas` carries `"schema_restore": "in_progress"`, because its list is not complete yet. Not covered yet: Bolt and `POST /query/sql` still answer "schema not found", so the readiness probe has to point at `/ready`.
5. Live registration vs replay: replay takes `schema_registry_gate` once per row and skips a row whose name is already registered (a live `POST /schemas/load` or `DELETE` that happened since boot wins over the older stored row), logged at INFO like the existing config-shadow rule. Today the gate is untouched at replay because nothing else can run yet; this closes the new race.

Replay logic itself (budgets, ordering, per-row failure handling, summary line) is reused unchanged.

## Commands

- Format: `cargo fmt --all`
- Lint: `cargo clippy --all-targets`
- Unit: `cargo test --lib schema_registry`
- Router: `cargo test --lib server::`
- Build: `cargo build --release`
- E2E: `scripts/test/boot_replay_background_e2e.sh` (new; docker compose + ClickHouse)

Local machine has no Rust toolchain; run through Docker (`docker run --rm -v "$PWD":/w -w /w rust:1.94.1 <command>`), the same toolchain `rust-toolchain.toml` pins.

## Project Structure

- `src/config.rs` — new field `schema_replay_background` (+ env parse, tests)
- `src/server/mod.rs` — `run_server`: bind before replay when flag set; `/ready` route
- `src/server/schema_registry.rs` — replay: gate per row, skip live-registered names, progress state
- `src/server/handlers.rs` — `health_check` adds `schema_restore`; `ready_handler`; 503 on not-found while restoring
- `docs/design/BOOT_REPLAY_BACKGROUND.md` — this spec
- `scripts/test/boot_replay_background_e2e.sh`

## Code Style

Follow surrounding code: `log::info!/warn!` with `log_safe(&name)` for any stored name, `Arc<AtomicU8>`-style small shared state in `AppState`, errors as `Result<_, String>` where the module already does.
