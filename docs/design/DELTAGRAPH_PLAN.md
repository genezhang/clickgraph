# DeltaGraph — Implementation Plan

A phased plan for porting ClickGraph to Databricks / Delta Lake as **DeltaGraph**, while keeping a single shared codebase. Drafted 2026-05-15.

## TL;DR

- **One repo, one library crate, two binaries** (`clickgraph`, `deltagraph`). Dialect is a runtime choice backed by a small set of traits.
- **~3.4% of code is ClickHouse-specific** (~7,400 of 215,924 LoC). The Cypher parser, query planner, Bolt protocol, and most of the render plan are dialect-neutral. Forking would duplicate 200K LoC to specialize 7K.
- **DeltaGraph v1 = remote-only**, executing against Databricks SQL Warehouse via the Statement Execution REST API. No embedded mode (chDB stays exclusive to ClickGraph).
- The refactor required to make this clean *also* pays back as ClickGraph simplification — most notably splitting `plan_builder_utils.rs` (12K-line regression hotspot) and pulling SQL strings out of `render_plan/`.
- **Estimated effort: 4–6 weeks** with the codebase in head. Phased so ClickGraph stays green throughout.

## 1. Architecture

### Crate layout (unchanged on disk, new traits inside)

```
clickgraph/                  # Core library + clickgraph binary + deltagraph binary
  src/
    open_cypher_parser/      # Unchanged — dialect-neutral
    query_planner/           # Unchanged — dialect-neutral
    render_plan/              # Pulled apart: structure stays here, SQL text moves out
    sql_generator/            # RENAMED from clickhouse_query_generator/
      mod.rs                  # SqlEmitter trait, common emission helpers
      ast.rs                  # Optional: thin SQL AST (see §6)
      emitters/
        clickhouse.rs         # Current logic, behind the trait
        databricks.rs         # New
      function_mapper/
        mod.rs                # FunctionMapper trait
        clickhouse.rs
        databricks.rs
      vlp/                    # CTE structure (neutral) + per-dialect text
        structure.rs          # Anchor + recursive step as a tree (no SQL text)
        clickhouse.rs         # current variable_length_cte.rs lives here
        databricks.rs
    executor/
      mod.rs                  # QueryExecutor trait (already roughly exists)
      clickhouse_http.rs      # ex server/clickhouse_client.rs
      chdb_embedded.rs        # unchanged
      databricks_sql.rs       # NEW — Statement Execution REST
    catalog/                  # ex graph_catalog/
      mod.rs                  # CatalogProbe trait
      clickhouse_probe.rs     # ex engine_detection.rs
      databricks_probe.rs     # Unity Catalog (3-tier)
    server/
      bolt_protocol/          # Unchanged — already dialect-neutral
      http/                   # Unchanged — already dialect-neutral
  bin/
    clickgraph.rs             # defaults Dialect::ClickHouse
    deltagraph.rs             # defaults Dialect::Databricks
```

No new workspace member. Single library crate, two `[[bin]]` entries.

### The traits

```rust
// sql_generator/mod.rs
pub trait SqlEmitter: Send + Sync {
    fn dialect(&self) -> Dialect;
    fn function_mapper(&self) -> &dyn FunctionMapper;
    fn quote_ident(&self, name: &str) -> String;
    fn literal(&self, value: &Value) -> String;
    fn emit_vlp_recursive(&self, plan: &VlpStructure) -> String;
    fn emit_select(&self, select: &RenderSelect) -> String;
    fn emit_join(&self, join: &RenderJoin) -> String;
    fn emit_array_subscript(&self, base: &str, index: &str) -> String; // CH 1-based vs Spark element_at
    fn emit_collect(&self, expr: &str) -> String;                       // groupArray vs collect_list
    fn emit_unnest(&self, array_expr: &str, alias: &str) -> String;     // arrayJoin vs LATERAL VIEW explode
    fn supports_recursive_cte(&self) -> bool { true }
    fn null_safe_equal(&self) -> &'static str;                          // <=> in Spark; isNotNull(...) AND ... in CH
}

// sql_generator/function_mapper/mod.rs
pub trait FunctionMapper: Send + Sync {
    fn map_scalar(&self, name: &str, args: &[String]) -> Result<String, FunctionError>;
    fn map_aggregate(&self, name: &str, args: &[String], distinct: bool) -> Result<String, FunctionError>;
    fn map_temporal(&self, name: &str, args: &[String]) -> Result<String, FunctionError>;
}

// executor/mod.rs (formalize what exists today)
#[async_trait]
pub trait QueryExecutor: Send + Sync {
    async fn execute(&self, sql: &str, params: &Params) -> Result<ResultSet>;
    fn dialect(&self) -> Dialect;
}

// catalog/mod.rs
#[async_trait]
pub trait CatalogProbe: Send + Sync {
    async fn list_tables(&self, namespace: &Namespace) -> Result<Vec<TableInfo>>;
    async fn describe_columns(&self, table: &QualifiedName) -> Result<Vec<ColumnInfo>>;
    async fn detect_engine(&self, table: &QualifiedName) -> Result<EngineHint>;
}
```

### Why one library crate, not two

A `deltagraph` crate that depends on `clickgraph-core` would force every internal refactor in core to be a public API change. With one crate, the trait boundary is internal and you can iterate. The two `bin/*.rs` files are ~20 lines each — they only differ in which `SqlEmitter` and `QueryExecutor` they wire up by default.

## 2. SQL dialect mapping

### Function translation (ClickHouse → Spark SQL)

| ClickHouse | Spark SQL / Databricks | Notes |
|---|---|---|
| `groupArray(x)` | `collect_list(x)` | order not guaranteed in either; same semantics |
| `groupUniqArray(x)` | `collect_set(x)` | |
| `arrayElement(a, i)` | `element_at(a, i)` | both 1-indexed; `a[i]` in Spark is 0-indexed — **do not use `[]`** |
| `arrayMap(x -> f(x), a)` | `transform(a, x -> f(x))` | |
| `arrayFilter(x -> p(x), a)` | `filter(a, x -> p(x))` | |
| `arrayCount(x -> p(x), a)` | `size(filter(a, x -> p(x)))` | |
| `arraySort(a)` | `array_sort(a)` | |
| `arrayJoin(a)` | `LATERAL VIEW explode(a) t AS x` | **structural difference** — needs FROM-clause rewrite |
| `has(a, x)` | `array_contains(a, x)` | |
| `tuple(...)` | `struct(...)` | |
| `toString(x)` | `cast(x as string)` | |
| `toInt64(x)` | `cast(x as bigint)` | |
| `toFloat64(x)` | `cast(x as double)` | |
| `toDateTime(x)` | `to_timestamp(x)` | |
| `toUnixTimestamp(x)` | `unix_timestamp(x)` | |
| `minOrNull(x)` | `min(x)` | Spark `min` already returns NULL for empty |
| `ifNull(x, y)` | `coalesce(x, y)` or `ifnull(x, y)` | |
| `if(c, a, b)` | `if(c, a, b)` | works in both, but Spark also has CASE — prefer `CASE` for portability |
| `length(a)` (array) | `size(a)` | Spark `length` is string-only |
| `lengthUTF8(s)` | `length(s)` | string length |
| `argMin(v, k)` / `argMax(v, k)` | `min_by(v, k)` / `max_by(v, k)` | |
| `countDistinct(x)` | `count(distinct x)` | |
| `countIf(p)` | `count_if(p)` (DBR 13.1+) or `sum(if(p, 1, 0))` | |
| `quantile(0.5)(x)` | `percentile_approx(x, 0.5)` | |
| ``m['k']`` (Map access) | `element_at(m, 'k')` or `m['k']` | both work; prefer `element_at` for NULL-safety |
| `JSONExtract(j, 'p')` | `j:p` (Databricks shorthand) or `get_json_object(j, '$.p')` | |
| `tupleElement(t, 'f')` | `t.f` | for struct fields |
| `LowCardinality(T)` | `T` | drop the wrapper — Spark has no equivalent, transparent |
| `Nullable(T)` | `T` (Spark types are nullable by default) | |

A function-mapping unit test that pins each row of this table is the safest insurance.

### Recursive CTE / VLP

ClickHouse and Spark SQL both accept `WITH RECURSIVE`. Spark 3.4+ / DBR 14.1+ is required. Two practical differences:

1. **Photon does not accelerate recursive CTEs** — VLP queries on DeltaGraph will run on standard Spark, not Photon. Expect 2–10× slower than ClickHouse on equivalent shapes. Communicate this to users.
2. **Path materialization shape** — ClickGraph today uses `groupArray` to accumulate path elements inside the recursive step, then `arrayJoin` to unfold for the final result. In Spark, accumulate with `collect_list` and unfold with `LATERAL VIEW explode`, which moves from the SELECT list into the FROM clause. The neutral `VlpStructure` in `sql_generator/vlp/structure.rs` should expose "accumulator" and "unfolder" as logical operations; the dialect emitter chooses syntax.

`variable_length_cte.rs` (~850 LoC) is centralized — this is the single biggest porting target.

### Types & literals

`graph_catalog/schema_types.rs::to_sql_literal(value, dialect)` already has a PostgreSQL stub. Extend the same pattern:

- `DateTime` → `toDateTime('...')` (CH) vs `timestamp '...'` (Spark)
- `Date` → `toDate('...')` (CH) vs `date '...'` (Spark)
- `UUID` → `toUUID('...')` (CH) vs `'...'` (Spark — no native UUID, store as STRING)
- String escaping: CH backslash-escape, Spark single-quote-double; SQL injection surface is the same.

### NULL & equality semantics

Spark has `IS NOT DISTINCT FROM` and `<=>` for NULL-safe equality. ClickGraph currently leans on ClickHouse's `join_use_nulls=1` session setting for OPTIONAL MATCH. **Spark does not need this** — standard SQL NULL semantics apply to LEFT JOIN. This is a *simplification* on the Databricks side, but watch for tests that assume the `join_use_nulls` semantics.

### Catalog (3-tier vs 2-tier)

- ClickHouse: `database.table`
- Databricks Unity Catalog: `catalog.schema.table`

Add an optional `catalog` field to the YAML schema config, used only by the Databricks probe. Schema YAML stays human-portable; only fully-qualified names change.

## 3. Databricks SQL Warehouse executor

### API choice: Statement Execution API

`POST /api/2.0/sql/statements` — submit; returns statement_id. Poll `GET /api/2.0/sql/statements/{id}` until `state=SUCCEEDED`, then read `result.data_array` (or chunked `external_links` for large results). Async with polling; no JDBC driver, no JVM, no extra deps beyond `reqwest`.

### Crate / module

```
src/executor/databricks_sql.rs
```

Configuration:

```rust
pub struct DatabricksConfig {
    pub workspace_url: String,            // https://<workspace>.cloud.databricks.com
    pub warehouse_id: String,             // SQL Warehouse ID
    pub auth: DatabricksAuth,             // PersonalAccessToken | OAuthM2M
    pub catalog: Option<String>,          // Unity Catalog default
    pub schema: Option<String>,
    pub wait_timeout_seconds: u32,        // default 50 (max allowed by API for sync mode)
    pub disposition: ResultDisposition,   // INLINE for small results, EXTERNAL_LINKS for large
}
```

### Auth

- **PAT** for v1 — simplest, matches ClickHouse `CLICKHOUSE_USER`/`PASSWORD` ergonomics. Env vars: `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_WAREHOUSE_ID`.
- **OAuth M2M** as fast-follow — Databricks is steering customers toward service principals.

### Result handling

Result rows arrive as `data_array: [[v, v, v], ...]` with a parallel `schema.columns`. Map Databricks types to ClickGraph `Value` enum:

| Databricks | ClickGraph Value | Note |
|---|---|---|
| BOOLEAN | Bool | |
| TINYINT/SMALLINT/INT/BIGINT | Int64 | upcast to i64 |
| FLOAT/DOUBLE | Float64 | |
| STRING | String | |
| DATE | Date | ISO string |
| TIMESTAMP | DateTime | ISO string |
| DECIMAL | String | preserve precision; or `Decimal` if you add it |
| ARRAY<T> | List<Value> | JSON array in `data_array` |
| MAP<K,V> | Map<Value, Value> | JSON object |
| STRUCT | Map<String, Value> | JSON object with field names |

### Error mapping

Databricks error codes (e.g., `PARSE_SYNTAX_ERROR`, `TABLE_OR_VIEW_NOT_FOUND`) map to existing `ClickGraphError` variants; add a `DatabricksError(code, message)` for the long tail.

### What does *not* port: chDB

chDB is in-process ClickHouse. No Spark equivalent that fits in a Rust binary. **DeltaGraph v1 ships remote-only.** The `--features embedded` flag on `clickgraph-ffi` continues to exist; the Databricks build of FFI / Python / Go bindings simply doesn't enable it.

## 4. Phased plan

Each phase ends with main green: existing ClickGraph tests pass.

### Phase 0 — Decoupling (2 weeks, ClickGraph-only changes)

Goal: introduce the trait boundary without changing behavior. ClickGraph stays the only emitter.

- **0.1** Introduce `Dialect` enum + `SqlEmitter` trait (empty default impls forwarding to existing code).
- **0.2** Move ClickHouse-specific function names out of `render_plan/select_builder.rs`, `render_expr.rs`, etc. into `FunctionMapper::clickhouse`. Audit with `rg 'groupArray|arrayMap|arrayJoin|arrayElement|arrayCount|arrayFilter|argMin|argMax|tuple\(|toString|toInt64|minOrNull|LowCardinality|countIf' src/render_plan/`.
- **0.3** Rename `clickhouse_query_generator/` → `sql_generator/`. Move existing code into `sql_generator/emitters/clickhouse.rs`. Re-export under old paths for one cycle to avoid mass churn.
- **0.4** Extract VLP structure from `variable_length_cte.rs` — split into `vlp/structure.rs` (neutral tree of Anchor/Step/Accumulator/Unfolder) and `vlp/clickhouse.rs` (text emission).
- **0.5** **Split `plan_builder_utils.rs`** (12K lines, regression hotspot). Proposed slices:
  - `with_to_cte/` (WITH→CTE transformation, ~3K)
  - `cte_property_rewrite.rs` (~2K)
  - `optional_match_postprocess.rs` (~2K)
  - `node_identity_rewrite.rs` (~1.5K)
  - `aggregation_helpers.rs` (~1.5K)
  - the rest stays in `plan_builder_utils.rs` as a clearly-named "misc" home for the truly cross-cutting helpers
  This phase is *the* simplification dividend. Even if DeltaGraph never ships, this is worth doing.
- **0.6** Snapshot tests stay against ClickHouse output. Run `cargo test` after each commit.

**Exit criteria:** all 1,600 Rust tests + ~3,026 Python integration tests green. No new dialect added yet.

### Phase 1 — Databricks emitter (1.5 weeks)

- **1.1** `emitters/databricks.rs` skeleton. Implement easy methods first: `quote_ident`, `literal`, basic `emit_select` / `emit_join`.
- **1.2** `function_mapper/databricks.rs` — complete the table in §2 with unit tests pinning each mapping.
- **1.3** `vlp/databricks.rs` — recursive CTE emission, lateral explode for unfolding.
- **1.4** Snapshot tests: add `.expected.databricks.sql` siblings for the ~31 `insta` snapshot tests. Use a `#[parametrize_dialect]` macro or rstest-style helper to run each render test against both emitters.
- **1.5** `cargo test --features databricks_emitter` runs both emitters; CI runs both.

**Exit criteria:** all snapshot tests have a Databricks baseline; both `cargo test`s green. No execution yet.

### Phase 2 — Databricks executor (1 week)

- **2.1** `executor/databricks_sql.rs` — Statement Execution API client over `reqwest`. Submit / poll / fetch.
- **2.2** Result row → `Value` mapping (§3).
- **2.3** Error mapping.
- **2.4** Auth: PAT v1, OAuth M2M behind a feature flag for v1.1.
- **2.5** Integration test harness — small Delta table seeded by a setup script; runs in CI against a Databricks SQL Warehouse (use a free-tier serverless warehouse, gated by `DATABRICKS_TOKEN` secret — skip when unset).

**Exit criteria:** `MATCH (n:Person) RETURN n.name LIMIT 10` works end-to-end against a real Databricks warehouse.

### Phase 3 — Catalog & schema discovery (0.5 week)

- **3.1** `catalog/databricks_probe.rs` — `SHOW TABLES IN catalog.schema`, `DESCRIBE TABLE EXTENDED`.
- **3.2** Optional `catalog:` field in `GraphSchema` YAML.
- **3.3** `cg schema discover` (LLM-assisted) — already provider-pluggable. Test against Unity Catalog tables.

### Phase 4 — Packaging & bindings (0.5 week)

- **4.1** `bin/deltagraph.rs` — defaults to `Dialect::Databricks`, reads `DATABRICKS_*` env vars, exposes `--databricks-host` / `--warehouse-id` flags.
- **4.2** `cg --dialect databricks ...` — `cg` CLI gets a dialect flag.
- **4.3** Bolt protocol works unchanged. Test Neo4j Browser → DeltaGraph → Databricks end-to-end. **This is the killer demo.**
- **4.4** Go / Python / FFI bindings: add `RemoteConfig::Databricks` variant alongside the existing ClickHouse `RemoteConfig`.

### Phase 5 — Docs, release (0.5 week)

- Update `STATUS.md` with DeltaGraph status.
- New top-level `docs/deltagraph/` with quickstart, supported features, perf notes.
- Mark in README that the library has two dialects, with binaries `clickgraph` and `deltagraph`.
- Decide whether DeltaGraph ships from this repo's releases or its own. Recommendation: same repo, separate release artifacts (`deltagraph-0.7.0-linux-x86_64.tar.gz`).

**Total: 5.5 weeks, padded to 6 for slack.**

## 5. Test strategy

- **Snapshot tests:** dual-baseline. ~31 `insta` snapshots × 2 dialects = 62 baselines, plus ~103 VLP/CTE tests duplicated. Use rstest-style parametrization so adding a third dialect later (Postgres? DuckDB?) is one line per test.
- **Integration tests:**
  - ClickGraph: existing 3,026 pytest suite hits ClickHouse — no change.
  - DeltaGraph: a smaller seed-and-run suite against a Databricks workspace, gated on `DATABRICKS_TOKEN` env. ~50–100 queries covering the LDBC SNB benchmark subset. Skip in OSS CI unless secret is present; run nightly with a paid workspace.
- **Function mapping unit tests:** pin every row in the §2 table with an assertion. These are cheap and catch the most common port mistakes.
- **VLP correctness:** for each VLP query in the existing LDBC suite, compare result *sets* (not row order) between ClickGraph and DeltaGraph against equivalent data. Differences indicate semantic bugs.

## 6. Optional: SQL AST layer (defer to Phase 7)

The current generator goes straight from `RenderPlan` to SQL text. An intermediate SQL AST (consider `sqlparser-rs`) would:

- Make dialect emission a `Display` impl per node, with the AST itself dialect-neutral.
- Make CTE flattening (currently in `to_sql_query.rs::flatten_all_ctes`) an AST pass.
- Enable downstream SQL optimization passes (predicate pushdown into CTE bodies, dead column elimination after WITH barriers, etc.) that currently can't run because the input is already a string.

This is **not** required for DeltaGraph v1 and would add 2–3 weeks. List it as a Phase 7 simplification project that the dialect work has *enabled* but doesn't depend on.

## 7. Risks & open questions

| Risk | Likelihood | Mitigation |
|---|---|---|
| VLP performance on Databricks (no Photon) makes it unusable for some shapes | Medium | Document up front. Offer fixed-length VLP path with chained JOINs (already exists in ClickGraph for `*N..N`). Measure on LDBC SNB. |
| Spark recursive CTE limitations vs ClickHouse — undocumented edge cases | Medium | Build the LDBC integration suite early in Phase 2 to surface these. |
| `arrayJoin` → `LATERAL VIEW explode` is a FROM-clause restructure, not a function swap | High | Treat as Phase 1 spike before committing to the function-mapper design. Validate on 2–3 representative queries first. |
| Databricks Statement Execution API rate limits / latency for low-throughput agent use | Low | Per-query overhead is ~300–800ms warm. Document. Offer connection-reuse if it materially helps. |
| Splitting `plan_builder_utils.rs` introduces regressions | Medium | Do it under a single PR with the full 1,600-test suite green at every commit. No behavior changes, only file moves. |
| Two binaries from one crate confuses users about which to install | Low | Clear README, separate release artifacts, separate landing pages if marketed as distinct products. |
| Dialect drift — features land in one emitter and not the other | Medium-High over time | CI must require both dialects green. Treat the parametrized snapshot tests as the contract. |

### Open questions for you

1. **Branding** — DeltaGraph as a sibling product (separate marketing, separate release notes) or as a build mode of ClickGraph ("ClickGraph for Databricks")? My weak preference is sibling — different audiences, different value props (zero-ops embedded vs Databricks-native graph).
2. **Schema YAML** — extend the existing format with optional `catalog:` and `engine: delta` fields, or define a sibling `*.deltagraph.yaml` that imports from the ClickGraph one? Recommendation: extend; one format, dialect-neutral by default.
3. **LDBC benchmark on Databricks** — do you have or want access to a Databricks workspace for the benchmark suite? The numbers will matter for positioning. Worth doing in Phase 2.
4. **Photon-compatible fast path** — for queries that *don't* use recursive CTEs (most non-VLP Cypher), DeltaGraph could be quite competitive. Worth measuring early to inform messaging.

## 8. Wave 3 additions (2026-12-28)

Programme: `docs/superpowers/specs/2026-12-24-clickgraph-open-issues-37-design.md`
(W3 row: Databricks/Spark parity + procedures, #1445 #1443 #1416 #1585).
This section is append-only; the plan above is unchanged history. Each issue
below is Problem / Resolution / Acceptance. Decisions are picked, per the
Wave 1 maintainer rulings: typed/proved where provable, today's behavior
elsewhere, loud only where specced; dialect spellings through
`FunctionMapper`/dialect helpers (canon homes: `sql_generator/` + `executor/`);
no handler or query-text special-casing. Implementation follows in per-slice
PRs; nothing here changes code yet.

Shared Spark fact (in-repo, `docs/design/EXPLICIT_SCOPE.md` S12e/S12f):
a recursive CTE that reads — directly or through a non-recursive CTE —
another recursive CTE whose steps anti-join itself (`NOT IN (SELECT …
FROM <self>)`) fails Spark analysis with `INVALID_RECURSIVE_REFERENCE`,
even in the anchor alone. A *non-recursive* CTE reading a recursive CTE is
fine. The mapper already encodes the Spark limits
(`src/sql_generator/function_mapper/databricks.rs:273`
`shortest_path_search`: one parenthesized recursive term at :286,
`stops_early: false` :287, `grouped_steps: false` :288,
`nested_recursion: false` :290; struct at
`src/sql_generator/function_mapper/mod.rs:587`, ClickHouse contrast at
`src/sql_generator/function_mapper/clickhouse.rs:475`).

### #1445 — shortestPath over several relationship types with a length condition fails on Spark

**Status: done** (#1661, merged 2026-12-29). Trails are listed in two levels: a
bounded one, then the unbounded one only for the pairs the first reached but
did not satisfy, so no pair is dropped. The text below is the plan as written
before it.

**Problem.** On Databricks/Spark this fails at runtime (Py4J
`collectToPython`); ClickHouse returns 28 (schema `standard`):

```cypher
MATCH p = shortestPath((a:User)-[:FOLLOWS|LIKED*]-(b))
WHERE a.user_id = 4 AND length(p) > 2
RETURN count(*) AS c
```

Also fails with `allShortestPaths` after #1442. Wave 0 verdict: NEEDS-LIVE.

Seams (verified at `1d1c4557`):

- `src/bound_plan/lower/mod.rs:5892` `shortest_relation` composes
  search → near → trails → pick; the Spark trails-seeding gate is at
  `mod.rs:6081` (`nested_recursion`).
- `src/bound_plan/lower/path.rs:1507` `union_path_ctes` (the union-walk
  trails, recursive `vlp_{var}_trails` + non-recursive `vlp_{var}_path`);
  anchor filters at `path.rs:1591`.
- `src/bound_plan/lower/path.rs:635` `search_cte`, anti-join step at
  `path.rs:689`; `src/bound_plan/lower/path.rs:1285` `pick_cte`.
- `src/bound_plan/lower/mod.rs:5128` `build_union_path` start restriction
  (pattern-own conjuncts only — WHERE conjuncts over the first node, such
  as `a.user_id = 4`, do not seed the trails anchor today).
- Step 0 landed (PR #1644): `scripts/oracle/spark/worker.py` now captures
  the full Java cause chain (16,000-char cap, cycle-safe). Captured cause
  for the repro (local Spark 4.1), verbatim head:
  `[RECURSION_ROW_LIMIT_EXCEEDED] … limit 1000000 … SQLSTATE 42836` —
  no `INVALID_RECURSIVE_REFERENCE`, no `cteRecursion*` tokens, no
  `vlp_*_trails` naming in the capture.

**Resolution.** Step 0 landed (PR #1644, capture seams above).
Gate (picked, binding): a reshaping slice applies **iff** the captured
cause text contains either exact signature:
(a) `INVALID_RECURSIVE_REFERENCE` (the Spark analysis error class, e.g.
`[INVALID_RECURSIVE_REFERENCE.PLACE]`), unchanged; or
(b) the recursion-limit class in any Spark-lineage wording —
`RECURSION_ROW_LIMIT_EXCEEDED`, `cteRecursionRowLimit`, or
`cteRecursionLevelLimit` (row/level limit exceeded on recursive CTE
execution) — with or without trails-CTE naming in the fragment.
Basis: the PR #1644 capture above fires (b) in substance (unseeded trails
enumeration past the recursion row limit; limit 1000000, SQLSTATE 42836).
If neither signature is present, the slice stops: no lowering change
lands, and this spec is amended first with the captured cause recorded.
Rejected bound (recorded, do not reintroduce): bounding trails at a
static multiple of the least satisfying length (first attempt: twice) —
it silently drops pairs whose only satisfying trail is a longer detour,
a wrong-answer class, violating never-silent-wrong. Net lowering diff
from that slice is empty; Spark still fails loudly (below).
Correct follow-up direction: BFS-level termination per pair — stop
expanding a pair's trails once a satisfying length is reached, via the
search/BFS machinery, so enumeration is bounded by need, not by a guessed
cap. Seam candidates (grep-verified): `search_cte`
(`src/bound_plan/lower/path.rs:635`; its early-stop step at `path.rs:691`
is gated on `stops_early`, `false` on Spark at
`src/sql_generator/function_mapper/databricks.rs:287` because a recursive
reference in an aggregate is refused there), `pick_cte`
(`path.rs:1285`), and their composition with `union_path_ctes`
(`path.rs:1507`) inside `shortest_relation`
(`src/bound_plan/lower/mod.rs:5892`). Start-node-only seeding of the
trails anchor (pattern-own and WHERE conjuncts over the first node,
reading the node table, never the BFS CTE) remains part of the direction;
no recursive CTE reads the BFS or the trails.

Rejected alternative: seeding trails from the BFS failing pairs — that is
the recursive-reads-recursive edge Spark refuses.

**Acceptance.**

- Unit (new, `src/bound_plan/lower/tests.rs`, beside
  `databricks_shortest_path_search` at :6228):
  `databricks_union_shortest_path_length_condition_terminates_per_pair`
  pins the follow-up composition: trails seeded by start-node-only
  conjuncts (`start_node.user_id = 4`), per-pair termination at the first
  satisfying length via the search/pick composition, **no static hop
  bound** anywhere in the SQL (a bound pin is a review failure per the
  rejected-bound record above), no `GROUP BY` step, no `HAVING`; the same
  pin for `allShortestPaths`.
- Mapper pin (existing `databricks_spellings`,
  `src/sql_generator/function_mapper/databricks.rs:632`): Spark
  `ShortestPathSearch` flags unchanged (`nested_recursion: false`,
  `grouped_steps: false`).
- Corpus: row `wave3_1445_union_shortest_length` in
  `tests/corpus/queries.jsonl` (schema `standard`); both-dialect goldens
  via `corpus_sweep`, Databricks golden asserting native Spark spellings
  (`INT` depth, parenthesized recursive term); LOWERED census does not drop.
- Live (status honesty, 2026-12-28): step 0 landed (PR #1644) and gate (b)
  fired on its capture; the Spark repro **still loud-fails**
  `RECURSION_ROW_LIMIT_EXCEEDED` — no lowering fix has landed (net diff
  empty after the rejected bound was withdrawn), and #1445 remains open.
  ClickHouse `c = 28` is an owner/CI-run row (ClickHouse 25.8 and 26.7;
  local execution OOM disposition recorded in the slice report). Future
  acceptance, unchanged in substance: Spark oracle row via
  `scripts/oracle/spark/` (post-#1644 capture) and
  `CLICKGRAPH_SPARK_TESTS=1 pytest tests/spark_smoke/` asserting `c = 28`
  once the BFS-termination follow-up lands; live Databricks warehouse
  confirmation is owner-credentialed
  (`src/executor/databricks_sql.rs:604`).

### #1443 — a shortest path together with another recursive relation fails on Spark

**Status: done** (#1642, merged 2026-12-29).

**Problem.** A shortest-path search plus a second recursive relation
fails Spark analysis with `INVALID_RECURSIVE_REFERENCE.PLACE`;
ClickHouse returns 49 (schema `standard`):

```cypher
MATCH p = shortestPath((a:User)-[:FOLLOWS*]-(b:User)) WHERE a.user_id = 4
MATCH (b)-[:FOLLOWS*1..2]->(c:User) RETURN count(*) AS c
```

The second relation can be a variable-length hop or a second shortest
path; `allShortestPaths` fails the same way after #1442. Wave 0 verdict:
NEEDS-LIVE. Cause (in-repo rule above): the second walk's anchor is
seeded from the first shortest path's result, which reads the BFS whose
steps anti-join itself (`path.rs:689`, grouped form at `path.rs:635`).

**Resolution.** Picked reshaping: de-seed the later recursive relation on
Spark, generalizing the existing `nested_recursion: false` precedent
(`mod.rs:6081`, where trails already start at every first node and the
pick keeps the pairs). When the mapper reports `nested_recursion: false`,
anchor seed conjuncts that read a predecessor shortest-path search are
deferred: the walk enumerates from all start-label nodes (start-node-only
conjuncts stay in the anchor), and the seed identity tie is applied as a
post-recursion join in the consuming segment. This applies to a later
variable-length hop and to a second `shortestPath` search alike. A walk
after a plain walk keeps its seed: Spark accepts a recursion reading one
(it refuses only the search, whose steps anti-join it), and started from
every node such a walk passes Spark's recursion row limit on graphs the
seeded one answers (20K users, 60K edges: 1.8 s seeded, an error without).
ClickHouse keeps its seeded shape (`nested_recursion: true`,
`clickhouse.rs:485`); the gate is the mapper flag, never a dialect `if`
in lowering. Cost is stated honestly: de-seeded enumeration is wider and
may hit Spark recursion limits loudly on large graphs where seeded
ClickHouse answers (today it fails analysis outright, so this is strictly
better, never a silent wrong answer).

Rejected alternative: rewriting the BFS anti-join-free (carried visited
array) — it changes termination for every shortest-path search to fix a
composition edge that de-seeding already removes.

**Acceptance.**

- Unit (new, `src/bound_plan/lower/tests.rs`):
  `databricks_shortest_path_then_vlp_deseeds_second_walk` pins the second
  walk's anchor reading only the node table, with the identity tie as a
  post-recursion join; `databricks_two_shortest_paths_deseed_second_search`
  pins the second-search variant; `allShortestPaths` first-position variant
  pinned the same way. ClickHouse pins assert the seeded shape is unchanged.
- Corpus: rows `wave3_1443_shortest_then_vlp` and
  `wave3_1443_two_shortest_paths` (`standard`); both-dialect goldens,
  Databricks golden native spellings; census holds.
- Live: ClickHouse 25.8 and 26.7 return `c = 49` for the repro; Spark
  oracle (`scripts/oracle/spark/`, `tests/spark_smoke/` under
  `CLICKGRAPH_SPARK_TESTS=1`) returns 49, and the two-shortest-paths
  variant returns the ClickHouse count recorded in its golden. Live
  Databricks warehouse row is owner-credentialed as in #1445.

### #1416 — ORDER BY an aggregate of an impossible pattern fails on Spark

**Status: done** (#1643, merged 2026-12-29).

**Problem.** A pattern that can match nothing lowers FROM-less with
`WHERE false … ORDER BY CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END DESC`;
Spark refuses ordering by that aggregate expression
(`UNSUPPORTED_EXPR_FOR_OPERATOR`), while ClickHouse returns no rows.
Repro (corpus row `test_vlp_aggregation__TestVLPAggregation_test_vlp_with_multiple_additional_relationships`):

```cypher
MATCH (u1:User {user_id: 1})-[:FOLLOWS*1..2]-(u2:User),
      (u2)-[:AUTHORED]->(p:Post),
      (u2)<-[:LIKED]-(like:Post)
RETURN u2.user_id AS userId,
       COUNT(DISTINCT p) AS postCount,
       COUNT(DISTINCT like) AS likeCount
ORDER BY postCount DESC
LIMIT 5
```

(`LIKED` runs User → Post, so `(u2)<-[:LIKED]-(like:Post)` is impossible.)
Wave 0 verdict: FIXED-STALE, sql-only — a Databricks drop of the
aggregate-constant ORDER BY term landed at
`src/sql_generator/emitters/clickhouse/to_sql_query.rs:1821`, but the
ordering semantics are live-unproven and the drop today is shape-based
(single-when `CASE` with equal branches), not proof-based.

Seams (verified at `1d1c4557`):

- Impossibility proof chain: `decide_rel` empty arms →
  `Scan::Impossible` (`src/bound_plan/lower/mod.rs:3647`) → `self.empty`
  (`mod.rs:7180`) → FROM-less `WHERE false` in `render`
  (`mod.rs:9319`).
- `aggregate_constant` (`src/bound_plan/lower/expr.rs:3073`) spells the
  constant as `CASE WHEN count(*) >= 0 THEN c ELSE c END`.
- Current drop: `to_sql_query.rs:1821` (`OrderByItems::to_sql`), gated on
  `get_current_dialect()` at :1829 — guide the slice to the mapper hook
  instead (ratchet canon: `sql_generator/`).

**Resolution.** Picked: a dropped ORDER BY is acceptable iff the pattern
is provably impossible (the seam chain above). The implementation slice
carries the proven-impossible flag from lowering to the render plan and
drops the aggregate-constant order term on Databricks only under that
flag; otherwise it restores typed order by rendering the term as its
projection alias. Alias coverage, stated exactly: the existing alias
rendering (`render_order_by_with_select_aliases`, `to_sql_query.rs:1794`)
is gated to Databricks DISTINCT at the caller (`to_sql_query.rs:1542`),
but its mechanism — expression-equality find over the SELECT items,
rendering the matched projection's quoted alias (:1801) — is
dialect-shape-independent and covers non-DISTINCT aggregate terms
mechanically once the gate is generalized to aggregate-constant terms on
Databricks (mapper hook, ratchet canon `sql_generator/`); the DISTINCT
path keeps today's behavior. No-alias-match fallback (picked): a
non-impossible aggregate-constant order term `CASE WHEN count(*) >= 0
THEN x ELSE x END` that matches no projection expression/alias is ordered
by as `x`, which it equals in every group (`sort_keys`); a constant `x`
orders nothing and is dropped as any constant key is. Never emitted as a
raw `CASE` to Spark, and never refused: `main` answers these. ClickHouse SQL for the repro is unchanged (it
accepts the expression). Under proven impossibility the result has at
most one group, so dropping the order term cannot change rows.

Rejected alternative: keep the shape-only drop — it silently drops
ordering for non-impossible aggregate-constant terms and any user
`CASE` of the same shape, with no proof in hand.

**Acceptance.**

- Unit (new, `src/bound_plan/lower/tests.rs`):
  `databricks_impossible_pattern_drops_aggregate_order_by` pins the repro
  lowering: `WHERE false`, no `ORDER BY CASE`.
  `databricks_nonimpossible_aggregate_constant_order_renders_alias` pins
  the discriminating query
  `MATCH (a:User) OPTIONAL MATCH (a)-[:LIKED]->(b:User) RETURN a.name AS name, count(b) AS c ORDER BY c DESC`:
  the pattern is non-impossible and `count(b)` is an aggregate-constant
  `CASE` term (the shape already pinned at `tests.rs:2062`), so under the
  rejected shape-only drop Databricks would emit no `ORDER BY` at all,
  while the picked decision renders ``ORDER BY `c` DESC`` via the
  projection alias; ClickHouse spelling unchanged. Companion pin: the
  same term ordered without being returned is ordered by as its value on
  Databricks (no-alias fallback above).
- Corpus: the existing corpus row's ClickHouse golden is byte-identical;
  its `.databricks.sql` golden regenerates with the drop and the diff is
  ORDER-BY-only, reviewed line-by-line.
- Live (owner-run, Spark oracle — live Databricks needs owner
  credentials; local bar is the pins above plus these named oracle rows
  via `scripts/oracle/spark/worker.py` jobs and `tests/spark_smoke/`):
  (1) minimal probe `SELECT 0 AS c WHERE false HAVING count(*) > 0
  ORDER BY CASE WHEN count(*) >= 0 THEN 0 ELSE 0 END DESC` →
  `UNSUPPORTED_EXPR_FOR_OPERATOR` (proves the drop is necessary);
  (2) the fixed emitted Databricks SQL for the repro → rows `[]`.
  ClickHouse 25.8 and 26.7 both return no rows for the repro.

### #1585 — in-query procedure CALL, GDS/APOC procedures (remainder)

**Status:** merged 2026-12-31 (#1645 `subgraphNodes`, #1646 project / drop /
Dijkstra). Left: fewer rounds with fractional weights, and reading a node's
properties after the search.

**Problem.** From the #1576 reproducible runner: `bi-10`, `bi-15`,
`bi-19`, `bi-20`, `complex-14` fail on in-query procedure `CALL`
(`benchmarks/ldbc_snb/queries/official/bi/bi-{10,15,19,20}.cypher`,
`benchmarks/ldbc_snb/queries/official/interactive/complex-14.cypher`;
params in each file header). Wave 0 verdict: PARTLY-FIXED. Verified
landed: `CALL { }` subqueries (#1594/#1595 — parser
`src/open_cypher_parser/clause_list.rs:252`, binder
`src/bound_plan/binder.rs:523`) and typed map keys through
`collect`→`UNWIND` (below). Still refused/absent: in-query procedure
`CALL` (binder `Clause::Call` → `NotARead` at `binder.rs:522`; the
handler pre-route catches only procedure-only statements —
`src/server/handlers.rs:718`, `src/server/bolt_protocol/handler.rs:2521`,
`src/procedures/executor.rs:621`), and every GDS/APOC procedure named
below. The registry cannot take row arguments today:
`ProcedureFn = Fn(&GraphSchema)` (`src/procedures/mod.rs:74`), registry
at `mod.rs:89`; standalone dispatch at
`src/procedures/executor.rs:70`.

**Resolution — execution model (picked).** In-query `CALL` becomes a
bound-plan segment (bound from `Clause::Call`, `binder.rs:522`), never
handler text routing. Two kinds:

- *SQL-native subset* — procedures that are exactly a walk the lowering
  already emits. `apoc.path.subgraphNodes(start, {relationshipFilter,
  minLevel, maxLevel}) YIELD node` lowers to the bounded variable-length
  walk (`src/bound_plan/lower/path.rs:1507` union form / one-definition
  form, undirected when the filter carries no direction arrow), DISTINCT
  `node` rows, range `[minLevel, maxLevel]`; the per-row start node is
  the bound start scan's seed, as walks already seed. Both bi-10 calls
  compose with the existing `collect(DISTINCT node)` and list-difference
  lowering unchanged.
- *Host-evaluated segment* — procedures whose result is not a SQL
  rewrite. `gds.graph.project.cypher(name, nodeQuery, relQuery)` parses
  its two Cypher string arguments through the clause-list parser and
  binds them against the same schema; the projection's node ids are
  fetched once per statement through the active `QueryExecutor`
  (`src/executor/databricks_sql.rs:604` on Databricks) and registered
  query-scoped (a statement-scoped projection, not catalog state —
  cross-statement named graphs are out of scope and loud if referenced),
  bounded at 1,000,000 held nodes. Its edges load once as CSR only when
  the graph is small (at most 4096 nodes) or its relationship query
  cannot be frontier-filtered cheaply — an aggregation over the whole
  graph (`WITH … count(r) …`, complex-14/bi-15), say — and are then
  bounded at 2,000,000 held edges; exceeding either limit is a loud
  error naming the limit and the count, never a truncation. A large
  filterable projection keeps its edges behind the relationship query
  for the rounds search below.
  `YIELD graphName` emits one row. `gds.graph.drop(name, false)` removes
  the registration and echoes `graphName`; `false` + missing name is a
  no-op row, `true` + missing is a loud error.
  `gds.shortestPath.dijkstra.stream(graph, {sourceNode, targetNode,
  relationshipWeightProperty})` is a per-row host segment: the segment
  executor reads source/target ids from the prior segment's exported
  columns and runs bidirectional Dijkstra in rounds (the #1585 review
  decision: SQL and local work combined, distances local). Each round
  settles the cheapest frontier batch on one side and fetches only that
  batch's edges — the frontier ids are pushed into the relationship
  query as an `IN` predicate on its source (forward) or target
  (backward) expression, spliced into its outermost `MATCH` — and the
  search stops when the cheapest open node on each side sums to at
  least the best complete path found. Local state is integer node
  indexes (ids interned in id order) with previous-node pointers and
  per-node edge weights: no string-keyed map per node, no path copy in
  a queue entry; CSR building and expansion run under `spawn_blocking`.
  The statement's query timeout (the server config on HTTP,
  `CLICKGRAPH_QUERY_TIMEOUT_SECS` elsewhere) is checked between
  rounds, so the search itself stops near on time. It emits typed
  rows — `index` BIGINT,
  `sourceNode`/`targetNode` node ids, `totalCost` DOUBLE, `nodeIds`
  `ARRAY<BIGINT>`, `costs` `ARRAY<DOUBLE>`, `path` re-exported as the
  node-id list so `nodes(path)` reads downstream. The segment composes
  inside `CALL { }` bodies (bi-15's `CALL { … UNION ALL … }` arm) because
  both go through the same binder.
  `apoc.create.uuidBase64()` is a host scalar evaluated once when the
  project name argument is bound (complex-14), never per row.
  Any other in-query procedure stays a loud `BindError::Unsupported`
  naming the procedure — today's refusal class, narrowed to unnamed
  procedures only. Standalone procedure-only queries keep today's
  handler path (`handlers.rs:718`, `executor.rs:621`) untouched.
- *Whole-graph streams* — `gds.wcc.stream(graph)` and
  `gds.labelPropagation.stream(graph, {maxIterations, tolerance})`
  run over a projection this statement registered, like dijkstra's,
  reusing its loaded CSR, its node-index interning, its held-state
  caps (`MAX_NODES_HELD` / `MAX_EDGES_HELD`, loud over the limit) and
  its statement-scoped registry (an unprojected name refuses with
  `unknown graph … (projections are statement-scoped)`). A lazy
  projection loads its edges once for them and is cached loaded.
  Both emit one row per projected node per input row in node-id
  order: WCC yields `nodeId, componentId` — weakly connected
  components by union-find over integer indexes, `componentId` the
  component's minimum node id, an isolated node its own component.
  Label propagation yields `nodeId, communityId, communitySize`:
  *synchronous* updates from each node's own index (each iteration
  adopts the majority neighbour label of the previous iteration,
  ties to the lowest label, isolated nodes keep their own, all
  adoptions applied at once — deterministic regardless of visit
  order), stopping when no label moved, when the moved fraction
  falls below `tolerance` (default 0.0001), or at `maxIterations`
  (default 10, Neo4j-GDS-like; hard cap 100 refused loudly at bind;
  both config values must fold to constants, the `subgraphNodes`
  precedent). `communityId` is the community's minimum node id at
  convergence. The query timeout is checked between iterations.
  Stream only — no mutate/write variants.
- *Map keys*: no new mechanism. `collect({...})` → `UNWIND` keys are
  already typed where proved (`typed_map_keys`,
  `src/bound_plan/lower/unwind.rs:1031`; type proof in `key_value_at`,
  `unwind.rs:1063`; collected-map carry at
  `src/bound_plan/lower/mod.rs:8581`). Acceptance live-proves the bi-19 /
  bi-20 shapes (`WITH collect({person1Id, person2Id, totalWeight}) …
  UNWIND … result.person1Id … results[0].totalWeight`): person ids prove
  via the id column's plain type, `totalWeight` via the dijkstra
  segment's declared DOUBLE output — if a key proof fails, the fix is at
  the segment's output typing, not in the map mechanism.

Rejected alternative: pure-SQL Dijkstra as recursive-CTE trail
enumeration plus a `min` pick — exponential trails, and Spark forbids
aggregation in a recursive term (`grouped_steps: false`,
`databricks.rs:288`), so it fails exactly where it is needed.

**Acceptance.** (Per-procedure: the SQL-native subset has SQL to golden
and to run on Spark; the host-evaluated segment executes in Rust over the
`QueryExecutor` trait (`src/executor/mod.rs:35`) and generates no SQL, so
it has no corpus golden and no Spark-oracle row — `worker.py` runs `.sql`
jobs and `tests/spark_smoke/` translates Cypher→Spark SQL via `cg sql`
(`tests/spark_smoke/test_smoke.py:66`); neither can execute a host segment.)

- Unit: binder tests (`src/bound_plan/tests.rs`) pin in-query
  `CALL … YIELD` binding for the five named procedures and loud refusal
  for an unnamed one. Lower tests (`src/bound_plan/lower/tests.rs`) pin,
  for the SQL-native subset only, the subgraphNodes walk lowering on both
  dialects (native Spark spellings via `databricks_sql`, :5938; mapper pin
  in `databricks_spellings`, `databricks.rs:632`). For the host segment
  (`project.cypher`/`drop`/`dijkstra.stream`/`uuidBase64`) the unit pins
  are binding, segment shape, declared typed outputs, and loud refusals —
  explicitly no SQL-text golden, because no SQL is generated for them.
- Corpus: bi-10 only (SQL-native `subgraphNodes`) gets a
  `tests/corpus/queries.jsonl` row (official file above, header params)
  with both-dialect goldens and census recorded. bi-15/bi-19/bi-20 and
  complex-14 host-procedure shapes are **not** corpus LOWERED rows and
  carry no `.databricks.sql`/`.clickhouse.sql` golden; the census records
  them as procedure-segment shapes, never silently as SQL. The bi-4/bi-16
  `CALL { }` rows stay green as the regression pin for the landed slices.
- Live (named per procedure): bi-10 — ClickHouse 25.8 and 26.7 plus Spark
  oracle (`scripts/oracle/spark/`, `tests/spark_smoke/`) against Neo4j
  oracle rows. Host segment (bi-15/19/20, complex-14) — new Rust
  integration live tests `tests/rust/integration/procedure_call_live_tests.rs`
  (house pattern of `*_live_tests.rs` there, gated on `CLICKHOUSE_URL`)
  driving the executor path end-to-end (projection fetch via
  `QueryExecutor`, `src/executor/mod.rs:35`) on ClickHouse 25.8 and 26.7,
  asserting Neo4j oracle rows (`scripts/oracle/run_corpus.py` goldens;
  `totalCost` exact, path ids exact where the shortest path is unique);
  plus one owner-run live Databricks row through `DatabricksSqlExecutor`
  (`src/executor/databricks_sql.rs:604`, credentials owner-held, named in
  the slice PR). No Spark-oracle row is claimed for the host segment.

