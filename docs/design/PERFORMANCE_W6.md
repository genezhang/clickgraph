# Performance/memory #1397 #1335 #1099 (Wave 6)

Status: implemented (#1397 in #1652, #1335 in #1653, #1099 up to two hops in
#1658; #1099 stays open for longer ranges). Programme:
`docs/superpowers/specs/2026-12-24-clickgraph-open-issues-37-design.md`
(W6 row, after correctness). Base: upstream/main `1d1c4557`, branch
`docs/wave6-performance-spec`. One implementation PR per issue, each
ref-ing its section here. All three issues were re-verified BROKEN on
the bound plan in Wave 0 (SQL proof); the seams below are grep-verified
at `1d1c4557`.

## 0. Measurement discipline (binding on every implementation PR)

1. **Baseline before changes.** Each PR records, on the record host and
   ClickHouse version, the pre-change time and peak memory of every live
   row in its section (median of 5; measurement convention of
   `EXPLICIT_SCOPE.md` §4.11: `collect_hash_table_stats_during_joins = 0`).
   Peak memory is read from `system.query_log` by `query_id`
   (`SELECT query_duration_ms, memory_usage FROM system.query_log
   WHERE query_id = '<id>' ORDER BY event_time DESC LIMIT 1`), the
   query run under an explicit `--query_id` (e.g. `w6-1397-base-1` …).
   The issue-body numbers quoted per section are the targets; a PR that
   cannot reproduce its baseline says so with its own numbers, never
   silently.
2. **Live rows run on ClickHouse 25.8 and 26.7** (binary/URL per the
   tree's live tier, `CLICKHOUSE_URL`-gated tests in
   `tests/rust/integration/*_live_tests.rs`). Databricks/Spark rows are
   named per section where the dialect is affected.
3. **Row identity.** Pre/post results are identical row-for-row (as a
   multiset, plus order where the query orders), proven against Neo4j
   goldens on a small graph and against the pre-change output on the
   benchmark graph. Corpus goldens (`tests/corpus/queries.jsonl`,
   `tests/rust/integration/golden/corpus/`) change only in plan text,
   and every changed golden is listed line-by-line in the PR
   (the #1515/#1541 precedent). A golden whose results change is a
   failed PR, not a regenerated golden.
4. **Gates, always:** `cargo fmt --all -- --check`,
   `cargo clippy --all-targets -- -D warnings`, `cargo test`,
   `corpus_sweep` green, ratchet green (route through dispatch APIs;
   no baseline bump).
5. **Coverage invariant.** A new fast shape that fails its gate falls
   back to today's spelling/shape; it never turns a lowered query into
   `Unsupported` (which would silently reroute it to the legacy
   planner — a coverage regression).

## 1. #1397 — `collect()` after an UNWIND carries per-element sort keys

### Problem

Since #1394, `collect(x)` over the elements of an UNWIND of rows in no
order must list each source row's elements together, in list order.
The lowering makes that order explicit per element, and the key tuples
are what costs memory (measured in the issue: 3M rows × `range(1,20)`
= 60M elements in 1000 groups — 0.4–0.5 s and 4.5 GB, failing with
Code 241 under `max_memory_usage = 4 GB`; the invalid-order legacy
answer took 0.17 s / 0.35 GB; one ungrouped 60M-element list ≈ 8 s).

The chain at `1d1c4557`:

- `order_demands` (`src/bound_plan/lower/mod.rs:10402`, Project arm
  `:10417-10422`): **any** `collect()` in a projection sets `relied`,
  which marks every UNWIND below it (`:10406-10410`) into
  `Lowerer::ordered_unwinds` (`mod.rs:1645`, set at `:476`).
- `Lowerer::unwind` (`src/bound_plan/lower/unwind.rs:1215-1222`):
  an ordered UNWIND over unordered rows first calls `number_rows()`
  (`unwind.rs:1360`); the ARRAY JOIN then carries the row number plus
  `__cg_position` (`unwind.rs:1276-1297`).
- `Lowerer::order_collect` (`mod.rs:8801-8834`): over rows in an order
  whose keys are all lowering numbers, `collect_order` becomes the
  tuple `(row_number, position)` (`:8814-8824`).
- Every ordered-collect site spells that tuple per element through
  `Lists::ordered_collect` (`src/sql_generator/function_mapper/mod.rs:510`;
  ClickHouse spelling `groupArrayIf(({k}, {v}), {present})` +
  `arraySort(t -> t.1, …)`, `clickhouse.rs:581-585`):
  `aggregate_value` (`src/bound_plan/lower/expr.rs:2813-2836`),
  `element_aggregate` (`expr.rs:3010-3020`),
  `collect_list_case` (`expr.rs:2950-2955`),
  `aggregate_present_list` (`src/bound_plan/lower/null_list.rs:647-648`),
  `collected_map_keys` (`mod.rs:8632-8637`).

So on 60M elements the aggregation state holds 60M `(row, position)`
key tuples that exist only to be sorted away again.

### Resolution

**Picked (primary): per-row collect-then-flatten** — one sort key per
source row, not per element. **Named fallback: skip the order where
nothing reads it** (issue option 2), implemented in `order_demands`
regardless (precedence below). **Rejected:** keeping the per-element
spelling as the only ordered shape (the Code 241 failure is the
measured cost), and skip-order as the *sole* fix (the returning case
`RETURN collect(x)` itself reads the order).

Precedence, decided: (1) skip-order where the collect's order is
provably unread; (2) per-row flatten for eligible order-read collects;
(3) today's per-element spelling for everything else (carve-outs).
Result-identical at every step.

#### 1a. Fallback first: `order_demands` stops marking unread collects

In the Project arm (`mod.rs:10417-10422`), `collects` is refined:
a `collect()` does **not** set `relied` for the UNWINDs below its
projection when every `collect()` in that projection is either

- inside a `size(…)` call in the same item (`size(collect(x))`), or
- an item whose variable's uses in later ops (walked with the same
  shape as the demand pass, cf. `graph_demand`, `mod.rs:10458`) are
  only inside `size(…)` / `count(…)` aggregate arguments.

Effect: `unwind.rs:1217` sees `ordered = false`, no `number_rows()`,
no position column; `order_collect` (`mod.rs:8811`,
`RowOrder::Unordered`) leaves `collect_order = None`, i.e. plain
`groupArrayIf` (the `aggregate_value` fall-through, `expr.rs:2838-2856`;
`collect_if` spelling, `clickhouse.rs:586`). SKIP/LIMIT reliance and first-seen reliance are
untouched.

#### 1b. Primary: per-row collect-then-flatten (ClickHouse)

Eligibility is decided in `order_collect` (`mod.rs:8801`, called from
`with()` `:8896` and `project()` `:9194`) and recorded in a new
`Lowerer` field next to `collect_order` (`mod.rs:1619`), e.g.
`collect_per_row: Option<PerRowCollect>`, consumed by the two
plain-collect sites (`expr.rs:2813`, `expr.rs:3010`). A projection is
eligible only when **all** hold:

1. Dialect is ClickHouse (`options.dialect.is_clickhouse()`, the
   precedent at `mod.rs:7886`). Databricks keeps the per-element
   `collect_list` of structs (`databricks.rs:344-352`) this wave.
2. `collect_order` keys are exactly `[row_number]` or
   `[row_number, position]` where the last key is an UNWIND position
   and the row number came from numbering for that UNWIND (the
   `unwind.rs:1215-1222` path) — not from an `ORDER BY`
   (`order_collect` `:8826-8832` numbering keeps today's spelling;
   its source rows are not UNWIND lists).
3. Not `one_row` (no row number exists; one source row — already
   cheap, unchanged).
4. Every aggregate item is a direct `collect(x)` /
   collect-of-element over that one UNWIND variable (the
   `expr.rs:2813` generic site or the `expr.rs:3010` element site,
   including `collect(DISTINCT x)`), and no other aggregates
   (`count(*)`, `sum(…)` over elements would count expanded rows,
   not source rows — ineligible). Subquery collects
   (`SubqueryKind::Collect`, `lower/subquery.rs:147`) are not direct
   items — ineligible.
5. Exactly one UNWIND between the numbered source rows and this
   projection (two UNWINDs: today's spelling, unchanged).
6. No filter reading the UNWIND variable was applied between the
   UNWIND and this projection (a filtered element is not in its
   source row's list). Non-aggregate items are group keys that do not
   read the UNWIND variable.

Shape: two segments, the inner closed exactly like `number_rows()`
does (`unwind.rs:1360-1402`, `close_segment`):

- *Inner CTE* — `GROUP BY <group keys…>, __cg_row`, selecting
  `arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((__cg_position, x), <present>))) AS __cg_list`
  where `<present>` is the site's existing present expression
  (`NOT isNull(x)`, `expr.rs:2830`; element presence, `expr.rs:3003-3006`).
  Position keys sort only within one source row's list.
- *Outer segment* (the projection itself) — the collect becomes
  `arrayFlatten(arrayMap(t -> t.2, arraySort(t -> t.1, groupArrayIf((__cg_row, __cg_list), true))))`,
  one `(row, list)` key per source row; `collect(DISTINCT x)` keeps
  the existing post-`arrayDistinct` (`expr.rs:2832-2836`), now applied
  to the flattened list. Group keys are the inner CTE's exported
  columns, grouped as today.

Semantics preserved by construction: elements of a source row stay
together in list order (inner position sort); rows in row-number
order (outer sort) — for unordered source rows the number is the
fixed arbitrary one `number_rows()` already assigns, so the result is
the same valid Neo4j order #1394 promises. A source row whose list
is empty or all-NULL contributes no inner row / an empty list —
flattening is a no-op, as today. `reject_rereads_of_numbered_rows`
(`unwind.rs:1408-1419`) still applies upstream of this shape.

Carve-outs that keep today's per-element spelling, goldens unchanged:
`collect_list_case` (`expr.rs:2889`), `aggregate_present_list`
(`null_list.rs:647`), `collected_map_keys` (`mod.rs:8632`), `ORDER BY`
numbering, `one_row`, two UNWINDs, element filters, mixed aggregates,
group keys reading the UNWIND variable, Databricks.

### Acceptance — #1397

Unit tests (in `src/bound_plan/lower/tests.rs`; `has`/`sql` helpers,
`social()` schema):

- `collect_after_unwind_flattens_per_row_lists`
  (`MATCH (a:User) UNWIND [1,2] AS x RETURN collect(x) AS l`, the
  shape asserted today at `tests.rs:5849-5853`): inner segment groups
  by `__cg_row` with a position-keyed `groupArrayIf`; outer segment
  holds `groupArrayIf((…, __cg_list)…)` + `arrayFlatten`; no
  `(row, position)` tuple in the outer collect.
- `collect_after_unwind_flattens_per_row_lists_grouped`
  (`MATCH (a:User) UNWIND [1,2] AS x WITH a.country AS g, collect(x) AS l RETURN g, l`):
  inner `GROUP BY` carries the group key and `__cg_row`.
- `size_of_collect_after_unwind_reads_no_order`
  (`MATCH (a:User) UNWIND [1,2] AS x RETURN size(collect(x)) AS s`):
  no `__cg_row`, no position, plain `groupArrayIf(x, …)`.
- Carve-outs unchanged, asserted:
  `a_collect_read_in_first_seen_order_over_renumbered_rows`
  (`tests.rs:1347`, two UNWINDs + `LIMIT`) keeps per-element spelling;
  `rows_keep_their_order_until_a_match_or_an_aggregation`
  (`tests.rs:1173`, `ORDER BY` collect) unchanged;
  `an_ordered_collect_distinct_keeps_the_first_of_each`
  (`tests.rs:6606`) — `DISTINCT` case moves to the flattened spelling
  only if it is over one UNWIND, else unchanged (assert whichever
  shape its query takes, recorded in the PR);
  `a_collect_of_lists_or_null_and_a_list_grouping_key`
  (`tests.rs:9030`) unchanged. The `has()` assert at `tests.rs:5846`
  (`an_unwind_keeps_the_order_of_ordered_rows`, second query) is the
  one existing assert this section rewrites — line-by-line in the PR.
- Databricks: `databricks_unwind_is_a_lateral_view` pattern
  (`tests.rs:5954`) plus a collect-after-UNWIND Databricks assert —
  per-element `collect_list` spelling unchanged.

Corpus rows (new in `tests/corpus/queries.jsonl`, schema
`social_integration`): `w6_collect_after_unwind`,
`w6_collect_after_unwind_grouped`, `w6_size_collect_after_unwind`.
Existing `test_collect_unwind__*` rows collect *before* their UNWIND
and are byte-identical; any other changed golden is listed in the PR.

Live benchmark rows (the harness gap is named as a deliverable: the
tree has no 3M-row `grp` fixture, so the PR adds
`benchmarks/social_network/schemas/w6_collect.yaml` — `User` on
`w6bench.users(user_id, grp)` — and runs):

```bash
clickhouse-client --multiquery -q "CREATE DATABASE IF NOT EXISTS w6bench;
  DROP TABLE IF EXISTS w6bench.users;
  CREATE TABLE w6bench.users (user_id UInt32, grp UInt32) ENGINE = Memory;
  INSERT INTO w6bench.users SELECT number, intDiv(number, 3000) FROM numbers(3000000);"
# Baseline (pre-change lowering) and post-change lowering, median of 5 each,
# on CH 25.8 and 26.7; <SQL> is the lowered form of the Cypher, FORMAT Null
# discards the 60M-element lists after computing them:
for i in 1 2 3 4 5; do clickhouse-client --database w6bench \
  --query_id=w6-1397-$i --max_memory_usage=4000000000 --time \
  --query "<SQL> FORMAT Null"; done
```

- Grouped: `MATCH (n:User) UNWIND range(1, 20) AS x WITH n.grp AS g, collect(x) AS c RETURN g, c`
  (3M rows × 20 elements = 60M elements in 1000 groups, the issue's
  scale exactly — `range(1, 20)` is inclusive in Cypher).
  **Criterion:** completes under `max_memory_usage = 4 GB` on both
  versions (baseline: Code 241), peak memory from `query_log` below
  the 4.5 GB baseline, time recorded.
- Ungrouped: `MATCH (n:User) UNWIND range(1, 20) AS x RETURN collect(x) AS c`.
  **Criterion:** completes, median time below the ≈8 s baseline on
  the same host.
- Row identity on a small graph: `UNWIND` of `[3,1,2]`-style lists
  with `ORDER BY`-free collects compared against Neo4j goldens
  (list order = row groups in list order, § Problem).

Spark row (named carve-out, no benchmark this wave): Databricks
corpus goldens for the three new rows byte-identical.

## 2. #1335 — DISTINCT/grouping by path values holds `any(value)` per group

### Problem

`RETURN DISTINCT p` over `MATCH p=(a:User)-[:FOLLOWS*1..3]->(b:User)
WHERE a.user_id < 3` (2.9M paths at scale 100) costs 22.3 s / 39.2 GiB
(issue table: `length(p)` 0.16 s / 0.3 GiB, `p` 3.1 s / 10.2 GiB,
`relationships(p)` 0.6 s / 3.4 GiB, `DISTINCT nodes(p)` 14.9 s /
33.3 GiB). Answers are correct; a bare `LIMIT` short-circuits.

The chain at `1d1c4557`:

- `Lowerer::graph_item` (`src/bound_plan/lower/value.rs:614`), final
  RETURN arm (`:688-696`): the value column is pushed and marked
  `body.determined`; `body.distinct_keys.extend(v.keys)` — the path
  key, one list of texts (`path_key`, `value.rs:1059-1161`: for `p`,
  first node + every relationship; for `nodes(p)`, every node; for
  `relationships(p)`, every relationship — `:1053-1058`).
- `Lowerer::render` (`mod.rs:9313`): a DISTINCT with keys/determined
  columns is rewritten to `GROUP BY <non-determined selects +
  distinct_keys>` (`:9338-9364`), and every determined column is
  wrapped `any(…)` (`:9366-9373`; ClickHouse spelling
  `graph_values.any`, `clickhouse.rs:687`; same for maps/lists via
  `cypher_union.any`, `mod.rs:7911-7917`). ClickHouse then holds a
  copy of each group's full value — an `Array(Map(String, Dynamic))`
  path value — in aggregation state: 39.2 GiB. Grouping by the keys
  alone measures 1.8 s (issue).
- `RenderPlan` (`src/render_plan/mod.rs:27-40`) has `limit`/`skip`
  (`:37-38`, `LimitItem` `:149`) but no LIMIT BY field — the seam the
  issue names (`EXPLICIT_SCOPE.md:2055-2057`).

### Resolution

**Picked: `LIMIT 1 BY <keys>` for plain (non-aggregating) DISTINCT
projection segments**, set at the same `render()` conversion that
today builds the `GROUP BY`. **Rejected:** keeping `GROUP BY +
any()` (measured 39.2 GiB); a two-phase keys-then-join-back shape
(unnecessary — see proof below, and it would still materialise one
value per group through a join); issue item 2, carrying typed tuples
through the search instead of `Map(String, Dynamic)` arrays
(0.88 s vs 1.07 s on 1M paths) — explicitly out of this wave's #1335
scope (`EXPLICIT_SCOPE.md:2043-2045` already deferred it).

**`LIMIT 1 BY` carries the value; no second phase is needed.**
`LIMIT 1 BY <keys>` is a row filter: for each key it keeps the first
input row, with every SELECT expression — including the determined
value column — evaluated on that kept row. Proof obligation, recorded
in the PR per determined category: the key determines the value
within the relation, which is exactly the invariant `any()`
correctness already assumes (`Body::determined`, `mod.rs:1969-1972`:
"a graph value … grouped by [its key]"). Where that invariant holds
in today's code, first-row = any-row:

- `p` / `nodes(p)` / `relationships(p)`: `path_key` (`value.rs:1059`)
  — first node + rels determine the other nodes; node/rel property
  maps are read from the same node/edge rows for every row of the
  group. NULL path from an unmatched OPTIONAL: one key (null test +
  empty list, `EXPLICIT_SCOPE.md:2004-2010`) and one NULL value.
- `-[r*]->` list: keyed by `path_edges` (`value.rs:1222-1224`).
- Maps/value lists keyed by `distinct_key` (`mod.rs:7887-7898`):
  `any()` already picks an arbitrary group member (e.g. `1` vs `1.0`
  under one canonical key); first-row is inside the same envelope.

**Field addition (named seam).** In `src/render_plan/mod.rs`:
new `pub struct LimitByItems(pub Vec<RenderExpr>);` beside
`LimitItem` (`:149`), and a `pub limit_by: LimitByItems` field on
`RenderPlan` (`:27-40`) with `#[serde(default)]` (precedent
`Join::use_final`, `:74-75`); the `Display` impl (`:169-184`) prints
it. `empty_plan()` (`mod.rs:9556-9574`) sets it empty; every other
`RenderPlan { … }` literal (grep-verified, ~25 sites in `src`/`tests`)
is updated in the same PR. Printer: `render_plan_parts_plain`
(`src/sql_generator/emitters/clickhouse/to_sql_query.rs:1345`, limit
clause at `:1549`) emits `LIMIT 1 BY …` immediately before
`limit_offset_clause`. The spelling goes through the dialect hook,
not the printer: new `CypherUnion::limit_by: Option<fn(&str) -> String>`
field (`src/sql_generator/function_mapper/mod.rs:477-498` — joined
key SQL in, full clause out), `Some(|keys| format!("LIMIT 1 BY {keys}"))`
for ClickHouse (`clickhouse.rs:548-572` block), `None` for Databricks
(`databricks.rs:322-335` block). `LIMIT BY` is ClickHouse-only
syntax; Spark has no equivalent and keeps `GROUP BY + any_value`.
Invariant: the lowering sets `limit_by` only when the hook is
`Some`; the printer treats a non-empty `limit_by` with no hook as an
internal error (same posture as the union-not-lowered panic at
`to_sql_query.rs:1348`).

**Eligibility, decided in `render()`** (`mod.rs:9338-9364` — the
conversion computes the keys exactly as today: non-determined,
non-`any()` select expressions plus `body.distinct_keys`, minus
constants at `:9365`). LIMIT BY replaces the conversion only when
all hold:

1. Hook present (ClickHouse).
2. Original `body.grouped == false` (no aggregation grouping) and no
   `AggregateFnCall` anywhere in `body.select` (a small recursive
   helper beside `is_constant`, `mod.rs:10558`).
3. `body.first_seen.is_none()` (`mod.rs:1963-1966` — first-seen order
   is read downstream; LIMIT BY does not keep it).
4. `body.order_by.is_empty()` (user `ORDER BY` — not combined with
   LIMIT BY this wave).
5. `body.skip.is_none() && body.limit.is_none()` (a bare LIMIT
   already short-circuits per the issue; LIMIT BY + LIMIT/OFFSET
   interplay not relied on).
6. `body.group_by.is_empty()` before conversion and
   `body.having.is_empty()`.
7. Keys non-empty; no select expression already starts with the
   dialect's `any(` prefix (the `any_of_group` test at
   `mod.rs:9348-9354`).

Then: `limit_by = LimitByItems(keys)`, `distinct = false`,
`grouped` stays false, `group_by` empty, determined columns **not**
wrapped in `any()` (skip `mod.rs:9366-9373` for this plan). This one
site covers final RETURN and WITH-segment DISTINCT uniformly (WITH
path arm `value.rs:628-666` feeds the same `Body`).

Carve-outs keeping `GROUP BY + any()` byte-identical: aggregating
projections (`RETURN p, count(*)` — `tests.rs:2898-2904` today),
`ORDER BY`, `SKIP`/`LIMIT`, first-seen-read DISTINCT, Databricks,
already-`any()` selects. Where the value must be materialised
(`RETURN p` itself), LIMIT BY carries it per the proof above — that
is the point of the change, not a carve-out.

### Acceptance — #1335

Unit tests (`src/bound_plan/lower/tests.rs`, rewriting the relevant
`has()` asserts in `distinct_and_grouping_by_a_value_use_its_identities`,
`tests.rs:2889-2927`, line-by-line):

- `distinct_path_value_limits_by_its_key`
  (`MATCH p=(a:User)-[:FOLLOWS*1..2]->(b:User) RETURN DISTINCT p`,
  today `tests.rs:2912-2915`): SQL contains `LIMIT 1 BY` with the
  `path_key` list text; no `GROUP BY` in that segment; no `any(` on
  the path value column.
- Same for `RETURN DISTINCT nodes(p)` and `RETURN DISTINCT r`
  (`-[r*0..2]->`, today `tests.rs:2891-2895`): `LIMIT 1 BY v1.path_edges`,
  value un-`any()`-ed. `*0..0` empty-relation case (`tests.rs:2921-2924`)
  keeps `HAVING count(*) > 0` (keys empty → carve-out 7 fail-safe).
- `with_distinct_path_limits_by_its_key`
  (`… WITH DISTINCT p RETURN p`): LIMIT BY in the WITH segment.
- Carve-outs asserted unchanged: `RETURN nodes(p), count(*)` keeps
  `any(arrayConcat([map(…` + `GROUP BY <path_key>` (today's assert);
  `RETURN DISTINCT p ORDER BY …`, `RETURN DISTINCT p LIMIT 5`, and a
  first-seen-read `WITH DISTINCT p … LIMIT` keep GROUP BY;
  Databricks dialect assert keeps `any_value(…)` and no `LIMIT 1 BY`.

Corpus rows (new, `social_integration`): `w6_distinct_path_value`,
`w6_distinct_nodes_value`, `w6_distinct_path_with`. Existing DISTINCT
over `length(p)` rows are plain `SELECT DISTINCT` (no conversion) —
byte-identical.

Live rows, scale-100 benchmark per `benchmarks/social_network/README.md`
(`cd benchmarks/social_network/data && python3 setup_unified.py --scale 100`;
record actual user/follow counts in the PR baseline — issue scale:
100K users, 10M follows, `a.user_id < 3` ⇒ 2.9M paths). Lowered SQL
via `clickhouse-client --query_id=w6-1335-<n> --time`, output
`FORMAT Null` for the timing rows, full rows for the identity row;
CH 25.8 + 26.7, median of 5:

- Baseline first, recorded in the PR: `DISTINCT p` (target numbers
  22.3 s / 39.2 GiB), `DISTINCT nodes(p)` (14.9 s / 33.3 GiB),
  `RETURN p` (3.1 s / 10.2 GiB), `length(p)` (0.16 s / 0.3 GiB).
- **Criterion:** post-change `DISTINCT p` peak memory ≤ the
  same-host `RETURN p` baseline peak (the value must be output once,
  held once — toward the 1.8 s keys-only time plus output), and
  median time below baseline on both versions; same shape asserted
  for `DISTINCT nodes(p)` against its `RETURN nodes(p)` baseline.
- Row identity: on a small cyclic fixture, pre/post `DISTINCT p`,
  `DISTINCT nodes(p)`, `DISTINCT relationships(p)` result sets equal
  (sorted comparison), including an OPTIONAL MATCH case asserting
  exactly one NULL row — as a `CLICKHOUSE_URL`-gated live test beside
  `tests/rust/integration/distinct_key_live_tests.rs`, and against
  Neo4j goldens via the Python integration pattern.

Spark row: Databricks corpus goldens for the three new rows show
`any_value` grouping, no `LIMIT BY` (named carve-out).

## 3. #1099 — bounded variable-length paths always emit `WITH RECURSIVE`

### Problem

The issue's evidence is from the legacy planner
(`src/render_plan/cte_extraction.rs:4001` `use_chained_join` —
**deleted with the legacy planner**; `VariableLengthSpec::exact_hop_count`
is gone: the spec is now `min_hops`/`max_hops: u32`,
`src/render_plan/variable_length.rs:10-13`). At `1d1c4557` on the
bound plan there is **no flat path at all** — exact-length included:

- Binder: every `*` form, `*3` included, becomes a length
  `(min, max)` (`src/bound_plan/binder.rs:2102-2103`).
- `Lowerer::build_path` (`mod.rs:4788`), non-shortest dispatch
  (`mod.rs:4949-4954`): always `path::path_cte`
  (`src/bound_plan/lower/path.rs:228-289`) →
  `CteManager::generate_vlp_cte` → the recursive generator
  (`variable_length_cte.rs`: `needs_recursion`, `:722-723`), returned
  as `Cte::new(…, is_recursive = true)` (`path.rs:285`).
- Corpus proof: `test_605_open_exact_vlp_stays_flat_sentinel` and
  `test_issue_623__…_standalone_exact_stays_flat` goldens both open
  `WITH RECURSIVE vlp_v1_path_inner AS (… vp.hop_count < 2 …)` — the
  names are legacy-era; the bound plan recurses for `*2..2` too.
- `EXPLICIT_SCOPE.md:1847-1850` already named this: "the legacy path
  writes an exact range as fixed hops. That expansion is future work
  (deferred until after S6)." This section is that future work;
  `*1..` unbounded stays recursive (correct — genuinely unbounded).

A recursive CTE is a sequential fixpoint ClickHouse cannot
parallelise across steps/shards; the common GraphRAG shape
"expand up to N hops from a seed" (`*1..3`) is exactly the finite
range that should be a plain relational `UNION ALL` of flat join
chains the optimiser can reorder and push filters into. Same rows,
better-scaling plan.

### Resolution

**Picked: unconditional finite-range expansion** — the issue's
leaning, decided here: every finite range (`max` present) renders as
`UNION ALL` of fixed-length flat chains, one per hop count in
`min..=max`, **no env flag, no threshold this wave** (the issue's
open question resolved: a finite `max` is query-authored; a huge
`*1..10000` emitting 10 000 arms is accepted, revisit only on a
benchmark row showing blow-up). **Rejected:** keeping the recursive
CTE for ranges (the plan shape this issue exists to remove);
exact-only expansion (`*N` flat, ranges recursive — the range is
the common case and the same code).

**Amendment (2026-12-28 controller ruling; superseded 2026-12-29 by
maintainer measurement).** The 2026-12-28 ruling set
`FLAT_MAX_HOPS = 32` (the corpus `*1..1000` flat golden measured
18 GB during implementation — pairwise-distinctness text is O(max³))
and waived the restricted-start timing criterion. Maintainer
measurements on the implementation (26.7, single start node) showed
the flat shape winning only at two hops and losing beyond it — each
arm re-joins the whole edge table per hop while the recursive form
continues from its frontier: `*1..2` 42 ms vs 64 ms recursive
(60K edges) and 136 ms vs 200 ms (10M edges), but `*1..3`/`*1..4`
slower with several× the memory at 10M edges (365 ms/579 MB and
563 ms/1,253 MB vs 241 ms/115 MB and 320 ms/118 MB), and from about
25 hops the generated SQL (350–690 KB) exceeds ClickHouse's query
size limit entirely (Code 62) where `main` answers. **Current
ruling: `FLAT_MAX_HOPS = 2`** — finite ranges wider than 2 hops stay
recursive (today's correct rows, coverage-safe fallback). Raising
the bound needs a measurement on a real cluster (scaling out was
the issue's rationale) and the linear-text uniqueness spelling
(`length(arrayDistinct(path_edges)) = k`, O(max²) text) — do not
raise it without both. The timing waiver is dropped: at bound 2 the
restricted-start criterion below stands as written (the bound-2
shape measured faster than recursive on both scales above).

**Gate (named function + call site at HEAD).** New
`expansion_eligible` + `expanded_path_cte` in
`src/bound_plan/lower/path.rs`, siblings of `path_cte` (`:228`),
returning the same `PathCte` contract: same CTE name `vlp_v{N}_path`
(`path.rs:280`), same columns (`path.rs:10-18` `start_id`, `end_id`,
`hop_count`, `path_edges`, `path_nodes`; composite `start_<col>` /
`end_<col>` `:20-23`; `VALUE_COLUMNS`/`TUPLE_COLUMNS` `:85-90` when
demanded), but `Cte::new(name, RawSql(sql), is_recursive = false)`
(`src/render_plan/mod.rs:117-121`; the printer emits `WITH RECURSIVE`
only when some CTE is recursive, `to_sql_query.rs:1318-1328`).
Call site: the non-shortest arm of `build_path` only
(`mod.rs:4949-4954`) — `match expansion_eligible(…) {
true => expanded_path_cte(…), false => path_cte(…) }`. The union
branch (`build_union_path`, `mod.rs:5079`, dispatch `:5195-5198`)
and the shortest-path search (`search_cte`, `path.rs:635`) are
structurally excluded. Gate-false always means "today's recursive
path" (coverage invariant, §0.5) — including when
`standard_layout` (`path.rs:182-214`) errors: fall through to
`path_cte`, which returns today's `Unsupported` unchanged.

Eligibility (all must hold; the booleans are computed at the
`build_path` call site, which has `left`/`right`/`r`):

1. `call.max.is_some()` (finite) and `max <= FLAT_MAX_HOPS` (2, per
   the amendment above). `max == Some(0)` (`*0..0`, and the
   label-mismatch zero-only range forced at `mod.rs:4719`) stays
   `path_cte` — already non-recursive, zero churn.
2. `standard_layout(&call)` is `Ok` — standard single-type layout
   only (FK-edge converts to Traditional inside `standard_layout`,
   so FK edges expand — pinned by the `fk_edge` corpus row);
   denormalised/other non-standard layouts keep today's verdict
   (recursive where lowered, `Unsupported` where refused).
3. `edge.constraints.is_none()` (remaining forward-directed
   constrained walks, which the generator serves via
   `constraint_carried`, `path.rs:296-349`, stay recursive;
   constrained undirected/shortest/backward walks are already
   rerouted to the union walk at `mod.rs:4837-4850`).
4. **#605 closed:** `left != right` (pattern `(a)-[*1..3]->(a)` stays
   recursive — the closed shape, both directions).
5. **#623 adjacent:** the MATCH pattern part containing `r` contains
   no other relationship, fixed or variable-length (adjacent ranges
   stay recursive; the standalone shapes expand).
6. **#603 optional:** the clause is not an OPTIONAL MATCH (the
   legacy condition was *directed* optional; decided stricter here —
   optional in any direction stays recursive, incl. the drive form).
   Also kept out, from the issue: multi-type/multi-label
   (`Walked::Union` — structural), `shortestPath` (structural).

Undirected **included**: chains run over the both-directions
relation the recursive walk already reads (`call.both`,
`mod.rs:4920-4923`, `path.rs:106-109,196-200`). Backward included
(`call.backward` swaps the edge ends, `path.rs:201-203`).

**Renderer shape, per arm `k` in `min..=max`** (arm `k=0` when
`min == 0`: seed rows — `call.start` conjuncts on the first node,
`start_id = end_id`, `hop_count = 0`, empty `path_edges`,
`path_nodes = [start]`):

- Flat join chain: first node (alias `START`, `path.rs:62`) →
  hop 1 edge (alias `REL`, `:67`) → node → … → hop *k* → last node,
  joins spelled exactly as the generator's base/step spellings
  (existing helpers in `variable_length_cte.rs`, already imported at
  `path.rs:53-55`: `spell_edge_identity` and the `PathValues`
  spellings), over the edge table or `call.both` where set.
- `call.start` conjuncts on the first node of every arm;
  `call.rel` conjuncts on **every** hop's edge row (the property map
  "holds of every relationship of the path", `path.rs:115-116`);
  `call.end` is empty in this arm by construction (`mod.rs:4890-4896`).
- Trail uniqueness (Cypher relationship uniqueness, today
  `NOT has(path_edges, …)` inside the recursion, `path.rs:25-26`):
  pairwise per arm — for hops `i < j`, `NOT (e_i = e_j)` on the
  spelled edge identities. The §4.6.3 cross-element uniqueness
  outside the walk (`hasAny` conjuncts, test
  `relationships_of_one_match_are_unique_with_paths`, `tests.rs:2266`)
  is untouched.
- Demanded columns built per arm, once, from the arm's hop rows:
  `path_edges` (hop identities in order), `path_nodes` (node
  identities in order), `start_<col>`/`end_<col>` (first/last node
  rows); values via `value::table_node_object` /
  `table_rel_object` accumulation (`path.rs:254-270` spellings —
  `path_node_values` = `[start, n1, …, nk]`,
  `path_rel_values` = `[r1, …, rk]`); tuples via
  `elements::walk_tuples` (`path.rs:139-167`). Column list identical
  to the recursive relation, so every downstream tie, `length(p)`,
  and value read is unchanged.
- Arms combined with `UNION ALL` under the one CTE name; the
  existing outer restriction (`hop_count >= min`, `start_id`/`end_id`
  ties) in `generate_vlp_cte`'s wrapper is subsumed by the arm set.

Exact `*N` is the singleton range — one arm, no `UNION ALL` needed
(one `SELECT` body) — so exact and range share one code path.

### Acceptance — #1099

Unit tests (`src/bound_plan/lower/tests.rs`, beside
`a_variable_length_relationship_is_a_relation_of_paths`, `tests.rs:2182`
— its `*1..2` `WITH RECURSIVE` assert at `:2189` flips, line-by-line):

- `a_finite_range_expands_to_flat_chains`:
  `MATCH (a:User)-[:FOLLOWS*1..3]->(b:User) RETURN count(*)` — no
  `WITH RECURSIVE`, no `vlp_v1_path_inner`; arms carry literal
  `hop_count` 1, 2, 3; the `k=3` arm has pairwise edge-distinctness.
- `an_exact_length_is_one_flat_chain`:
  `MATCH (a:User)-[:FOLLOWS*3]->(b:User) RETURN count(*)` — one arm,
  `hop_count = 3`, no `UNION ALL`, no recursion.
- `an_unbounded_range_stays_recursive`:
  `MATCH (a:User)-[:FOLLOWS*2..]->(b:User) RETURN count(*)` — today's
  assert (`tests.rs:2202-2205`, `hop_count < 2147483647`) unchanged.
- `a_finite_range_carries_path_values`:
  `MATCH p=(a:User)-[:FOLLOWS*1..2]->(b:User) RETURN p` (and
  `nodes(p)` / `relationships(p)` variants) — `path_node_values` /
  `path_rel_values` columns present, no recursion.
- `a_zero_based_finite_range_includes_the_zero_arm` (`*0..2`):
  arm with `hop_count 0` present.
- `an_undirected_finite_range_expands_flat` (`*1..2` undirected) and
  `a_backward_finite_range_expands_flat` (`<-[:FOLLOWS*1..3]-`),
  following the existing walk-direction asserts (`tests.rs:2209-2238`).
- Carve-outs stay recursive, asserted each: OPTIONAL range
  (`OPTIONAL MATCH (a)-[:FOLLOWS*1..2]->(b)`, #603);
  adjacent range (`(a)-[:FOLLOWS*1..2]->(b)-[:FOLLOWS]->(c)`, #623);
  closed range (`(a:User)-[:FOLLOWS*1..2]->(a)`, #605);
  multi-type range (union walk, existing corpus row);
  `shortestPath((a)-[:FOLLOWS*1..3]->(b))` (search unchanged);
  constrained edge (reuse the `lower_constraints` schema of
  `edge_constraints_keep_the_relationships_they_hold_of`,
  `tests.rs:8473`).

Corpus rows (new, `social_integration` unless noted):
`w6_vlp_range_flat` (`*1..3`), `w6_vlp_exact_flat` (`*2`),
`w6_vlp_zero_range_flat` (`*0..2`), `w6_vlp_undirected_range_flat`,
`w6_vlp_backward_range_flat`, `w6_vlp_range_value_flat` (`RETURN p`),
`w6_vlp_optional_range_recursive`,
`w6_vlp_adjacent_range_recursive`, `w6_vlp_closed_range_recursive`;
composite-id finite range under `composite_id` schema
(`w6_vlp_range_flat_composite`). Existing rows: the #603 rows,
#605 closed rows, and #623 adjacent rows are byte-identical
(recursive carve-outs); #605 open sentinel, #623 standalone/length
rows, and every other standalone finite-range/exact row change plan
text only — listed line-by-line in the PR, results identical (§0.3).

Live rows (scale 100, §0 conventions; baseline recorded first —
anchors from `EXPLICIT_SCOPE.md` §4.11: restricted `*1..2`/`*1..3`
65–131 ms new-path; unrestricted `a.user_id < 3` `length(p)`
0.16 s / 0.3 GiB from #1335): `*2`, `*1..2`, `*0..2` (hop_count /
length(p) rows), `*1..2 RETURN p` (value arm), `*1..3` and `*1..`
(recursive control rows — beyond the bound of 2). **Criterion:**
plan shape as specified (no `WITH RECURSIVE` in eligible rows;
present in `*1..3`/`*1..`) on CH 25.8 + 26.7; row sets identical
pre/post on the benchmark graph and against Neo4j goldens on a
small **cyclic** fixture (trail uniqueness on a cycle is the
edge-uniqueness proof the issue requires); median time not worse
than the same-host baseline on the restricted-start rows,
unrestricted rows reported.

Spark row: one finite-range query's Databricks golden regenerated
(plan text only) plus the `tests/spark_smoke` pattern run for
`*1..2` — the flat shape must not rely on recursive-step grouping
Spark cannot do (`path.rs:753` note).

## Non-goals (all sections)

- #1335 item 2 (typed tuples through the search) — deferred, above.
- Databricks per-row collect (#1397) and Spark LIMIT BY (#1335) —
  named carve-outs with goldens proving no change.
- `shortestPath`/`allShortestPaths` search changes (#1099) —
  untouched.
- Legacy-planner shapes: this wave changes bound-plan lowering only;
  a shape the bound plan refuses keeps today's legacy fallback.
