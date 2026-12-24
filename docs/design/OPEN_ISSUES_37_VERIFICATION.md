# Open issues (37) — verification matrix (Wave 0)

Verified at upstream `5f8aef77c89135134f21527921d6b16c648a4cf9` (`5f8aef77`,
2026-12-22) on 2026-12-24 against the 37 live open issues on
`genezhang/clickgraph` (count cross-checked programmatically, see report).

Method (per issue, in order): (1) repro extracted from the issue body;
(2) sql-only run with `cg` built from this tree
(`cg --schema benchmarks/social_network/schemas/social_benchmark.yaml sql "<q>"`,
issue-named schemas where the body names one: `zeek_merged_test.yaml`,
`social_dev.yaml`, `social_integration.yaml`, plus two throwaway schemas);
(3) code-evidence check at the fix site the issue names where sql-only
cannot decide (live-only symptoms); (4) existing-test grep of
`src/bound_plan/lower/tests.rs`, `tests/corpus/queries.jsonl`,
`docs/design/EXPLICIT_SCOPE.md`. No live ClickHouse/Spark run was made for
this matrix except where stated (nightly status via `gh`); every row states
what was actually run. Wave ownership (W1–W7) is the programme spec's and is
not reassigned here; a `FIXED-STALE` row keeps its wave and still needs that
wave's live proof before anyone closes it upstream.

Verdict legend: `BROKEN` repro fails as described (how proven stated);
`PARTLY-FIXED` some repro shapes pass, others fail (listed);
`FIXED-STALE` repro behaves correctly at sql-only/code level (live proof
still required before closing); `BLOCKED-EXTERNAL` cannot verify/fix here;
`NEEDS-LIVE` sql-only/code evidence inconclusive, wave must run live first.

| # | Wave | Verdict | Repro evidence (sql-only / code) | Existing covering test | Wave-spec first step |
|---|---|---|---|---|---|
| 504 | W5 | PARTLY-FIXED | zeek sql: `LEFT JOIN optional_o1` now emitted + `count(o1.v4__ip)` counts coupled rows 1:1 (answers array multiplicity / empty-array→0 not honoured; `answers IS NOT NULL` filter in subquery) | EXPLICIT_SCOPE.md:79 | Live zeek repro (2-answer + empty-answer rows) on CH 25.8/26.7; decide coupled-row count semantics in spec |
| 1068 | W1 | PARTLY-FIXED | sql: datetime default still `parseDateTime64BestEffort(...)` scalar (space separator on wire); `--datetime-iso8601` adds `date_time_output_format='iso'` (opt-in); duration still `(toIntervalDay(2)+toIntervalHour(3))` interval sum | EXPLICIT_SCOPE.md:2413 | Live-prove flag-off/flag-on datetime wire form; spec the Duration type model |
| 1098 | W7 | BLOCKED-EXTERNAL | code: suppression still in `deny.toml:45` + `.github/workflows/security.yml:32`; `chdb-rust 1.3.1` pin unchanged (`Cargo.toml:55`) | — | Re-check chdb-rust reqwest pin at wave start; drop suppression only when `h2 0.3.x` leaves `cargo tree -i h2 --all-features` |
| 1099 | W6 | BROKEN | sql: `*3`, `*1..3`, `*1..` all emit `WITH RECURSIVE vlp_*`; legacy gate file `src/render_plan/cte_extraction.rs` gone (no `exact_hop_count`/`use_chained_join` hits in `src/`) | — | Locate the bound-plan recursion gate; spec finite-range `UNION ALL` expansion + carve-outs (#603/#623/#605) |
| 1335 | W6 | BROKEN | sql: `RETURN DISTINCT p` → `any(arrayConcat([map('elementId',…)])) … GROUP BY <keys>` (per-group value held, no `LIMIT 1 BY`) | EXPLICIT_SCOPE.md:2057 | Live scale repro; spec `LIMIT BY` key-only DISTINCT for path values |
| 1360 | W2 | PARTLY-FIXED | code: fold exists (`walk_key_targets`, `src/bound_plan/lower/mod.rs:649`, used :4188/:5125/:5515) with discovery-fed tests; schema-only sql probe (Day Date vs E1/E2 DateTime ends) still spells `toString(tuple(e.k,e.d))` vs `toString(tuple(e.tk,e.td))` with **no CAST** because part types are unknown without catalog discovery; S7b3b multi-def shortest-path facet not directly evidenced | tests.rs:4018,4138,4226,4312,4459; EXPLICIT_SCOPE.md:1115 | Live repro with real Date/DateTime tables (discovered types) for S8d2b walk **and** S7b3b shortest-union; confirm fold fires |
| 1362 | W2 | FIXED-STALE | sql: `[a,b]` arm now `arrayMap(… CAST(map(…) AS Dynamic) …)` (element values) and `nodes(p)` arm direct maps; UNION reads both as `__cg_c0` values — the tuples-vs-values Code 386 shape is gone. Fixing commit not identifiable by `#1362` grep (`elements_value` seam bd5836cb/#1345 predates) | EXPLICIT_SCOPE.md:3833 | Live-prove the UNION repro on CH 25.8/26.7 (expect no Code 386), then close-with-evidence |
| 1378 | W2 | BROKEN | sql: all four shapes refuse verbatim (`Not supported: a pattern comprehension of nodes…`, `CASE of nodes…`, `min() of lists of nodes…`, `count() of lists of nodes…`); refusal is terminal now (loud), queries unanswered | tests.rs:10017; EXPLICIT_SCOPE.md:4047 | Add failing bound-plan tests for the four shapes; lower at the S11 seam |
| 1380 | W2 | BROKEN | sql: `collect(nodes(p))` → refused (`nodes() … other than as a RETURN/WITH item`); `[a,x]` mixed labels → refused (`a list of nodes … of several labels or types`) | EXPLICIT_SCOPE.md:4068 | Failing tests for both shapes; carry mixed lists as graph values |
| 1381 | W2 | PARTLY-FIXED | sql: parser shapes now lower (`x[0][0].name`, `x[-1].name` in comprehension, `all()` over list-of-lists, backticked `` `x` `` var); `reduce(acc=[] …)` still lowers with untyped `[]` init (`arrayFold(…, [])`) — Array(Nothing) live failure undecidable sql-only | tests.rs:9889,10002; EXPLICIT_SCOPE.md:4070 | Live-prove `reduce(acc=[])` on CH; type the accumulator from context if it still Code 53/43s |
| 1383 | W2 | PARTLY-FIXED | sql: CH `id()` UNION arms now encode (`concat('Post:',…)`/`concat('User:',…) AS __cg_w0_c0`); Bolt facet unproven sql-only (handler still UNION-special-cases, `src/server/bolt_protocol/handler.rs:274,1767`); reduce/`label()` facets still BROKEN: `arrayFold(… label(v6) …)`, `label(NULL)` passed through verbatim | tests.rs:8327; EXPLICIT_SCOPE.md:4097 | Live Bolt UNION `id()` repro vs session-encoded ids; refuse/bind `label()` of non-nodes |
| 1397 | W6 | BROKEN | sql: `collect(x)` after UNWIND still carries per-element keys — `groupArrayIf((tuple(w2.__o0, w2.__o1), w2.v1))` + `arraySort` | EXPLICIT_SCOPE.md:4215 | Live 60M-element memory repro; spec per-row collect-then-flatten |
| 1402 | W5 | BROKEN | code: three mechanisms all present — single-hop bind `bind_edge_constraint` (`src/bound_plan/expr.rs:1170`), union/walk text `compile_constraint` (`src/graph_catalog/constraint_compiler.rs:50`, called `lower/mod.rs:3566,4390,4724`) | EXPLICIT_SCOPE.md:4279 | Probe one constraint with divergent spellings (`STARTS WITH`, chained comparison) on hop vs walk; spec single binding |
| 1416 | W3 | FIXED-STALE | sql (databricks, exact test shape): emits `… WHERE false HAVING count(*) > 0 LIMIT 5` with **no** `ORDER BY CASE WHEN count(*)…` aggregate expression (CH dialect still spells it) — the Spark-refused shape is absent; fixing commit not identifiable by `#1416` grep | EXPLICIT_SCOPE.md:4752; `tests/integration/test_vlp_aggregation.py:122` | Spark-oracle live run of the exact shape; capture Java cause if it recurs |
| 1419 | W2 | BROKEN | sql: (b) `size(s)` → `length(w1.v0)` bytes not `lengthUTF8`; (c) `UNWIND u.name` → `ARRAY JOIN arrayConcat(v0.full_name)` of a String; (a) `[[1,2],[3],null]` lowers but live NO_COMMON_TYPE undecidable sql-only | tests.rs:5674,5713; EXPLICIT_SCOPE.md:4766 | Live-prove (a); fix `lengthUTF8` reach + scalar-UNWIND wrap for (b)/(c) |
| 1425 | W2 | BROKEN | sql: aggregating CTE `arrayConcat(groupArrayIf(tuple(o1.…)), [tuple(v0.user_id, v0.city, …)]) … GROUP BY v0.user_id` — `[u]` tuple columns bare under an id-only GROUP BY (the reported mechanism verbatim) | EXPLICIT_SCOPE.md:4808 | Live repro both dialects; group or `any()` the tuple columns |
| 1436 | W4 | BROKEN | code: no `output_format_json_quote_64bit_integers` setting anywhere in `src/` or `clickgraph-embedded/src/` (only comments, `node_property_check.rs:120`); embedded CH SQL carries only `join_use_nulls` (`clickgraph-embedded/src/database.rs:836`); attempted `CLICKGRAPH_CHDB_TESTS=1 cargo test -p clickgraph-embedded --features embedded --test writes_e2e` 2026-12-24 failed to **link** on this machine (`ld: mis-aligned LINKEDIT string pool … libchdb.so`), so no live pass/fail was obtained — verdict rests on code evidence | EXPLICIT_SCOPE.md:5008; `clickgraph-embedded/tests/writes_e2e.rs:78` | Run `CLICKGRAPH_CHDB_TESTS=1 cargo test -p clickgraph-embedded --features embedded --test writes_e2e`; set the quote setting on the chdb path |
| 1443 | W3 | NEEDS-LIVE | sql (databricks): shortest-path + second recursive relation still emits `WITH RECURSIVE … vlp_v1_bfs …` anti-join shape; Spark `INVALID_RECURSIVE_REFERENCE` unprovable sql-only | EXPLICIT_SCOPE.md:4963 | Spark oracle run first (capture full Java cause), then spec CTE reshaping |
| 1445 | W3 | NEEDS-LIVE | sql (databricks): multi-type `shortestPath` still emits recursive union-walk CTEs; runtime Spark failure (first-line-only harness) unprovable sql-only | EXPLICIT_SCOPE.md:4964 | Spark oracle run with full Java cause captured in `scripts/oracle/spark/worker.py` |
| 1447 | W4 | FIXED-STALE | code: dispatcher now decides via `prepared.targets.is_write()` over every arm (`clickgraph-embedded/src/connection.rs:1320`, comment cites #1447) + `bound_plan::write::plan_write`; legacy `get_query_type` gone; fixing commit 3bf3f30f (#1504, “#1447 UNION half”); sql probe: write+`COUNT{}` parses to a clear write-refusal, not a legacy parse error | — | Embedded live-prove both shapes (later-arm SET; `COUNT{}` in SET/RETURN), then close-with-evidence |
| 1474 | W1 | BROKEN | code/sql: node values still built as `Map(String, Dynamic)` with `CAST(… AS Dynamic)` properties (`collect(u)` sql; `src/bound_plan/lower/value.rs`) — whole-float Dynamic JSON drop mechanism unchanged | — | Live embedded/Bolt repro with `f: 2.0` property; spec typed float spelling in values |
| 1478 | W1 | BROKEN | sql: `a = [y IN [1,null] \| y]` → plain `CAST(w2.v3 = arrayMap(…) AS Nullable(Bool))`, `a = b` plain `=`; literal-only facet still folds to `CAST(null …)` (correct) | — | Live repro; spec three-valued list `=`/`<>`/`IN` via `FunctionMapper` |
| 1487 | W1 | PARTLY-FIXED | sql: `localdatetime('…string')` now fixed (`parseDateTime64BestEffort('…',3)`, no `now64` wrap); still BROKEN — `localdatetime({map})`/`datetime({map})` pass `map('day',toString(15),…)` to `parseDateTime64BestEffort`, `date({map})` → `toDate(map(…))`, `time('10:30:00')` → unmapped `time(…)` | tests.rs (1 hit) | Live-prove each constructor; spec component-form (`makeDateTime64`) or loud refusal for map forms + `time()` mapping |
| 1542 | W2 | BROKEN | sql (node table `rel`, edge `f`): `JOIN db.f AS rel ON rel.from_id = … JOIN db.rel AS end_node ON end_node.uid = rel.to_id` — baked alias `rel` collides with table name `db.rel` in one scope, exactly the issue's shape | docs/design/VLP_SEARCH_ALIASES.md | Live repro on CH (expect the #1515-class identifier error); namespace baked aliases like #1515 |
| 1546 | W7 | FIXED-STALE | code: `golden_path`/`collect_files` both slash-normalize (`tests/rust/integration/corpus_sweep.rs:221-242`, `fn slash`); fixing commit 92884a9a (#1541) touched corpus_sweep; Windows behaviour itself not exercisable here (macOS) | — | Windows CI/contributor run of `UPDATE_GOLDEN=1` confirming no tree deletion, then close |
| 1560 | W7 | BROKEN | code: no server TLS — `rustls` appears only as reqwest client feature (`Cargo.toml:63`); no `TlsAcceptor`/cert loading in `src/server/` | — | W7 spec: threat model + TLS config surface (design cycle, no repro) |
| 1561 | W7 | BROKEN | code: zero `audit` hits in `src/server/` | — | W7 spec: audit event schema + `AuditSink` seam |
| 1562 | W7 | BROKEN | code: Bolt auth is single-scheme basic/none (`src/server/bolt_protocol/auth.rs` `AuthScheme`); no roles/permissions in server config | — | W7 spec: role model + enforcement points (queries + schema ops) |
| 1563 | W7 | BROKEN | code: zero `SecretProvider`/secrets-manager hits in `src/`; credentials from config/env only | — | W7 spec: `SecretProvider` trait (env/file/KMS/vault) |
| 1573 | W1 | BROKEN | sql: `RETURN [true, 1]` → plain `[true, 1]` (ClickHouse `Array(Bool)` coercion unchanged); `[true, 1.5]`, `UNWIND [true,1]` same | — | Live-prove `[true,1]`/`[1,true]`; spec Dynamic spelling for bool+number literal lists (`literal_list.rs`) |
| 1574 | W1 | BROKEN | sql/code: `ARRAY JOIN [v0.full_name, v0.user_id]` + bare `count(w1.v1)` under `use_variant_as_common_type=1` — Variant-NULL counting mechanism unchanged; literal `[1,'a',null]` also plain | — | Live NV-schema repro (`count`/`count(DISTINCT)`/`toString` on Variant NULLs, CH 25.8 + 26.7) |
| 1579 | W7 | BROKEN | code: all five sites verbatim — `docs/wiki/Docker-Deployment.md:768`, `Quick-Start-Guide.md:260`, `Troubleshooting-Guide.md:1024,1027` (`/schema`, `/version`), `docs/features/bolt-protocol.md:182` (`/load_schema`) | — | One-line fixes to real routes (`/schemas`, `/health`, `/schemas/load` + body shape); sweep docs for other retired routes |
| 1585 | W3 | PARTLY-FIXED | sql: `CALL { … }` subquery now lowers; `collect({k:1}) → UNWIND → r.k` now typed `CAST(w2.v1['k'] AS Nullable(Int64))`; still BROKEN — in-query `CALL apoc.path.subgraphNodes(…)` and `gds.graph.project.cypher(…)` refused (`a procedure CALL here … not supported`) | — | Live LDBC bi-19/bi-20 shapes; W3 spec owns in-query procedure CALL + GDS/APOC |
| 1605 | W1 | BROKEN | sql: `UNWIND [3] AS x RETURN x/2` → `w1.v0 / 2`; `x = '1'` → `w1.v0 = '1'`; `size([1,2,3])/2` → `length(…)/2`; property `u.user_id = '1'` plain — vs constant `3/2` → `intDiv(3,2)` (correct) | — | Live repro; extend render-type classifier so non-constant int/int uses `intDiv` and cross-type `=` is typed |
| 1606 | W1 | BROKEN | sql: `RETURN -1e19` → `SELECT 0 - 10000000000000000000` (UInt64 wrap band unchanged); `-1.8e19`, `UNWIND [-9.3e18]` same spelling | — | Failing unit test on literal spelling; float-spell magnitudes ≥2^63 |
| 1607 | W1 | BROKEN | sql: `u.user_id = ms[0].id` → `arrayElementOrNull(w1.v0, 1)['id']` Dynamic join key over `CROSS JOIN` (plain-map `m.id` correctly folds to `2`) | — | Live repro CH 25.8 (empty) + 26.7 (Code 44); type the subscript read or refuse it as a join key |
| 1613 | W0 | BROKEN | live: Nightly Full Suite run 51541099585 (2026-12-24, main) concluded **failure**; sql probe of the corpus shape (`correlated_call_union_bool_number`, `tests/corpus/queries.jsonl:1555`) on `social_integration` now refuses: `UNION column v mixes a boolean and a number` — expected rows (true/5) still unanswered | tests/corpus/queries.jsonl:1555 | Extract current failing set from the latest nightly log; decide bool/number UNION semantics vs golden |

## Fork-branch audit

All three tips verified NOT ancestors of `upstream/main`
(`git merge-base --is-ancestor <tip> upstream/main` = false).

| Branch | Tip (subject, date) | Commits ahead of upstream | Recommendation |
|---|---|---|---|
| `origin/fix/1447-is-write-statement` | `7a70d504` “fix: #1447 decide writes via bound_plan::write::is_write_statement (clause-list only)”, 2026-11-11 | 1 | **Drop (superseded)** — upstream 3bf3f30f (#1504) landed the same dispatch via `PreparedStatement::targets.is_write()` over every arm |
| `origin/fix/1068-datetime-iso8601` | `b75a286c` “feat: #1068 make ISO-8601 datetime output an opt-in (CLICKGRAPH_DATETIME_ISO8601)”, 2026-11-15 | 4 (incl. merge + dep bump) | **Drop the branch; salvage nothing without a fresh diff-check** — the opt-in datetime flag already exists upstream (`cg --datetime-iso8601`); the Duration remainder is not in this branch's subjects and belongs to W1's spec |
| `origin/fix/comprehension-map-keys` | `44ff4cf2` “Merge main into fix/comprehension-map-keys”, 2026-12-11 | 3 (`fix: read a map's keys in a list comprehension (#1585)`, serde bump, merge) | **Drop (superseded)** — upstream #1587/#1609/#1612 landed map-key typing (collect→UNWIND probe above shows typed `CAST`); W3 live-proves the bi-19/bi-20 shapes |

## Likely closeable now (FIXED-STALE shortlist)

These still need their wave's live proof before anyone closes them upstream:

- #1362 (W2) — UNION list-of-nodes arms unified at sql level.
- #1416 (W3) — Databricks SQL no longer emits the aggregate `ORDER BY` Spark refused.
- #1447 (W4) — embedded write dispatch over every UNION arm (3bf3f30f).
- #1546 (W7) — corpus_sweep slash normalization in tree (92884a9a); needs a Windows run to close.
