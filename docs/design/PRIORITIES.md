# Work priorities & dispatch queue

Status: **canonical**. Last reconciled: 2026-07-27.

This is the single source of truth for **what to work on next** across all
workstreams. The design docs say *how* to do each slice
(`REFACTORING_SAFETY_PLAN.md`, `SQL_IR_DESIGN.md`, `DELTAGRAPH_PLAN.md`,
`render_plan/AGENTS.md` §10); this doc says *which one now, and why*.

> **For agents**: before starting work, read §1 (rules) and pick the
> highest-priority unblocked item in §2. When your PR merges, update this
> doc's §2 in the same PR (or a same-day follow-up docs commit). If you
> believe the priority order is wrong, say so in your report — do not
> silently work on something else.

## Why this doc exists

During 2026-07-12..17, agents made real progress but drifted: opportunistic
slices landed across Phases 1–4 of the refactoring plan while its §9
checklist went stale, P1.2 (the plan's own "highest-value migration") was
skipped entirely, the nightly CI went red on ~2026-07-13 and stayed red
unnoticed, and 84 stale xfail markers accumulated. Divergence isn't caused by
bad work — it's caused by no shared, current answer to "what's next".

## 1. Standing rules (apply to every task)

1. **Ground rules are unchanged**: never change query semantics; no
   shortcuts; quality over speed (CLAUDE.md).
2. **Per-slice protocol**: `REFACTORING_SAFETY_PLAN.md` §8 verbatim —
   one slice per PR, byte-identical goldens + 1,082-query corpus sweep (or a
   justified regenerated diff), fmt/clippy/`cargo test` gate, worktree-
   isolated subagent review, standard merge process.
3. **Checklist discipline**: a merged slice updates BOTH this doc and the
   owning design doc's checklist in the same PR. A checklist that is wrong
   is worse than no checklist — the 07-12..17 drift started there.
4. **Nightly is load-bearing**: if the nightly workflow is red, fixing or
   triaging it outranks every P-level below except an active P-0. A red
   nightly that stays red equals no nightly, which silently un-buys the
   whole Phase-0 net. Every failure gets one of: a fix PR, a tracked issue
   + xfail with that issue number, or a revert.
5. **xfail hygiene**: an `xpass` is a bug in the net. When a fix makes a
   test xpass, the merging PR (or nightly triage) removes the stale marker.
6. **Bug-fix vs. refactor lanes**: newly-surfaced silent-wrong bugs are
   always in scope (ground rule 1). But bugs already root-caused to the
   reverse-mapping architecture (#592/#595/#602/#613/#643 class) get
   documented + loud-gated, NOT per-shape patched — the fix vein there is
   mined out, and each new patch adds surface that Phase 4 §7.2 must later
   migrate. When in doubt whether a bug is in that class, check
   `KNOWN_ISSUES`/memory notes or ask.
7. **Stats never change semantics** (for the P-5 workstream): backend
   statistics may influence join order, anchor choice, and traversal
   direction — never row membership (no pruning UNION arms / skipping
   tables based on stats). Stats-driven planning is **off by default** and
   off in sql_only/test paths so the golden net stays deterministic.

## 2. Priority queue

Ordered; work the highest unblocked item. "Owner: open" = unclaimed.

### P-0 — Nightly CI green + net hygiene  ☑ (GREEN — run `30213027096`, 2026-07-26)
The nightly was red from ~2026-07-13. Successive triage narrowed it to zero:
- **#687 (`9a7f9abe`)**: `test_disconnected_pattern` asserted `status == 'error'`
  under an obsolete "comma-separated patterns not supported" limitation. Cartesian
  support landed since — the query renders `JOIN … ON 1 = 1` + WHERE and returns
  the Alice×Bob row. Fixed to assert success + the exact row. +2 stale xfail markers
  cleared (`test_shortest_path_basic`, `test_labels_mixed_typed_untyped`).
- **#690 (`f60be99f`)**: round-2 triage of the next layer — (1) `test_unwind_with_match`
  generator compared an Int UNWIND id to a random String prop → CH String-vs-Int 500;
  fixed generator to `_get_id_prop`. (2) `test_external_users_with_access` 500s live
  (my over-eager #682 xfail removal — `cg validate` passed but live path is a genuine
  VLP-then-fixed-hop-polymorphic bug); restored xfail, filed **#689**. (3)
  `test_vlp_with_and_aggregation` xpassed from #620; marker removed.
- **Confirmed green**: `workflow_dispatch` run `30213027096` (head `f60be99f`) =
  `conclusion: success` — fmt/clippy `-D warnings`/build/full `cargo test`/full live
  pytest all pass. The scheduled weekday run now validates continuously.
Exit met: one fully green nightly run + xpass count 0.
- **2026-10 re-triage (nightly red 09-17..10-02, 6 failures)**: (1) denorm
  `shortestPath ... WHERE a.city <> b.city` projected `start_OriginCityName` /
  `end_DestCityName` TWICE (ClickHouse Code 44) — the denorm collector's dedup keyed
  on the logical alias while WHERE-seeded entries carry the physical one; fixed in
  `cte_extraction.rs`, 4 corpus goldens that had FROZEN the duplicated SQL
  regenerated (pure line removals) + explicit once-per-column regression test.
  (2) 4 `test_with_property_mapping` expectations still spelled `substring(`/`lower(`/
  `upper(` after #960 moved them to `*UTF8`. (3) 4 stale xfail markers removed;
  `test_distinct_group_types` (intermittent, strict=False) and
  `test_external_users_with_access` (reason documents a weak status-only oracle)
  deliberately kept.
- **#1166 FIXED (2026-10)**: fully-denormalized `*0..N` dropped the START filter from
  the zero-hop seed (silent-wrong: `WHERE a.city='Atlanta'` returned rows for every
  start). The seed is a role-agnostic UNION of origin/destination scans, so the
  origin-spelled filter is re-resolved per role (`rewrite_origin_role_columns`:
  whole identifiers, single pass, literal-safe, loud on anything unmapped/quoted).
  Unfiltered `*0..N` is byte-identical. Known, unrelated: `*0..N` denorm still uses
  node-uniqueness (drops cycles back to the start) — see the #605/#625 guards.
- Follow-ups still open (net hygiene, not blocking): ~~prune stale
  `worktree-agent-*` branches~~ **DONE 2026-07-30** (none remained; pruned 4 stale
  remote-tracking refs); ~~refresh STATUS.md (last updated 2026-05-06)~~ **DONE
  2026-07-30 (#830)** — the "Active workstreams" block was stale (refactor mission
  complete 2026-07-28; SQL-IR added as its own workstream).
  ~~**#689** (live VLP-then-fixed-hop-polymorphic 500)~~ **bug 1 DONE 2026-07-30
  (#828, `c013c07a`)** — from-side-polymorphic VLP recursive arm joined the START
  table (`ds_users`) + base discriminator (`member_type='User'`); now joins the
  END table (`ds_groups`) + END label (`'Group'`), gated on the narrow
  `is_from_side_polymorphic_cross_type` (from-side label present, to-side absent,
  cross-table) so #142/complex-12/multi-type are untouched; 14 data_security
  goldens (2-line delta each) + live oracle (Group→Group fixture). Bug 2 (fixed
  hop to polymorphic target → triplicated identical UNION arms) split to **#827**.
- **#827 defect (a) DONE 2026-07-30 (#831, `494fbfdc`)** — polymorphic `$any`
  endpoint now honors `from_label_values`/`to_label_values` (new
  `GraphSchema::expand_node_type_constrained`, routed into the two
  `generate_union_for_untyped_nodes` sites). Untyped endpoint fans only to the
  declared labels, not every node label. 12 data_security goldens shed illegal
  arms (net −413; several encoded the bug). Root-cause correction: the arms were
  NOT from `infer_pattern_types` (`type_inference.rs:~2163`, banked-but-inert) —
  the live site is `generate_union_for_untyped_nodes` (~1469/~1492). Scoped to the
  one schema declaring endpoint `label_values`; open-polymorphic edges unchanged.
  Adversarial review APPROVE-0. Companion **both-endpoints-untyped over-fan DONE
  2026-07-30 (#833, `30fbc51b`)** — `MATCH (a)-[:HAS_ACCESS]->(b)` (both unlabeled)
  emitted the full 4×4=16 label cartesian, only 4 legal; the real generator was the
  `expand_node_type` cartesian in `traversal.rs::traverse_connected_pattern_with_mode`
  (both-untyped branch) — NOT the `infer_pattern_types` site `~2179` the #831 note
  guessed (inert; found by patch-and-rebuild). Routed through the same helper; now 4
  legal arms; locked by a revert-checked assertion test (fails on full OR either-side
  revert). Review APPROVE-0/1-minor. **#827 defect (b) — BOTH symptoms DONE
  2026-07-30.** Root-cause was NOT the banked render-side reverse-lookup
  (`get_node_schema_by_table` is a fallback never reached here) — both were
  analyzer-pass label-resolution bugs where the correct per-arm label was already
  present and unused. **Symptom 2 (#835, from-side per-arm discriminator/join-key):**
  `get_graph_context`/`compute_pattern_context` resolved the endpoint label from the
  shared PlanCtx (`get_label_str().first()` → same label every arm) instead of the
  arm's own `GraphNode.label`; the `ds_users` MEMBER_OF arm got `m.group_id`/`'Group'`
  (latent Code 47). Fixed via shared `endpoint_label_from_plan` helper. **Symptom 1
  (#837, to-side sibling collapse):** the property-superset "polymorphic parent"
  collapse dropped label-discriminated siblings (Folder/File, same table, distinct
  `label_value`) — File's props ⊃ Folder's silently dropped the Folder arm. Gated to
  skip same-table distinct-`label_value` pairs; genuine parent-collapse (LDBC Message,
  distinct tables) provably preserved. Both reviews APPROVE-0. **#836 DONE 2026-07-30
  (#839):** the VLP-continuation duplicate-arm bug (a fixed polymorphic hop AFTER a VLP
  emitted BOTH outer arms with the FIRST label's join+discriminator). The banked "#593/#619
  systemic render-state contamination cycle" label was WRONG — re-tracing showed the SELECT
  projections were already per-arm-correct; only the FROM/JOIN was shared. It's a BOUNDED
  emitter bug: `rewrite_cte_body_vlp_refs` (`to_sql_query.rs`) cloned the base arm's JOINs
  over every VLP-CTE-reading branch, discarding the branch's own correct joins. Fix =
  discriminate by JOIN-ALIAS COVERAGE — keep the branch's own joins when they cover every
  base-join alias slot (polymorphic per-label arm: same `{t2, item}` aliases, different
  target table per label); else clone base (genuine undirected reverse arm whose auxiliary
  joins use a disjoint alias and still depend on the base's chained join, e.g. LDBC
  complex-1's `friend_p`). NOTE: the naive first cut (keep-own when `!is_empty()`) REGRESSED
  complex-1 (dropped its `friend_p` CROSS JOIN → undefined identifier) — caught by review
  instrumenting the FULL `--test integration` suite (corpus_sweep alone hid it). One
  RenderPlan-level edit fixes both dialects. Full-corpus differential (1229 queries, main vs
  branch) → exactly 1 query changes. Review APPROVE-0. `test_external_users_with_access`
  stays xfail — its status==200-only assertion can't detect the row-drop; a real un-xfail
  needs a live server + Group→Group fixture + content asserts. **Out-of-scope sibling filed
  → #840** (undirected VLP + shortestPath reverse arm drops downstream chained joins;
  pre-existing on main, byte-identical, untouched by #839).

### P-1 — Keep a small silent-wrong bug lane open  (standing, ≤1 agent)
 **Lane state (2026-08-06): #1006 shipped — flat mixed-access (foreign-embedded)
non-edge property → ClickHouse Code 47. Shape `(a:Person)-[:REPORTS_TO*1..1|
*1|]->(b)` where the FROM endpoint's edge-embedded map is a strict subset of its
property set (`from_node_properties: {pid: mgr_id}` only): `RETURN a.name`
resolved through the edge table (`tN.name` on `reports`, no such column).
Fix: select/group-by/order-by builders now register a lazy own-table join
request when a property is absent from the edge's embedded map but resolvable
from the node's OWN table, and `join_builder` injects a DEDUPLICATED,
row-preserving `LEFT JOIN (SELECT <id>, any(<prop>) AS <prop> FROM <own>
GROUP BY <id>) AS <node_alias>` (the #908 `*_own` recipe, aliased by the node
alias so SELECT/WHERE/GROUP BY/ORDER BY resolve without rewrites); the filter
path mirrors it in `apply_property_mapping_to_expr` (WHERE/HAVING/ORDER BY/
GROUP BY no longer redirect to the edge alias). Exclusions: `node_id` names
never resolve through the own table (auto-generated identity mappings exist for
VIRTUAL ids — zeek_dns `ip_address` on `dns_log`; those keep the legacy
edge-alias pass-through, byte-identical corpus goldens) and
`__denorm_scan_{alias}` anchors keep their #582/#590 CTE path. 0 corpus churn
besides lock-in; VLP `*1..2` CTE path byte-identical. Locked by
 `issue_1006_own_table_property_tests` (12 cases: flat/*1/*1..1 SELECT, WHERE,
 GROUP BY, ORDER BY, embedded-id stays on edge, virtual-id exclusion, VLP CTE
 unchanged, dedup, no-join-when-unused). Follow-up slice `9a297b4a`: filter-path
 registration (WHERE-only / ORDER BY-only references were mapped before join
 injection could register — own-table requests now pre-registered from the
 filter/order-by/group-by walkers ahead of `extract_joins`) and unlabeled-query
 support (`MATCH (a)-[r]->(b)` — `GraphNode.label` None + empty `rel.labels`
 defeat both label lookups, so `own_table_label_for_alias` adds a schema-wide
 embedded-id-key match, unique-required, ambiguity bails; live-verified on
 ClickHouse). Slice `fix/1006-own-table-with-foreign-embedded` (2026-08-07):
 own-table requests are now segment-scoped behind a `CteScopeGenerationGuard`-
 style `OwnTableJoinGuard` (snapshot/restore of the request registry per WITH
 segment — a re-bound alias after a WITH barrier gets its own join, no
 cross-segment leakage) and pre-registered from the WITH segment's select/WHERE/
 ORDER BY *before* the CTE body render; a bare-GraphRel CTE body (no GraphJoins
 wrapper — the only prior `inject_own_table_joins` call site) now
 registers+injects in `plan_builder`'s GraphRel arm (M2/M4 shapes);
 `get_denormalized_node_id_reference`/`get_property_from_viewscan` gained
 CartesianProduct arms (M3 two-MATCH shapes). A live-CH sweep of the new shapes
 surfaced a separate pre-existing defect fixed here: standalone foreign-embedded
 nodes (`node.table` ≠ edge table, e.g. `Person`→`people`) keyed `id_column` and
 property lookups to the edge-embedded position maps (`mgr_id`) — their ViewScan
 now carries the node's OWN `property_mapping` (`people.pid`) and the
 analyzer/render lookup priority prefers it over the position maps (same-table
 denorm nodes with empty `property_mappings` — zeek/`denormalized_flights` —
 unchanged, byte-identical corpus goldens). Locked by
 `issue_1006_own_table_property_tests` now 22 cases; ratchet baseline
 regenerated for the 2 real token decreases in `properties_builder.rs`; M1/M2/M3/M4
 live-verified on ClickHouse.** Since
the 07-19 reconcile this lane shipped ~24 fixes (all live- or SQL-gen-verified,
newest first): **#1540 (`randomUUID()` had no function-registry entry — the
Cypher UUID function rendered verbatim, invalid SQL on both dialects (CH
generator `generateUUIDv4()`, Spark `uuid()`). Registry entry added next to
`rand()`→`randCanonical()` (#966): arity 0, no arg transform, case-insensitive
lookup; unit test red→green + corpus read-seam probe verified both dialect
spellings (probe local-only, reverted before commit; the drawn-value
`DRAWN_SQL` spellings deliberately deferred to #1539's `DRAWN_VALUES.md` to
avoid conflict))**, **#1038 (asymmetric denorm self-loop node-property key sets — a
property present in only one of `from_node_properties`/`to_node_properties` on a
self-loop denorm node had no opposite-role canonical key, so the swap-branch
re-key silently resolved it to empty on reverse rows, the same silent-empty class
#1027 fixed for the symmetric case. The `validate_denormalized_nodes` validator
rejected only an entirely-missing direction, not an asymmetric key SET; it now
compares the two role maps' key sets for a self-loop denorm node and fails loud at
schema-load naming the offending properties, per ground rule #1. Schema-load only,
no SQL-emitting code — ratchet-neutral, 0 golden churn. Full-repo sweep found ONE
asymmetric self-loop schema (`ontime_denormalized_mismatched.yaml`, `state`
only on the dest role) — live-proven silently-wrong (undirected renders
`a.state` from `DestState` in both arms), now correctly rejected + relabeled a
negative fixture; the one other asymmetric node (`zeek_merged.yaml` Domain) is a
distinct-label `IP → Domain` edge the self-loop-only guard correctly ignores.
Locked by `test_denormalized_selfloop_asymmetric_property_keys_rejected_1038` +
`_symmetric_property_keys_ok_1038` + `test_ontime_mismatched_example_selfloop_rejected_1038`
(real on-disk fixture). The #1006 UNION-arm/schema_filter follow-ups
#1036/#1037 remain unreachable-without-a-new-fixture, correctly design-cycle)**,
**#1053 (numeric aggregate over a pattern comprehension folded
over the constant `1` — `min([(u)-[:R]->(f:User) | f.user_id])` rendered
`MIN(1)` instead of `MIN(target_prop)`, a data-independent silent-wrong result;
the sibling `collect` arm already used `target_prop`, the 4 numeric arms did not.
Fix mirrors that arm, gated on `target_join_info.is_some()`; ANSI-standard aggs,
byte-identical across CH/DBX, ratchet-neutral; 0 corpus churn, 10 new goldens.
Live: `min` `2` over `{2,3}` vs buggy `1`. Two documented residuals filed on
#1053, NOT closed: unlabeled-target `(f)` keeps `MIN(1)` (per-branch label
inference, #989/#927 territory) and empty-set `min`/`max`/`avg`→`0` not `null`
(dialect-coupled `join_use_nulls=0` — needs dialect-aware LEFT-JOIN null
handling))**,
**#1006 (flat mixed-access own-table property, above)**,
**#523 (partial-ref undirected 2-hop golden flake, reported
2026-07-10 — root-caused as already-eliminated by the #480/#481 HashMap-order
fixes + `normalize()` counter anonymization; verified byte-stable across 40
fresh-process renders and 45 isolated test runs; locked by
`partial_ref_undirected_2hop_render_is_deterministic_523`)**,
**#581 (agg-arg NULL-padding validity check matched columns by
unqualified name — a node column sharing a name with an unrelated branch table's
column was deemed valid on every branch; `table_valid_columns` now also keys
columns by render alias and `agg_arg_col_valid_for_branch` checks the
alias-qualified set with a flat-union fallback, so the check can only tighten a
false positive, never introduce a false-negative; 0 corpus churn)**,
**#788 (multi-type VLP aggregate ORDER-BY-on-endpoint →
`__order_col_0` Code 47: `build_outer_aggregate_select`'s expr→alias rewrite map
now excludes `__order_col_*` items exactly as `build_aliased_group_by` already
does — the injected ORDER BY helper column could otherwise hijack an aggregate
argument's rewrite to a column the inner UNION drops)**,
**#716 (multi-type VLP non-id endpoint property → native CTE column,
#787)**, #580 (multi-type VLP endpoint id, #715), #606 denorm + fk-edge
VLP relationship-uniqueness variants (#709/#712), #705 (shared EXISTS predicate
rewriter, #707), #640 shapes 1 & 3 (#694/#704), #642 (VLP multi-sub-CTE union
collision, #698), #672 part 2 (#696), #678 (#692), #636 (#674), #683 r1 (#685),
#659 (#682), #641 (#680), #620 (#677, closed via #700), #635 (#675, not-a-bug),
#646 (#671), #648 (#670), #649 (#669), #595 (closed via #702), #647 (#652).
Every remaining open issue is either **design-cycle-sized** (#604/#627/#643/
#673/#628, #640 shapes 2/4/5, #683 residual-2) or in the **reverse-mapping / systemic class** owned by P-4
(#592/#613/#615). **#583 (single-hop undirected OPTIONAL spurious NULL) is now
CLOSED** across all four schema layouts — denorm #1029 / standard #1039 / poly
#1043 / composite #1045, all on one doubled-edge mechanism. **#1046 (#583
follow-up: BARE-disconnected multi-clause undirected OPTIONAL) is now FIXED**:
two independent `MATCH` clauses with no shared variable + an undirected OPTIONAL
whose anchor is the pre-bound variable put the anchor's `CartesianProduct`
binding subtree on the OPTIONAL hop's `left` (near) or `right` (far) endpoint — a
THIRD plan shape the #583 standard gate (both-endpoints-bare-`GraphNode`)
rejected, so it fell back to the legacy two-arm split (spurious `(anchor, NULL)` +
phantom `(NULL, neighbor)`; on `social_benchmark` a hard ClickHouse Code 179
re-declared-alias crash). Fix loosens `undirected_standard_single_hop_optional_core`'s
endpoint gate to accept a `CartesianProduct` on EITHER side (a nested `GraphRel`
is still a genuine chain → #589 loud gate); the render swap seam already walked
both cartesian branches. Scoped to a SINGLE hop — when a second optional hop is
chained over the same cartesian spine the normalize pass bails on the whole tree
(`has_cartesian_optional_nested_undirected_edge` guard), leaving that chained-
disconnected shape (which slips past #589's shared-node detector) a documented
pre-existing residual rather than a #1046 partial-double. Byte-additive (corpus
sweep 0 churn; only the buggy single-hop shapes move), live-verified on `social`
(correct 2 rows vs base Code 179), locked by 4 goldens
(`standard_bare_disconnected_undirected_optional_{doubled,far_anchor_doubled,composite_edge_doubled}_1046`
+ `..._chained_undirected_optional_not_doubled_1046`).
**#504 (coupled OPTIONAL collapse) triaged as design-cycle,
NOT a P-1 pick**: root cause is an array-valued `node_id` never ARRAY-JOIN-flattened
(not CoupledSameRow — scalar coupled OPTIONAL renders a correct LEFT JOIN), which
prior work (`f741fcb1`) already concluded "needs a schema-level array flag + ARRAY
JOIN wiring — out of scope for a bounded fix"; array-ness isn't knowable at plan
time (no column types in schema, no sql_only introspection), so even a loud gate
needs the same infra. #606 remaining variants (weighted=not-a-bug, mixed/hetero-poly/
multi-type-uniqueness) all need purpose-built cyclic fixtures = design-cycle-sized.
See memory `p1-lane-remaining-pool-2026-07-26`. Do not force a per-shape patch of the
systemic class (§1.6).

Historical detail (individually-fixable, NOT reverse-mapping class):
~~#647~~ **DONE (#652, `91475be3`)**, #644 (denorm OPTIONAL-VLP anchor
join, loud — **in flight**), ~~#646~~ **DONE (composite self-ref FK-edge; follow-up
#672 part 2 ~~non-self-ref composite from_id/to_id malformed~~ DONE (#696,
`03d61403`); ~~#672 part 1 loud order/arity guard~~ DONE (#1009, `b8b47cf1` —
same-name-set/different-order composite FK-edge zip → loud; ~~Traditional-strategy
gap~~ DONE #1010, `4e05753b` — guard extended to Traditional composite pairings))**, ~~#641~~
**DONE (#680, `fe6de435` — #589 gate holes: swallowed-in-UNION + orientation-asymmetric,
both silent→loud)**, #640 (EXISTS beyond single-hop — ~~shape 1 undirected~~
**DONE (#694, `2fdf98f8`)** + ~~shape 3 both-endpoints-outer~~ **DONE (#704,
`90d5697b` — both-outer correlated subquery + `map_exists_outer_predicate`;
follow-up #705 shared exhaustive rewriter); shapes 2/4/5 (multi-hop/composite/denorm)
remain**),
#636 (4-way shared-anchor),
~~#635~~ **DONE (#675 — not-a-bug: coupled rel-var VLP WHERE-filter already
correct; +3 regression goldens; dangling `RETURN r`/`count(r)` shapes are
schema-agnostic #620)**, ~~#620 id-projection~~ **DONE (#677, `079571fc` — VLP
WITH-item endpoint id-property → `start_id`/`end_id`; corrected a silently-broken
directed-VLP golden; FK-edge/denorm/closed-VLP residue split to #678; the broader
#620 residual family verified-fixed + locked #700, issue closed)**,
~~#678~~ **DONE (#692, `3e6d6078` — denorm VLP `WITH a.code` → `start_id`/`end_id`;
`DenormalizedCteStrategy` was the sole strategy hardcoding id `cypher_property`
to `"id"` vs the shared `build_vlp_column_metadata`'s real logical name;
composite + multi-label-table guards keep loud; FK-edge/closed variants already
render correctly on main via #677)**,
~~#659~~ **DONE (#682, `2a2d900f` — VLP `count(<endpoint>)` id → `start_id`/`end_id`
via miss-fallback only; zeek #545/#558/#559 byte-identical; also fixed standard-schema
+ zeek `count(b)` variants; residuals → #683)**, ~~#648~~
**DONE (untyped count(r) multi-type)**, ~~#649~~ **DONE (leading UNWIND before
MATCH)**. Prefer
silent-wrong over loud-error fixes. Rule §1.6 applies: if root cause lands in
the reverse-mapping class, gate loud + document, move on.

### P-2 — P1.2: the five WITH functions  ☑ (done — `refactor/p12-five-with-fns`)
`REFACTORING_SAFETY_PLAN.md` §4.2. Delivered: the missing P1.1 `walk()` /
`any_node()` / `find_map_node()` API on `LogicalPlan` (pre-order, `ControlFlow`
early-exit + `Descend::Yes/Skip` prune, iterative so deep plans can't overflow);
a synthetic-plan characterization matrix locking the five walkers' current
answers; the decision (documented) that the plan's hypothesized load-bearing
divergence was already closed by `3a3af0bf` so unify is pure consolidation, not
a behavior change; unification of the D4 existence twins onto one `any_node()`
impl and the D5 UNWIND collectors onto one core with an explicit
`cross_with_barrier: bool`; write variants handled throughout. Corpus + goldens
byte-identical; `render_plan/AGENTS.md` §6 and CLAUDE.md rule 5 rewritten to
"walk() is exhaustive; barriers are explicit". This unblocks P-4 (together with
P-3). Latent finding filed in-report: `has_with_clause_in_graph_rel` is
duplicated (utils + helpers) with a DIFFERENT semantic — a future consolidation
candidate, not touched here (§8.3 no-drive-by).

### P-3 — Phase 2 module moves (P2.1 → P2.6, in order)  ☑ (P2.1–P2.6 + P2.7 D1 done; D6/D8 already resolved; P2.10 import hygiene + dead_code tail COMPLETE — no module-level allow(dead_code) remains under src/render_plan/) · ☑ Phase-4 §7.1 `build_chained` decomposition **DONE / CLOSED** (43 PRs #740–#785; tail + main-loop + inner render-loop decomposed AND every over-budget extracted helper sub-decomposed under ~500 ln; `replace_v2` 1070 → 212 ln; `build_chained` itself 5478 → 850 ln is the SOLE remaining >500-ln fn in with_to_cte/mod.rs — its irreducible accumulator frame, exit criterion met, the ~19-param whole-loop lift explicitly declined — see §4 + REFACTORING_SAFETY_PLAN §7.1)
The dead-code sweep shrank plan_builder_utils.rs to ~14.5K lines. §5.1 moves are
now underway. Pure groups first (vlp_rewrite →
pattern_comprehension_sql → clause_extractors → plan_predicates →
cte_rewrite → with_to_cte), one move per PR, no logic edits, `pub(crate)`
re-exports during transition. D-cluster dedups (D1/D2/D3/D6/D8 remainder)
ride with their §5.1 home module per the plan. **P2.1 (vlp_rewrite move) merged
(#657)** — VLP expr-rewriting group extracted to `render_plan/vlp_rewrite.rs`,
byte-identical, D3 dedup deferred (follow-up). **P2.2 (pattern_comprehension_sql
move) MERGED (#660, `3776d0a9`)** — the pattern-comprehension SQL string-emitting
group (31 fns, `render_plan/pattern_comprehension_sql.rs`, 2,629 lines) extracted
verbatim, `pub(crate)` re-exports, byte-identical goldens + corpus, ratchet
net-zero; D7-rest deferred. **P2.3 (clause_extractors move) delivered** — the
pure clause extractors that remained (`extract_having/order_by/limit/skip` +
`extract_sorted_properties`) extracted to `render_plan/clause_extractors.rs`,
`pub(crate)` re-exports, byte-identical goldens + corpus, ratchet net-zero. NOTE:
the original §5.1 group also named `extract_filters/from/group_by/distinct`, but
those had already migrated to `filter_builder.rs`/`group_by_builder.rs` via
incremental work, so P2.3's real scope was the 5-function remainder. **P2.4
(plan_predicates move) delivered** — the WITH-detection predicate group
(`has_with_clause_in_tree`/`has_with_clause_in_graph_rel`/`plan_contains_with_clause`)
extracted to `render_plan/plan_predicates.rs`, `pub(crate)` re-exports,
byte-identical goldens + corpus, ratchet net-zero. Scoped down from §5.1's
premise: the private fresh-scan/with-exported alias walkers named there are
coupled to P2.5's cte_rewrite fns, so they ride with P2.5 (§8.3 no-drive-by); the
`plan_builder_helpers` `has_with_clause_in_graph_rel` D-cluster copy stays
untouched. **P2.5 (cte_rewrite move) in progress — sub-slice A delivered**: the
CTE-expression-rewriting cluster (`rewrite_operator_application_for_cte`/`_join`
+ `rewrite_render_expr_for_cte_simple`/`_operand`) extracted to
`render_plan/cte_rewrite.rs`, `pub(crate)` re-exports, byte-identical (one
`fn`→`pub(crate) fn` visibility widening for the re-export), ratchet net-zero.
P2.5 is being sub-sliced because its §5.1 home is ~13 fns across 3 scattered
bands (much larger/entangled than P2.1–P2.4); **sub-slice B delivered**: the
CTE-name remap pair (`remap_cte_names_in_expr`/`_in_render_plan`) extracted to the
same `cte_rewrite.rs`, byte-identical, ratchet net-zero. **Sub-slice C delivered**:
the join-condition rewrite group (`collect_with_cte_table_aliases`,
`strip_table_alias_from_resolved`, `rewrite_join_conditions_for_cte_aliases`)
extracted to the same module, byte-identical (three `fn`→`pub(crate) fn`
widenings), ratchet net-zero. **Sub-slice D delivered**: the LogicalPlan-level
CTE-ref rewriters (`rewrite_logical_expr_cte_refs`, `update_graph_joins_cte_refs`,
and the 3 alias walkers deferred from P2.4) extracted to a new
`render_plan/cte_graph_joins_rewrite.rs` (the LogicalPlan companion to
`cte_rewrite.rs`), fully byte-identical (no visibility changes needed), ratchet
net-zero. Remaining P2.5: **D2 dedup only**. **D2 dedup delivered**: the
four-function CTE property-rewriter family collapsed to one operator core +
`rewrite_render_expr_for_cte` + a `CteAliasPolicy` (`Keep`/`Rewrite`) enum,
byte-identical (corpus + goldens unchanged) as a behavior-preserving dedup — the
double-encoding guard still fires only under `Rewrite`; the plan's universal-guard
idea is left as an open transition-assert follow-up (would change `Keep`
semantics). **P2.5 COMPLETE.** **P2.6 with_to_cte COMPLETE** — the "entangled
core" (the two giant WITH→CTE builders + orbit) moved verbatim into a new
`render_plan/with_to_cte/mod.rs` across four byte-identical sub-slice PRs: (1) the
#529 property guards, (2) `replace_with_clause_with_cte_reference_v2`, (3) the
WITH-discovery/pruning cluster, (4) `build_chained_with_match_cte_plan` (~5,478
lines) + its `WithBarrierScope`/`CteNameAllocator` orbit structs + widening the 24
private helpers it calls back into. Kept in a single `mod.rs` (at `render_plan`
depth) so the moved bodies' `super::…` paths stay byte-identical — a sub-file split
is a Phase-4 logic edit, not a move. `plan_builder_utils.rs` 13,339 → 4,874 lines.
**Next: P2.7 (D1 `with_clause_key` dedup)** or Phase-4 decomposition of the moved
giants (§7.1).

**P2.7 D1 done**: the three near-duplicate WITH-key helpers that P2.6 co-located
in `render_plan/with_to_cte/mod.rs` collapsed to one canonical `with_clause_key()`
in `src/utils/with_clause_key.rs` (next to `cte_naming`, per §5.2). The D1 "verbatim
triplicate" premise was half-wrong: two were byte-identical simple copies, but
`generate_with_key_from_with_clause` carried an extra item-extraction fallback and
was the version `find_all_with_clauses_grouped` relied on. Unified on that rich
variant; `corpus_sweep` + `sql_golden` byte-identical (529 tests), ratchet net-zero,
`with_to_cte/mod.rs` shed 148 lines (also deleted the now-orphaned nested
`extract_with_alias`, whose logic moved into the util). **Next: P2.8 (D6) / P2.9
(D8)** or Phase-4 decomposition of the moved giants (§7.1).

### P-4 — Phase 4 §7.2: forward resolution through CTE scope  ◐ (F0+F1+F1b/#602+#662+F2a+F3+F4+F6-partial done; **no bounded byte-identical slice remains** — F2b-fold/F2c/F5 are design-cycle/blocked/deferred, taken only when a bug forces them)
**Concrete staged plan written: `docs/design/FORWARD_RESOLUTION_PLAN.md`.** It
supersedes the stale `render_plan/AGENTS.md` §10 premise: the `reverse_mapping`
field §10 says to delete was already removed in #115 (Feb 2026); the debt forked
into three overlapping resolution mechanisms, with **#592** (VariableRegistry
`define_*` drops `property_mapping`; `set_property_mapping` has zero callers) as
the systemic root. The architectural fix for the open-issue residue: #592, #595,
#602, #613, #643, and the #583 render rework. Slices **F0–F6**. **F0 merged**
(#661, thread `property_mapping` + transition-assert). **F1 merged** — made the
render-site forward registry (M1) authoritative and deleted the legacy M2
render-site fallback, byte-identical. F1's key discovery (banked in the plan's
F1-outcome note): the load-bearing render-site path was M2 resolving **scalar /
composite CTE exports** (empty `property_mapping` → both M1 and M3 returned
`Unresolved`, so F0's assert never covered them); fixed with a registry identity
self-map + a `sql_alias == table_alias.0` guard that reproduces M2's FROM-alias
keying and closes the #593 cross-arm leak. **F1 is byte-identical (a
consolidation), NOT the intentional-diff slice** — the #595/#602/#613/#643
user-visible fixes are re-scoped to **F1b** (the M3-path hunt) + Phase C
(opaque strings). **F1b/#602 done** — post-WITH MATCH continuation joined on the
wrong column across a second passthrough WITH barrier (the node label was dropped,
so the `.id` operand mis-resolved to the edge `to_id`, #616-class Code 47); fixed by
carrying the node label forward across barriers (`WithBarrierScope::carried_labels`),
a forward-data thread, +3 regression goldens, corpus byte-identical. **F2a done** —
deleted the M2 legacy mechanism (`cte_property_mappings` task-local field + its
populators + 3 consumers), byte-identical (2,156 tests), de-risked by a stub-probe
experiment that proved M2 fully covered by the forward path. **F3 merged**
(PatternCount carry-pattern) and **F4 merged** (ExistsSubquery carry-subplan) —
both Phase-C de-opaque slices, byte-identical (C1 carry + validated cache), so a
later rewriter can recurse into the pattern/subplan. **#602 follow-up #662 done**
(#663, `17be0351` — carry the node label under the *source* alias so a
rename-at-barrier resolves; the #602 carry was keyed only by published name).
**#595 closed** (#702, verified-fixed as collateral of #587 + carry-id-across-
barrier). **F6-partial done** (#791 — deleted the now-dead `set_property_mapping`;
corrected the stale §1.1/§1.2 docs). **Next: nothing byte-identical remains.**
F2b's assert-half is already satisfied by F0; its fold/delete-M3 half is a
**design cycle** (arm-safe M1 + drop the containment guard → shifts #593-class
output), taken only when a #593-class bug forces it — not a refactor slice. F2c
is blocked (dual-name projection is load-bearing), F5 deferred (needs #583). The
remaining **F1b** residue (#613→F3 machinery in place, #643 planner-topology) is
bug-driven, not lane work. Per-shape patching of this class stays forbidden
(§1.6). Remaining Phase-1 pass migrations (P1.4+) and Phase-3 §6.2 slices are
fill-in work alongside, not blockers.

### P-4b — WITH export contract (identity / join-key columns)  ◐ → superseded by P-4c (S0 #1284, S1 #1285, S2 #1288, S4 merged; S3/S5/S6 not started: P-4c's bound plan makes the CTE column list the scope itself)
**Plan: `docs/design/WITH_EXPORT_CONTRACT.md`.** A 2026-10-05 audit of the WITH bug
family (about 100 closed and 11 open issues; 67 of 116 WITH-fix PRs touched
`with_to_cte` or `plan_builder_utils`) found three structural roots: (A) no single
contract for which columns a WITH CTE exports, so nine readers guess a carried
node's identity column from five naming conventions, including a hard-coded
`{alias}_user_id` fallback; (B) the post-WITH scope is joined blind and then
repaired by render heuristics; (C) the union-body arm-0 vs `union.input`
asymmetry. This entry sequences **A**, the prerequisite for B. P-4 covers
property resolution; this covers identity and join keys.
Slices: S1 test-only ratchet (5 frozen invalid CTE-column refs in the corpus) →
S2 contract + transition-assert → S3–S5 move readers onto it (#1189, composite
`c.id`, FK-edge refusals) → S6 FK-side join columns (#1279 residue). Per-shape
patching of guessed CTE columns is discouraged while this is open; route new
fixes through the contract once S2 lands.

### P-4c — Explicit scope: bind names once, lower clause by clause  ◐ (S0 #1313; S0.5 #1315; S1 #1317; S2 #1318; S3 #1319; S4a #1321; S4b #1326; S4c #1327; S5 #1328; S6a #1330; S6b #1332; S6c #1333; S6d #1336; S7a #1337; S7b1 #1338; S7b2 #1339; S7b3a #1340; S7b3b #1341; S7c #1342; S7d #1343; S7e1 #1344; S7e2a #1345; S7e2b #1346; S7e3 #1347; S8a #1349 FK edges; S8b #1350 embedded nodes; S8c #1351 polymorphic edges / label-column nodes; S8d1 #1353 composite-id walks; S9 #1357 subquery expressions; S8d2a #1359 composite shortest paths; S8d2b #1361 composite union walks; S8d2c #1363 composite values / lists (S8 done); S10a #1367 default on; S10b #1369 text-only syntax (S10 done); S11a #1374 path list functions; S11b #1376 count() of lists; S11c #1379 lists of lists; S11d #1382 label(); S11e #1386 id() compared with integers / ORDER BY id(); S11f #1391 UNION ALL columns of different labels; S11g #1394 ordered paging after UNWIND; S11i #1401 shortestPath over one relationship; S11h #1400 edge constraints; S11k #1405 FINAL on joined tables; S11l #1406 id() as a value; S11m #1407 a map's keys; S11n #1408 `ch.*` lambdas; S11j #1404 the ClickHouse cutover (unsupported reads are errors; embedded undeclared props, Neo4j-refused shapes and queries without RETURN error, user 2026-10-11); S12a #1417 UNWIND / embedded nodes on Databricks (1289 lowered there); S12b #1422 lists on Databricks (1294); S12c #1428 graph values on Databricks (1324); S12d #1431 UNION / grouped maps on Databricks (1334); S12e shortestPath and union walks on Databricks (1436 of 1442; allShortestPaths and shortest-path elements stay refused on Spark: no aggregate in a recursive step); S12e #1433; #1427 `RETURN p ORDER BY length(p)` fixed; S13a #1437 embedded SET / REMOVE / DELETE on the bound plan; S13b #1438 CREATE of nodes; S13c #1439 SET / REMOVE … RETURN; S13d #1440 DELETE … RETURN as Neo4j (user 2026-10-12); S12f #1442 allShortestPaths and shortest-path elements on Databricks (1442 of 1442); S11o1 the official LDBC queries in the corpus (found after S11j: 10 not lowered, the LDBC schema's Message matched nothing); S11o2 #1450 union labels (LDBC's Message, user 2026-10-12); S11o3 #1451 a value used as a node; S11o4 #1452 LDBC's Place / Organisation as union labels; S11o5 #1453 node IN list, joins from a bound end, OPTIONAL after grouping WITH; S11o6 IC 1 (list grouping key, collect of lists or NULL) and the Browser's ORDER BY id() (#1455); S11o7 #1456 path IS NULL (IC 13); S11o8 #1457 a collected map read by its keys (IC 7, BI 14); S11o9 #1458 a pattern predicate of a list comprehension's element (IC 10: 34 of the 41 official LDBC queries lower, the 7 others are what legacy cannot either); S14a #1446 the Databricks read cutover (1477 lowered on both dialects); S14b #1459 the embedded write cutover (what the write planner does not plan is "Not supported", CREATE … RETURN and relationship CREATE / DELETE with what to use instead); S14c0 #1460 the corpus goldens lock the bound plan's SQL (they locked the legacy pipeline's), the census asserts 1477; S14c1 #1461 the legacy translate route and its tests (~47k lines, nearly all tests); S14c2 #1462 the legacy write planner (~3k); S14c3 #1463 render composition and the planner together (~146k); S14c5 #1464 the printer, the IR and the query context (~5k); S14c6 #1465 `LogicalPlan` and the types (~4.8k); S14c7 #1466 the entry points (the `id()` AST rewrite) and the docs; S14c8 the walk generator's unreached inputs (~9k; the legacy pipeline is deleted); next: reading a map's value (needs typed per-key values: a later list slice); S11o10 BI 17's time (comma parts joined in pattern order explode: needs join ordering, not a regression))
**Plan: `docs/design/EXPLICIT_SCOPE.md`.** It supersedes the per-shape work
under P-4b roots B and C and the open P-4 slices.

A 2026-10-06 step-back found about 30 of 46 open issues in three families:
OPTIONAL MATCH, attaching a variable-length path to its neighbours, and WITH
scope. They share one cause: no object records which variables are in scope
at a point in the query.
- After planning, all scopes are merged into one map keyed by alias name.
- 11 places look a name up across a scope boundary.
- The parser hard-codes the clause order after a WITH, so
  `WITH a MATCH .. MATCH ..` does not parse.
- Rendering builds one flat FROM/JOIN list, and 48 passes repair it after it
  is built.

The plan adds a stage between parsing and rendering:
- a **binder** that resolves every name once, against an explicit `Scope`
  per clause;
- a **bound relational plan** in which an OPTIONAL MATCH is one operator, a
  path is an ordinary relation, and direction/label alternatives are unions
  local to one element;
- **lowering by fixed per-operator rules**, reusing `PatternSchemaContext`,
  the recursive path CTE generator, property mapping and the dialect emitter.

Filters are placed where their clause puts them, and are pushed down only
under a legality rule.

Prototype: the hand-written lowering of #1235, #1304, #1305, #1306, #1307 and
#1310 matches **Neo4j 5.26** on the same graph in all six cases; the engine is
wrong on all six.

Migration:
- the new path is built alongside the legacy one and is used only for queries
  it fully supports;
- each slice is accepted on rows compared with Neo4j across layouts, never on
  SQL text;
- the legacy read path is deleted once coverage reaches 100%.

Slices: S1 Neo4j oracle + result goldens → S2 clause-list parser → S3 binder
→ S4 MATCH/WITH/RETURN lowering → S5 OPTIONAL unit → S6 paths → S7
UNWIND/UNION/alternatives → S8 layouts → S9 subquery expressions → S10 default
on → S11 legacy deletion.

**Freeze while this is open:** no new allowlist widenings or per-shape repairs
in the legacy composition code (`with_to_cte`, `join_builder`,
`filter_builder`, `cte_extraction` composition, `plan_optimizer` repairs). A
new silently wrong bug in a covered family is made loud in legacy and recorded
as a corpus entry for the slice that will handle it.

### P-4d — Root-cause clusters of the open issues (2026-10-18)  ◐
The 2026-10-18 analysis of the 56 open issues found six clusters whose
issues share one design gap each; each is fixed structurally instead of issue
by issue (user: "go ahead with your plan").
1. **Value types** — SQL columns carry no Cypher type, so values meet in the
   backend's common type (#1358 #1360 #1390 #1393 #1396 #1491 #1482 #1362
   #1430 #1490 #1485 #504 #1436 #1474 #1414). Plan:
   `docs/design/VALUE_TYPES.md` (T1–T5). Column types are read for every
   table where a connection exists, declared `column_types` win, plus a freeze
   option (user, 2026-10-18). T1 (catalog column types): #1503. Done since:
   #1362 (#1637), #1436 (#1647; user 2026-12-29: the first value written sets an undeclared
   property's type, a later value of another type is an error). Open: #1665, writes whose
   value comes from `UNWIND` or `MATCH`.
2. **Element identity** — element ids spelled in Rust and in SQL separately
   (#1334 #1410 #1387 #1383 #1388 #1354; #1409 closed as a duplicate of #1334).
   After cluster 1. I1 comparable types #1517 (#1358 #1390); I2a ids of
   several kinds as texts #1518 (#1393); I3a relationship element ids with
   their edge_id #1520 (#1334); I3b `id(r) = N` #1522 (#1410); I3c unions of edge ids
   of several kinds #1523; I4a scoped id lookup #1524 (#1388); I6 NULL id parts #1525 (#1354);
   I6b escaped composite node element ids; I6c a composite id with a NULL part is a node
   (user 2026-10-24); I6d NULL edge_id parts; I5a `id()` of a composite node; I5b `id()` across labels; next #1528, I4b, then I2b (a tidy).
3. **Expression grammar** — names without backticks, hand-built precedence,
   missing productions (#1489 #1421 #1381 #1398 #1420 #1492 #1413). S1 names #1505, S2 precedence #1507; S3 list predicates #1508, S4 COUNT{} / COLLECT{} + arity #1510 (#1381's last part, reduce() over an empty-list accumulator: #1635). All closed.
4. **Statement front door** — prelude, USE, write dispatch, stack, request
   recording and error classes per entry point (#1371 #1370 #1372 #1447 #1373
   #1500 #1399). S1 statement front end #1504; S3 statement size and stack #1506; S4 request records and Bolt codes #1509.
5. **Lists of nodes in two physical forms** (#1362 #1378 #1380 #1425 #1383
   #1335). Spec: `EXPLICIT_SCOPE.md` S15 (#1632). Done: #1380 (#1640), #1425 (#1636),
   #1383 (#1639), #1335 (#1653), #1362 (#1637). Open: what is left of #1378 (#1640,
   #1671; §4, 2026-12-31).
6. **Walk SQL built as text / Spark recursion limits** (#1402 #1444 #1443
   #1445 #1099). Done: #1402 (#1649), #1443 (#1642), #1445 (#1661); #1444 closed
   earlier. Open: #1099 (flat joins up to two hops in #1658; user 2026-12-29: longer
   ranges stay recursive until measured on a real cluster).
Done first: #1501 (PR #1502, CI tests the tool, client and embedded crates).

### P-5 — Stats-informed SQL generation  ◐ (S1 implemented on branch; S2/S3 open)
New. Today all planning is rules/heuristics; the concrete gap is
`select_anchor()` (`analyzer/graph_join/join_generation.rs:550`) breaking
ties **alphabetically**, and `has_selective_filters()` being a boolean.
Staged (each stage its own design-then-implement, LDBC-benchmarked):
- **S1 — table row-count cache**: ✅ implemented (`feature/stats-planning-s1`):
  `graph_catalog/table_stats.rs` (snapshot + pluggable source + TTL cache,
  `CLICKGRAPH_STATS_TTL_SECS`), attached to the task-local `QueryContext` at
  HTTP/Bolt request entry, consumed by `select_anchor()` as a within-tier
  ascending-row-count rank (alphabetical fallback preserved; unknown/NULL
  counts = stats-less). Config-gated (`CLICKGRAPH_STATS_ENABLED`, default
  off); goldens/corpus stay stats-less + new with-stats golden set
  (`stats_anchor_golden_tests.rs`). Remaining S1 follow-ups: embedded/remote
  library-mode wiring; Databricks source via `DESCRIBE TABLE EXTENDED`
  (`databricks_probe.rs`); LDBC-scale benchmark. Design:
  `docs/design/STATS_PLANNING.md`.
- **S2 — column selectivity**: NDV/min-max (ClickHouse column statistics /
  `system.parts_columns` `uniq`) to rank anchors among filtered candidates
  and pick VLP recursion direction (start BFS from the smaller endpoint
  set — today writing direction decides).
- **S3 — feedback loop**: correlate the already-collected per-query
  `read_rows`/latency (metrics module, slow-query ring) with plan shapes
  to find which heuristics actually cost, BEFORE building more machinery
  (no per-query EXPLAIN ESTIMATE round-trips until S3 says where).
Guardrails: rule §1.7 (ordering only, off by default); goldens stay
stats-less; the with-stats golden set locks the flag-on plan against a
fixed stats fixture.

### P-6 — Backlog (do not start without re-prioritizing here)
- **SQL-IR track — ACTIVE (resumed 2026-07-29).** Phase 1 (migrate Path A's
  remaining hardcoded CH leaves through the dialect layer, one leaf per PR, CH
  byte-identical) is the live lane. Reality vs the stale `SQL_IR_DESIGN.md`
  header ("no code yet"): `FunctionMapper` is already a de-facto `Dialect` trait
  (26 methods), dialect is read at emission time, Databricks output is reachable,
  and a 218-case dual-dialect `sql_ir/` golden net + 1,119-case corpus are
  locked. Method: grep the `.databricks.sql` goldens for leaked CH spellings to
  find the empirically-reached bugs, fix the most-reached leaf first via a
  `common.rs` dialect helper. **Done:** simple-CASE (#811), STARTS/ENDS WITH
  (#813, 6 sites), RegexMatch `match(...)`→`rlike` (#815, 2 sites — helper
  pre-existed; 0 golden leak, latent hardening). **Clean mechanical operator/
  function-name leaves are now EXHAUSTED.** What remains behind Databricks
  golden leaks is NOT mechanical:
  - **Exponentiation (`^`)** — `to_sql_query.rs` (×3) emits infix `^`, which is a
    hard `SYNTAX_ERROR` in ClickHouse itself (CH has no `^` operator; Spark `^`
    is bitwise-XOR not power). BUT `Operator::Exponentiation` is **parser-
    unreachable**: `^`→Exponentiation lives only in `parse_operator_symbols`,
    which is called *only from unit tests* — the live precedence chain
    (`parse_multiplicative_expression`) handles `* / %` only. Latent behind a dead
    parser; a tiny consistency fix (route all 4 sites to `power()`) but zero urgency.
  - **`JSONExtractString` / `toFloat64` / `splitByChar` leaks** (3 corpus
    `.databricks.sql`) are **schema-config, not operator/function arms**: raw CH
    SQL fragments authored directly in schema YAML `property_mappings`
    (`score_float: "toFloat64(score_str)"`, `schemas/test/property_expressions.yaml`)
    and passed to SELECT verbatim, never touching `FunctionMapper`. Translating
    them means parsing arbitrary SQL out of user config — a design question
    (arguably not the engine's job; the schema author targeted a backend), NOT a
    leaf slice. `FunctionMapper` mappings for these already exist and are correctly
    dialect-routed for Cypher-level calls (`name_for` accessor); only the
    config-embedded form leaks.
  Net: Phase-1 leaf work is at its boundary. Further SQL-IR progress needs a
  design decision (schema-expression translation) or Phase 2 (path collapse).
  **Phase-2 path-collapse INVESTIGATION DONE (2026-07-29, `SQL_IR_DESIGN.md` §3.5,
  3-agent parallel terrain map).** Ground truth: the "four drifting paths" are NOT
  co-equal. A=`RenderExpr::to_sql` is canonical + covers all 20 variants; B
  (`plan_builder_helpers`, 1 write-fallback caller, 11/20 variants, `"TRUE"`
  catch-all) is near-dead; D=`LogicalExpr::to_sql` is legacy, reachable only
  transitively via function-arg translation + a dead ViewScan path; C
  (`cte_extraction`, ~8 CTE/filter callers) is the one live second path and its
  separateness is FUNDAMENTAL (runs at CTE-build stage before A's `query_context`
  task-locals exist; its `alias_mapping` p1→start_node rewrite has no equivalent
  in A). Recommended shippable Phase-2 order: (1) retire B — **DONE #822
  (`683fb10c`)**, but NOT the "small warm-up" the plan assumed: B's sole caller
  (write-payload rendering) is GENUINELY LIVE, and B-vs-A diverge on exactly one
  arm — `SET x = a.id` on a RENAMED-node_id schema, where B emitted a broken
  literal `a.id` and A resolves the real column under the executor's schema
  context. So B→A was a latent-bug **fix** (#411 family). Review caught a real
  pre-existing escaping bug in A's `Literal::String` arm (embedded quote nested
  in a concat → unescaped SQL, affects read side too) — fixed at root in the
  same PR, 0 golden churn. **(2) unify the dual `Operator` enums — DONE #818 (`188e4507`)**,
  **(3) collapse D→A — DONE #820 (`refactor/retire-path-d`) but as a DELETION,
  not a collapse: a reachability audit (2-agent corroborated) found Path D is
  ENTIRELY DEAD in production (two separate `ToSql` traits — prod uses Path A's
  `render_plan::ToSql`→String; Path D's `to_sql.rs::ToSql`→Result is a closed
  test-only cluster). Deleted `to_sql.rs`+`view_query.rs`+`view_scan.rs`+
  `translate_scalar_function`/`translate_duration_function`+16 tests, −1170 lines;
  ported the FINAL-gating test to the live path + added `fn_datetime_epoch_millis`
  golden to preserve/close coverage; 0 churn.** (4) C full-collapse is a separate
  DESIGN CYCLE (stage/timing constraint), NOT a mechanical step — **written up in
  `docs/design/PATH_C_COLLAPSE.md`** (two viable options — thread an optional
  alias-mapping arg into the shared printer [lower-risk, recommended] vs
  install an alias overlay over A's variable-registry seam at CTE-build [fully
  deletes the param but needs new plumbing, not the one-call `set_cte_alias_scope`
  — that setter only drives IN-subquery FROM generation, not property qualifiers];
  the byte-identity spike gate; the
  34-call-site batching plan; trigger conditions = a Path-C Databricks bug or a
  third dialect). Its drift items (backtick-vs-doublequote quoting,
  latent-unreached hardcoded `POWER`/`arrayFold`/map/CASE arms — verified 0
  Databricks golden leak) can be reconciled as small independent correctness
  slices without full collapse. **`arrayFold`/ReduceExpr routed DONE 2026-08-01
  (#842)** — Path C's ReduceExpr now goes through `common::reduce_fold_sql` (Spark
  `aggregate`), byte-identical CH, 0 golden churn (corpus-unreached via CTE-build).
  **First quoting slice DONE
  (2026-07-30): `quote_identifier` routed through the dialect layer** — Path C's
  `common.rs::quote_identifier` hard-coded backticks for BOTH dialects, so on CH a
  single query emitted both `` t2.`id.orig_h` `` (CTE body, Path C) and
  `t1."id.orig_h"` (SELECT, Path A) for the same physical column. Now special-char
  identifiers route through `FunctionMapper::quote_alias` (CH `"x"` / Spark
  `` `x` ``); `json_builder.rs::quote_column_name` delegates too (`quote_json_key`
  untouched — its backticks are a load-bearing JSON key). The one empirically-
  reachable Path C drift item (23 backtick special-cols in committed CH goldens);
  churn 2 CH goldens, 0 DBX. The hardcoded-arm + InSubquery-placeholder items stay
  latent (verified 0 corpus leak / join-planner-consumed before C renders).
  **Follow-up filed as a note:** `multi_type_vlp_joins.rs` emits
  `toString(n2.id.orig_h)` — an UNquoted dotted column (CH parse error), pre-existing.
  Phase 3 (structural idioms) / 4 (Raw shrink) stay deferred behind Phase 2.
- Phase 3 §6.2/§6.3: **COMPLETE** (slices 3/4/2 resolved 2026-07-28,
  #793/#795/#796; `pattern_schema.rs` dead_code audit done #799). No Phase-3
  items remain.
- Composite-id emission: #604/#713 **DONE** (2026-07-28, #800–#804). Remaining
  composite-id follow-ups are bug-driven / design-cycle: ~~#802 (FK-edge
  exact-bound dup-alias Code 179)~~ **DONE 2026-07-29 (#810)**, #627 (composed/
  adjacent VLP CTE per-column exposure), #672 part-1 (wrong-order silent zip).
- #411 (generic `.id`) — only after P-4, per the plan.
- Denorm foreign-edge union-dimension design (perf-staged, memory notes).
- DeltaGraph live-workspace validation items (`GA_READINESS.md`).
- **VLP edge-identity & uniqueness unification — #887**  ◐ (Phase 0 #890, Phase 1 slices 1 #893 + 2 #1032 + 3 #1033 + 4 #1034 + 5 #1049, Phase 2 #1035, Phase 2b #1040, **behavior cluster COMPLETE: #806 + #628 + #710 + #808/#606 + #978/#980 fixed**; **Phase 1–2 predicate fold COMPLETE (#1049)** — only the flat-pairwise-guard tail remains, deferred by design)
  (`docs/design/VLP_EDGE_IDENTITY_UNIFICATION.md`). Bug-driven refactor of the
  VLP relationship-uniqueness axis: one canonical `EdgeUniquenessPolicy`
  (`PatternSchemaContext`-derived, rule-#7 clean) replaces ~14 inline sites / 3
  inconsistent edge-vs-node copies / 6 edge-identity spellings. Retires the
  self-spawning residual chain #606/#628/#710/#806/#808. **Phase 0 SHIPPED
  (#890, `1c3bce85`)**: deleted the test-only `CteStrategy` dispatch cluster (the
  5 `analyze_pattern` strategies were corpus-unreachable — sole caller inside
  `#[cfg(test)]`), −2290 lines, byte-identical corpus sweep, APPROVE-0.
  **Phase 3 (#806) SHIPPED**: flat exact-bound pairwise guard now spells edge
  identity with the schema `edge_id` (composite-aware, #617-orientation-correct),
  matching the recursive path — parallel edges no longer collapse. 26 goldens
  regenerated (guard line only), live-verified no regression + fix confirmed on a
  parallel-edge fixture; adversarial review APPROVE-0.
  **Phase 4 (#628) SHIPPED**: closed `*0..N` (`(a)-[*0..N]->(a)`) — was a loud
  `UnsupportedFeature` — now counts real cycles via edge-uniqueness (zero-hop base
  seeds empty `path_edges`), live-verified against the trail oracle; OPEN `*0..N`
  byte-unchanged.
  **Phase 5 (#710) SHIPPED (PR #905, `1d6c445b`)**: the DENORMALIZED VLP strategy
  (`DenormalizedCteStrategy::edge_tuple`) now consults the schema `edge_id`
  (resolved once via `resolve_edge_id`, spelled like `build_edge_tuple_recursive`:
  Composite→tuple / Single→scalar / None→byte-identical `(from,to)` fallback), so
  parallel denorm edges keyed by e.g. `flight_id` no longer collapse into one
  `(from,to)` tuple and under-count trails. 78 goldens regenerated (72 corpus + 6
  SQL-IR snapshot), every changed line an edge-identity line (`path_nodes`/joins
  byte-identical); live-verified length-3 parallel-edge trail = buggy 0 vs fixed 2
  (oracle 2), end-to-end through `cg`. Ratchet-clean (`edge_id` not a tracked
  token); adversarial review APPROVE-2.
  **#808 = #606 FIXED (PR #909)**: the mixed-access VLP arm
  (`generate_mixed_{base,recursive}_case`, `new_mixed`) was proven **reachable**
  (not dead) via a foreign-embedded self-loop with a one-sided role map — the
  earlier "mixed ⊥ transitive" assumption was refuted. It emitted NODE-uniqueness
  (`path_nodes`, no `path_edges`), the last reachable node-unique-where-edge-unique
  site, silently dropping node-revisiting paths. Fix: seed/extend `path_edges` +
  switch the cycle check to `emit_edge_cycle_check` gated by `uses_edge_uniqueness`,
  matching every sibling arm. New schema `schemas/test/foreign_selfloop.yaml` +
  2 corpus entries lock it (4 new goldens, ZERO existing-golden churn — the arm
  was corpus-empty). Live-verified: `*2..3` over a 3-cycle = buggy 3 vs fixed 6
  (oracle 6). Ratchet-clean. **This closes the covered-bug cluster** — #606, #628,
  #710, #806, #808 all fixed.
  Remaining #887:
  Phase 1–2 (`EdgeUniquenessPolicy` + transition-assert + switch, byte-identical
  design-cycle refactor). Phase 1 slice 2 (#1032) SHIPPED: shared
  `spell_edge_identity` tuple helper (in `variable_length_cte.rs`) — the
  recursive generator's `build_edge_tuple_recursive` and the denormalized
  strategy's `edge_tuple` (cte_manager) now spell the one-hop edge identity
  through ONE function (6 → 5 → 4 spellings; #617 doubled-edge orientation via
  `map_col` closure, denorm passes identity). Byte-identical: zero corpus/golden
  churn, full suite + ratchet green.
  Phase 1 slice 3 (#1033) SHIPPED: extracted `spell_tuple_parts` — the
  `tuple(e1, …)` wrapper — as the shared core of the `Composite`/`None` arms of
  `spell_edge_identity` AND of `build_fk_edge_tuple` (FK-edge node pair keeps
  its per-shape `quote_identifier` qualification + comma-separated composite
  parse). Byte-identical (the old None-arm `format!("{}({}.{}, {}.{})", …)` is
  exactly the two-part join of the new wrapper; FK's `parts.join(", ")` is the
  wrapper verbatim): zero golden churn, full suite + ratchet green.
  4 spellings → 3. Explicitly NOT this cluster:
  #643/#840/#627/#683 (different subsystems). Adjacent bugs found during Phase 3/4/5
  and filed separately (NOT folded in): flat exact-bound polymorphic VLP drops the
  `interaction_type` discriminator (#897), an OPTIONAL-MATCH closed-VLP projection
  bug (`vt0.<prop>`, #899), FK-edge self-ref VLP degenerate recursive join (#902),
  and the mixed-arm denormalized-start-node non-id-property projection gap (#908,
  surfaced while adding #808 coverage).
  **Phase 2b (denorm closed `*0..N`, PR #1040)**
  COMPLETE 2026-08-07: the #978/#980 fail-louds are lifted. The denorm strategy
  was still NODE-unique for closed zero-hop patterns (`uses_edge_uniqueness`
  required `min_hops >= 1`), so `(a)-[:FLIGHT*0..]->(a)` silently dropped every
  real cycle (only zero-length self rows survived). Fix mirrors the standard
  #628: closed zero-hop (`is_closed_pattern`, alias equality) is now edge-unique,
  with the zero-hop base seeding an empty `path_edges`. Live verification exposed
  a LATENT SHARED BUG: a bare `[]` = ClickHouse `Array(Nothing)` and the
  recursive engine REJECTS it against the recursive arm's `Array(Tuple(...))`
  (CANNOT_CONVERT_TYPE — the old "bottom type unifies" premise is false for
  recursive-CTE column unification); the standard #628 path had the same latent
  defect (never live-hit: users/follows were empty). Both zero-hop bases now seed
  a TYPED-empty array via `typed_empty_edges_seed` (`variable_length_cte.rs`): a
  scalar subquery `(SELECT arraySlice([tuple(__seed_edge.f1, …)], 1, 0) FROM
  <edge source> AS __seed_edge LIMIT 1)` pulled from the edge table, dialect-
  routed (CH `arraySlice`/`tuple`/`[…]`, Spark `slice`/`struct`/`array(…)`) — the
  one way to know the real element type at render time (schema has no
  edge-id dtypes). Denorm live: `*1..` = 12, `*0..` = 17 (LAX 5, others 3) —
  exact hand-oracle match; standard live (3-cycle fixture, then reverted):
  `*1..` = 3, `*0..` = 6 — exact oracle match. Corpus: 2 renamed entries +
  4 regenerated goldens; +4 goldens churned (628 + optional self-ref); full
  suite (2354) + ratchet green.

## 3. Capacity split (guideline)

With ~4 concurrent agent lanes: 1× P-0 until green (then it folds into a
standing nightly-triage duty), 1× P-1 standing, 1–2× P-2/P-3 (then P-4
after P-2 merges), 1× P-5 S1. Re-balance here, in writing, not ad hoc.

## 4. Decisions (newest first)

Only the user's decisions that steer later work go here, and open work goes in
§2. What merged is in `CHANGELOG.md` and the GitHub release notes (user
2026-12-31: no merge log). The entries up to that date are the old merge log.

- 2026-12-31: **Starting with many saved schemas, and several servers on one registry, both opt-in** (by hari2353; spec `BOOT_REPLAY_BACKGROUND.md`, #1673 merged `843e9c1a`). #1674 (merged `ca138c4b`): with `CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND=true` the server listens first and restores the schemas after (281 schemas took about 280 s, and Kubernetes killed the pod); `/ready` answers 503 until done. Our commit ends the restore state when the restore task panics, which left `/ready` at 503 for good. #1675 (merged `9d34a612`): `/ready` also pings ClickHouse; our commit leaves Databricks out, where the ping would keep a paid warehouse running. #1677 (merged `2e83d960`): `CLICKGRAPH_SCHEMA_REFRESH_SECS` re-reads the shared registry. Our commit fixes two losses: a schema registered during a refresh vanished until the next one (16 of 296, now 0 of 265), and an overwrite could lose to an older row from a server whose clock runs ahead while reporting success. Open: Bolt and `POST /query/sql` answer "schema not found" during a restore, the Helm chart's readiness probe is still `/health`, and a registry above the replay row or byte budget does not converge.
- 2026-12-31: **`chdb-rust` from a fork until upstream releases** (#1672 by hari2353, closes #1098, merged `4666444b`). Its build script downloads with `ureq`, which removes reqwest 0.11 and its advisories; a git dependency pinned to one commit, nothing copied into this repo (user 2026-12-31). Drop it when chdb-io/chdb-rust#81 is released.
- 2026-12-31: **Flaky unit test** (#1684, merged `75756f30`): the host-segment tests shared one record of the SQL they ran, so two at once could clear each other's (2 of 24 full runs failed; 0 of 100 after).
- 2026-12-31: **Decisions (user)**: the database does the heavy lifting; ClickGraph computes in its own memory only where that helps, and that memory does not grow with the graph. #1680 (connected components and label propagation over a graph copied into the server) is declined as designed; Dijkstra's one-time load of a relationship query that cannot be filtered stays, capped at 2M edges. #1678 (a procedure of our own for vector, text and graph search together) is declined in favour of a `CALL` of the existing searches followed by `MATCH`. Filed: #1682 (Dijkstra with fractional weights, properties after the search), #1683 (searches ignore a schema's `filter:`; PR #1685). Changes requested: #1676, #1681.
- 2026-12-31: **Server security, all opt-in** (six PRs by hari2353; spec `SERVER_SECURITY.md`, #1654 merged `d9a8df82`). #1655 (closes #1560, merged `d3acd1d2`): TLS on the HTTP and Bolt ports behind `--features tls`; a client that sends nothing no longer holds up the others and is dropped after 10 s, and CI builds and tests the feature. #1656 (closes #1561, merged `4b22f1eb`): one JSON audit event per query, schema change and sign-in. #1657 (closes #1562, merged `36115ac2`): read / write / admin roles; the principal header is ignored unless `CLICKGRAPH_RBAC_HTTP_HEADER_TRUST=true` (user 2026-12-29), and names that would share a password stop the server at startup. #1659 (closes #1563, merged `cd3c762b`): secrets from files. #1663 (merged `63ac8cf9`, maintainer commit `d30058f2`): constant-time password compare, response headers, workflow pins, a cap of 256 on open Bolt connections; result limits stay off unless set. The commit accepts table names that start with a digit or are quoted in the schema, which the PR refused. Tested on running servers. #1098 stays open: #1672 copied `chdb-rust` into the repo to clear two advisories, and the change belongs upstream or in a fork of its own (user 2026-12-31).
- 2026-12-31: **Graph algorithms inside a query** (by hari2353, refs #1585; `DELTAGRAPH_PLAN.md` §8). #1645 (merged `6d429893`): `CALL apoc.path.subgraphNodes` in a query, as a bounded walk; 45 combinations of levels and filters behave as in APOC. #1646 (merged `33ddb399`, maintainer commits `656c27d5`, `5f0cde19`): `gds.graph.project.cypher`, `gds.graph.drop` and `gds.shortestPath.dijkstra.stream`, by SQL rounds with the distances held locally (user 2026-12-29), with node, edge and time limits. The commits fix three faults the PR had: no path was found on any graph over 4,096 nodes, a search with no path was an error, and the searches ran without the caller's ClickHouse `role`, so a restricted role could read edges it has no access to. Checked against a local Dijkstra on a 1M-edge graph, and 9 of 9 costs on 120K edges on the merged tree, on 26.7 and 25.8. Open: with fractional weights a round expands about one node (823 queries for one search, 18 with whole-number weights); only the node's id can be read after the search.
- 2026-12-31: **Bounded walks as joins, up to two hops** (PR #1658 by hari2353, refs #1099; merged `e41332bd`; spec `PERFORMANCE_W6.md` §3, #1651 merged `37ae3d51`). `*1..2` and `*2` are a `UNION ALL` of join chains. On 10M edges on one server this was faster at two hops and slower from three, so longer ranges stay recursive until measured on a real cluster (user 2026-12-29). #1099 stays open for them.
- 2026-12-31: **Division, equality and float arithmetic follow Cypher where the types are proved** (by hari2353; `VALUE_TYPES.md` T4f). #1627 (closes #1605, merged `344f0dc8`, maintainer commit `1285beca`): integer division truncates and `1 = '1'` is false when both sides are proved; a `UInt8` column still compares with `true` and a date column with a string (user 2026-12-29). The commit stops two lists being proved unequal by their element types. #1660 (closes #1625, merged `ccfdc869`, maintainer commit `c4a95ea8`): `1e18 * 100` and `WHERE u.user_id * 1e10 * 1e10 > 5e19` no longer wrap. The commit keeps the integer form of a small whole float outside arithmetic, which JavaScript drivers send for every number: `range(0, x)` over `$ids = [1.0, 2.0]` failed without it. Open, as before: a small float from an unwound list times a very large integer still wraps.
- 2026-12-31: **Lists of mixed values and lists with NULL** (by hari2353; `VALUE_TYPES.md` T4d, T4e; `EXPLICIT_SCOPE.md` S15e). #1621 (closes #1573, merged `001ace15`, maintainer commit `09c8921f`): `[true, 1]` keeps its boolean. The commit compares two such lists by the DISTINCT key, since in an array a `Dynamic` equals only its own ClickHouse type; 642 generated comparisons, 410 → 602 equal to Neo4j. #1634 (closes #1419, merged `4f91e4ed`, maintainer commit `82f091e6`): UNWIND of a list with a NULL list in it, `size()` of UTF-8 text, UNWIND of a scalar. The commit guards a join on an element unwound as `Dynamic`, which found no rows on 25.8 and was an error on 26.7. #1669 (closes #1664, merged `d5a64bbd`): a NULL inside a list parameter compares as NULL; 47 more of 402 queries equal on 26.7. Lost, accepted: a parameter mixing an integer over 2^53 with a fraction, through `IN [$l]`, is a Code 386.
- 2026-12-31: **Lists of nodes, second part** (by hari2353; `EXPLICIT_SCOPE.md` S15b, S15c). #1637 (closes #1362, merged `64814cf9`): a plain `UNION` of a node list built from a literal and from `nodes(p)`; 203 pairs of arms, 12 more equal to Neo4j, none worse. #1671 (refs #1378, merged `c3f11baf`): `head` / `last` / `tail` of node lists at any depth, `count` and `collect` over three levels; a nested aggregate is refused by name, as Cypher does. On the merged tree 14 of 20 queries of #1378's shapes equal Neo4j and the other 6 are errors by name, so it stays open: `min` / `max` of node lists, a map holding a node list, a comprehension over three levels, `reverse()`, `UNION ALL` of `[[a]]` and `[a]`.
- 2026-12-31: **Temporal constructors and durations** (by hari2353; `TEMPORAL_ISO8601.md`). #1629 (closes #1487, merged `d46a4405`, maintainer commit `2cd58e58`): `date` / `datetime` / `localdatetime` from a map, `time()`, `localtime()`. The commit adds all the durations before a time is formatted; with two of them the PR returned a date and time. #1631 (refs #1068, merged `bd707554`): a duration prints as ISO text (`P2DT3H`), and a stored duration added to a date gives a date. Open under #1068: datetimes print without the `T` unless opted in; `duration({hours: 25})` is `P1DT1H` (Neo4j `PT25H`); `duration('P1D')`, `duration.between()` and `duration * 2` are errors.
- 2026-12-31: **Embedded writes keep value types** (by hari2353; `embedded-writes.md`, #1662 merged `485e4874`). #1647 (refs #1436, merged `f9d7b52e`): the first value written sets an undeclared property's column type, NULL does not, and the type survives a reopen (user 2026-12-29). #1670 (refs #1665, merged `b15fb3c4`, maintainer commits `fc580526`, `bf832713`): a computed value of the wrong type is an error and nothing is written. The commits use `toTypeName` (ClickHouse has no `typeof`, so the check failed on every write), let a JSON import fill a date column from text, and let a boolean column take a comparison. `writes_e2e` 24 of 24 on Linux. #1665 stays open: `UNWIND ['a'] AS s CREATE (:P {age: s})` and `MATCH (p:P) CREATE (:Q {age: p.name})` still store NULL without an error.
  This round's query changes except #1646 were tested merged together (#1671's last commit separately): 3,272 queries on 26.7 and 25.8, 526 more results equal to Neo4j, none main answers correctly lost; ten errors became answers whose date or time text differs from Neo4j's.
- 2026-12-29: **A deleted schema row is checked, and deleted again if it is still there** (PR #1667, closes #1666; merged `d09b8f18`). ClickHouse before 26.10 can acknowledge a delete it never runs when another one reaches the table at the same moment (ClickHouse/ClickHouse#124167; no backport found for 25.8 or 26.7), so a schema deleted by one of several servers sharing `clickgraph_schema_registry` could come back at the next restart. `delete_inner` now counts the row after the delete and sends it again, up to five times inside the existing 10 s bound; a row that stays is `persisted: false`, and a retry is limited to rows registered before the delete began. A single server and embedded mode run one delete at a time and were not affected. Plain ClickHouse lost 11 of 288 parallel deletes on 26.7 and 11 of 264 on 25.8; three processes deleting at once left rows in 3 of 24 runs without the fix, 0 of 24 with it. This was also the cause of the registry live tests failing at random.
- 2026-12-29: **Shortest paths beside other recursive relations on Spark** (three PRs by hari2353). #1642 (closes #1443, merged `2cc7fb8b`, maintainer commit `bcf70653`): a walk or a second search after a shortest path starts from every node and joins its start afterwards, since Spark refuses a recursion that reads the search. The commit keeps the seed of a walk after a plain walk: without it a chained walk main answers failed on 20K users / 60K edges. #1644 (refs #1445, merged `d6f07500`): the Spark oracle worker reports the whole Java cause. #1661 (closes #1445, merged `3e7b1b39`): a union walk's trails are listed in two levels, the first bounded, the unbounded one only for the pairs the first did not settle, so no pair is dropped; on a five-user graph it takes two to three times as long. ClickHouse SQL is unchanged. Checked on a local Spark 4.1, not on Databricks.
- 2026-12-29: **Two rewrites for speed** (by hari2353). #1652 (closes #1397, merged `a1eb3a80`, maintainer commit `eeab9fda` updates one test): `collect` of unwound rows collects per row and flattens once. On 60M elements in 1,000 groups (26.7), `collect(x)` 820 → 390 ms and `size(collect(x))` 803 → 123 ms, 5.4 → 0.4 GB; small groups can be slower (27 → 46 ms). #1653 (closes #1335, merged `3bc26ad0`): DISTINCT paths by `LIMIT 1 BY` their keys. `RETURN DISTINCT p` over two hops 2.4 s / 4.0 GB → 0.4 s / 1.1 GB on 26.7, 0.9 → 0.4 s on 25.8; `WITH DISTINCT p RETURN count(p)` is slightly slower. No answer changed over about 3,270 queries.
- 2026-12-29: **An array-valued embedded end counts its elements** (PR #1650 by hari2353, closes #504, with maintainer commit `7f70fd99`; merged `0d9a5a46`; `EXPLICIT_SCOPE.md` S16). The scan supplying the identity `ARRAY JOIN`s it (`explode` on Databricks), one row per element. The commit keeps the scalar SQL where the id's type is unknown; the PR refused a schema that declares other columns only. 56 queries against Neo4j: 2 → 46 equal on both ClickHouse versions. Open (errors, not wrong answers): two patterns meeting at one array-valued node, matching again from it after `WITH`, `id(rip)`, `[:R*1..1]`, undirected `(d)--(x)`.
- 2026-12-29: **An edge constraint means the same in every shape** (PR #1649 by hari2353, closes #1402; merged `4972a3b1`; spec `CONSTRAINT_COMPILATION.md`, #1648 merged `6c340190`). It is bound once as Cypher and rendered by the expression renderer; walks and unions of definitions replaced strings in SQL text. 17 constraints over 28 shapes against Neo4j on 26.7: 309 → 459 of 476 equal, and main's 14 wrong answers are gone; the 17 left are one `CALL { }` shape main refuses too.
- 2026-12-29: **`ORDER BY` an aggregate of an impossible pattern on Databricks** (PR #1643 by hari2353, closes #1416, with maintainer commit `7bee680d`; merged `b2a05beb`; spec `DELTAGRAPH_PLAN.md`, #1641 merged `15c4421a`). The term is dropped only where the pattern is proved impossible; main dropped a user's `CASE WHEN … THEN x ELSE x END` without an error. The commit orders by `x` where the item is not returned, which the PR refused. 23 of 24 ordering queries equal Neo4j on a local Spark 4.1.
- 2026-12-29: **`id()` across labels and `reduce` over nodes** (by hari2353; `EXPLICIT_SCOPE.md` S15f–S15h). #1639 (closes #1383, merged `31cb16d6`): a `UNION` of ids of different labels returns the session's numbers over Bolt, and `labels(x)` / `type(x)` / `x.name` work inside `reduce`. #1635 (closes #1381, merged `de0a66d5`, maintainer commit `2a7c7a4c`): `reduce(acc = [], …)` types the empty list from the folded one. The commit keeps the bare `[]` where the type is not proved; the PR refused those, and main answers the ones that append nothing.
- 2026-12-29: **Lists of nodes** (by hari2353; `EXPLICIT_SCOPE.md` S15a, S15b, S15d). #1640 (closes #1380, merged `b8aac25d`, maintainer commit `488fe730`): lists of mixed labels return their values, and `count`, `CASE`, an index and a slice of node lists lower. The commit fixes five wrong answers found by about 1,500 generated queries, such as `[[a, b], [b]][0]` returning column values and `NOT a IN l` keeping the row of a NULL `l`. #1378 stays open: `min(bs)`, `head` / `last` / `tail` of a list of node lists, three levels, a map holding a node list. #1636 (closes #1425, merged `256e3257`, maintainer commit `f730d491`): `collect(f) + [u]` reads the grouped node's other columns with `any()`, in an item that has an aggregate only.
- 2026-12-29: **Walk keys and search aliases** (by hari2353; `EXPLICIT_SCOPE.md` S15i, S15j; spec #1632 merged `75fd2603`). #1638 (closes #1360, merged `c00c2281`): keys of different types are folded on every text-keyed relation where the types are known. Where they are not, today's text key stands and a mismatch can still miss rows (user 2026-12-29: accepted). #1633 (closes #1542, merged `8f66236e`): the search's own aliases carry its name. #1630 (refs #1546, merged `807618a7`): a test that `collect_files` normalizes separators. These four and the four in the two entries above were tested merged together: 3,210 queries on 26.7, 1,229 → 2,189 equal to Neo4j, nothing main answers correctly lost on 26.7 or 25.8.
- 2026-12-29: **A Float property inside a graph value reads as a Float** (PR #1628 by hari2353, closes #1474; merged `349c2c1d`). `RETURN n`, `collect(n)`, `RETURN p` and `RETURN r` return a declared Float of `2` as `2.0` over Bolt; no SQL changes. Only `property_types` of the schema file count, not types discovered at load, and `RETURN n.f` is still `2`.
- 2026-12-29: **Lists compared with a NULL in them answer NULL** (PR #1622 by hari2353, closes #1478, with maintainer commit `2dda883c`; merged `b5008794`; `VALUE_TYPES.md` T4e). `=`, `<>` and `IN` are three-valued where both lists are proved to hold one kind of value; everything else keeps main's SQL. An earlier maintainer commit (`7c2995af`) handled failing shapes one at a time and broke others; the "proved only" rule replaced it. 191 queries: 145 → 156 equal to Neo4j on both versions. Open: a NULL inside a list parameter compares as a value (#1664).
- 2026-12-29: **Mixed lists and map keys keep their types** (by hari2353; `VALUE_TYPES.md` T4d, T4g). #1624 (closes #1574, merged `4d32f4c2`): `count`, `collect` and `toString` of an element unwound from a mixed list skip its NULL; 118 queries, 63 → 86 equal on 26.7, 61 → 85 on 25.8. #1623 (closes #1607, merged `2e6ff34c`): `ms[0].id` is read with the type the list proves; 110 queries, 65 → 95 on 26.7, 75 → 95 on 25.8. Open: an unproved key carried through a `WITH` into a join is still silently empty on 25.8. #1619 (merged `0b7ca3c3`, maintainer commit `62900f34`): the Wave 1 decisions, in `VALUE_TYPES.md` §3a and `TEMPORAL_ISO8601.md`.
- 2026-12-24: **A negated whole-number float between 2^63 and 2^64 no longer wraps** (PR #1620 by hari2353, closes #1606; maintainer commit `be1e0fa3` adds the CHANGELOG line and leaves the Wave 1 spec documents to #1619; merged `8fe6608e`). `RETURN -1e19` was printed as `0 - 10000000000000000000`, `UInt64` arithmetic in ClickHouse, and came back `8446744073709551616`. `float_literal_sql` (`render_expr.rs`) now prints a whole-number float of that band as `1e19`, on the read and the write path; every other float is printed as before. Review: 24 queries against Neo4j 5.26 on ClickHouse 26.7 and 25.8, main 10 equal / 13 wrong / 1 error, the PR 21 / 3 / 0, no query main answered changing. Open (silent, filed as #1625): arithmetic on whole-number floats below 2^63 still runs in 64-bit integers and wraps (`1e18 * 100`), which are the 3 still wrong. Lib 1572/4, integration 61/1 with live ClickHouse on the tree of this merge.
- 2026-12-24: **Three small PRs by hari2353.** #1617 (refs #1613, merged `0569015b`): the scorecard's signature for `correlated_call_union_bool_number`, the nightly Neo4j golden suite's only failure when reproduced on ClickHouse 25.8.12 (432 passed / 31 xfailed with it). #1615 (closes #1546, merged `cc49e659`): a test for `slash()`, the corpus sweep's Windows path fix from #1541; it fails when `slash` does nothing. #1616 (closes #1579, merged `8fc874d7`): four docs files name endpoints the server has; maintainer commits `db6bd8e5` and `2a587885` correct the Quick Start's schema name (`social_benchmark`) and the `/health` bodies.
- 2026-12-22: **A list comprehension types its element's map key reads** (PR #1612 by hari2353, refs #1585, the #1609 review's follow-up; two review rounds; merged `989511f4`). `[r IN ms | r.k]` read `r['k']`, a `Dynamic`, so the value unwound and then ordered or grouped was a ClickHouse Code 44 at run time; the read is now cast to the type the list proves for that key (`map_key_values`, per key: a literal, a WITH item's source followed through `projected`, an unwound map's key followed back through a carrying WITH, `count()`, a property of a known column type), as #1587 types UNWIND's. A key the list does not type reads `r['k']` as before, spelled with `value_as_cypher_text` (a key with a backslash read NULL on main), and where such a read reaches an ORDER BY / GROUP BY / DISTINCT key through an UNWIND of the comprehension, `reads_dynamic_map_key` now finds it and #1588's value keying applies. A `CALL { }` UNION column is never typed as one arm (`union_outputs`). Review round 1 found the first version cast UNION columns as their first arm (`[1, 2.5]` came back `[1, 2]`), refused untyped reads main answered (6 shapes, and every node property key read in SQL-only mode), and lost the typed keys of a map a WITH carried; round 2: over 95 queries against Neo4j 5.26, main 55 equal / 1 wrong / 38 refused, the PR 72 / 0 / 22, no query main answered changing, and each fix's test fails without it. Open (loud): a comprehension stored in a WITH and unwound later is still a Code 44 when ordered (`reads_dynamic_map_key` does not follow the WITH item to the comprehension); the WITH-following loop in `key_value_at` does not check `union_outputs` (unreachable today: a key of a UNION map column is refused earlier); the `_ => {}` fall-through in its `map_keys` branch is not needed by any test. Lib 1568/4, integration 59/1 at the merge, fmt/clippy clean.
- 2026-12-12: **A `CALL { … }` body that is a `UNION`** (PR #1595 by hari2353, with maintainer fixup `d2c8d4d8`; merged `42900ea1` after #1594; the last slice of LDBC BI 4). Each arm is bound on the outer rows with no carry, its leading importing `WITH` a projection over them, and the arms lower as a `UNION ALL` CTE ordered by arm and outer row. Refused over several outer rows: an arm with DISTINCT / SKIP / LIMIT (`inexact_union_arm`), and one that aggregates unless it returns an outer name; a plain `UNION` over several outer rows; a `rand()` / `randomUUID()` in the outer prefix (each arm re-lowers it); a `Bool` and a number in one column (ClickHouse's common type reads the number as `true`). The fixup: that last check compared each arm with the first only and scalars only, so a NULL first arm let `5` and `true` meet (`true` came back as `1`) and `[5]` beside `[true]` came back as `[true]`; it now checks every pair of arms and looks into lists (`boolean_meets_scalar`; the gate was broken to check the test fails). `bi_bi_4` and `social_integration/correlated_call_union_all` lower: `LOWERED` 1477 → 1479. Review (two rounds, Neo4j 5.26 on ClickHouse 26.7.1, the oracle graph in its own database): over 112 CALL shapes the stack turned 34 silent differences into refusals with no query that matched changing its rows, and after the fixups no shape differs. Open: `true` beside `'a'` in one column is refused (it matched before: `Kind::Scalar` has no string kind); an aggregating arm that returns an outer name itself skips #1594's distinctness proof (`groups_outer`; only shapes Neo4j refuses reach it); the outer prefix is lowered once per arm. Lib 1564/4, integration 59/1 on main, fmt/clippy clean.
- 2026-12-12: **Import outer names into a `CALL { … }` body** (PR #1594 by hari2353, with maintainer fixup `ba7edd90`; merged `2218dff4` after #1609; LDBC BI 16). A body opening with an importing `WITH` is inlined into the enclosing plan instead of read as a CTE: the `WITH` is a projection over the outer rows, every outer name is carried as a grouping key, and the body's `RETURN` continues as a carrying WITH, so a returned node keeps its binding. `inexact_correlated_body` refuses what inlining cannot reproduce: DISTINCT / SKIP / LIMIT / ORDER BY over several outer rows, an aggregate with no grouping key the query wrote, and an aggregate over outer rows that may repeat unless they are one row (`at_most_one_row`) or proven distinct (`literal_rows_distinct`: a literal `UNWIND`, as BI 16's parameter maps). The fixup: rows were proven distinct by the literal's spelling, so `[1, 1.0]`, a map with its keys reordered, and `true` beside `1` (one value in ClickHouse, #1573) folded into one outer row and counts doubled; rows are now compared as Cypher compares them (`CanonValue`), and a position where a boolean meets a number is never proven distinct. A body ORDER BY sorted all the outer rows together, so a later `LIMIT` / `collect()` read other rows (`RETURN y LIMIT 2` gave 1, 2 where Neo4j gives 2, 20); it is now refused over several outer rows as SKIP / LIMIT are. Both have tests that fail without the fixup. `bi_bi_16` lowers: `LOWERED` 1476 → 1477. Review: round 1 found 15 of 39 shapes silently different from Neo4j; round 2 refused all of them, and with the fixup none of the batteries differs. Open: 7 shapes that matched before are now refused (`OPTIONAL MATCH … count()`, `count()` with no grouping key over a body that cannot drop the outer row, a grouped aggregate over a single-node `MATCH`), and so is a body ORDER BY that nothing reads; the corpus sweep parses with `parse_cypher_statement`, which does not take a mid-query `CALL { }`, so the CALL entries' goldens are parse errors (the server answers them). Lib 1553/4, integration 59/1 at the merge, fmt/clippy clean.
- 2026-12-12: **A list comprehension reads its element's map keys** (PR #1609 by hari2353, refs #1585, split out of #1594; maintainer merge of main `44ff4cf2`; merged `f50dd8ba`). `[r IN collect({letter: 'A', messageCount: 1}) WHERE r.letter = 'A' | r.messageCount][0]` was refused; the comprehension's parameter now keeps its element's map keys, as #1587's unwound column does, so `r.k` reads `r['k']` and a key the map never has is NULL. Still refused: `reduce()` over map keys and `r.b.c`. Review: 22 shapes against Neo4j 5.26, 20 equal and 2 refused. Open (loud): such a key value unwound and then ordered or grouped is a ClickHouse Code 44 at run time where main refused at translate time; the comprehension's key read should be typed as #1587 types UNWIND's (written-out list, known key type) and refused otherwise. Lib 1541/4, integration 59/1 at the merge.
- 2026-12-11: **A map key read through a list index orders, groups and is made distinct** (PR #1588 by hari2353, refs #1585, with a maintainer fixup to its Databricks test; the branch's `serde_json` 1.0.157 bump landed first as #1610). `ms[0].a`, `ms[-1].a` and `ms[0]['a']` read a map's value through its `Dynamic` entry, which ClickHouse refuses in an ORDER BY / GROUP BY / DISTINCT key (Code 44). `reads_dynamic_map_key` finds such a read, also through a projected item and a later WITH; ORDER BY keys it by #1491's element key (`Lists::value_order`, ClickHouse only), grouping and DISTINCT by the `UNION` / `DISTINCT` key (#1482). A key a WITH projected as its own typed column (S11m, and #1587's typed UNWIND keys) keeps native order and grouping, and Databricks SQL is unchanged. The fixup: the Databricks test asserted no `multiIf(` / `arrayElementOrNull(`, spellings Databricks never prints, so it passed with the ClickHouse-only gate removed; it now asserts the native `ORDER BY` / `GROUP BY try_element_at(w1.v1, 1)['a']` and no `schema_of_variant(` / `any_value(` (the gate was broken to check it fails). Review (two rounds, ClickHouse 26.7.1 and 25.8.33): 39 queries paired with the same query over a typed property give equal rows and order; mixed types order as Neo4j (a string before a number, NULL last ascending and first descending), `1` and `1.0` group together and `'1'` apart; 51 queries that worked on main are unchanged, and Databricks SQL is byte-identical on 15 shapes. Round 1 also carried a cross-segment marker and a first-wins `projected_items`; reverting either changed no SQL on 15 pass-through shapes, so both were dropped. A live test (`order_key_live_tests.rs`) pins the order and the group merge. Open: #1607 (`ms[0].id` as a JOIN key) is the same `Dynamic` family. lib 1540/4, integration 59/1, fmt/clippy clean.
- 2026-12-05: **Ordered SKIP / LIMIT and `collect()` after DISTINCT or aggregation** (PR #1596 by hari2353, with maintainer fixup `2f69d380`; merged `2aaa801d` after #1589). A DISTINCT or an aggregating projection keeps its input's first-seen order in Neo4j, which SQL does not; a later SKIP / LIMIT or `collect()` reading it was refused. Where a later clause reads it, the input rows are numbered in that order and each group is ordered by its first row's number (`min(row_number)`); a DISTINCT is lowered as a GROUP BY of its items. Only a projection whose order is read is numbered. `Lowerer` computes the order demands from the op it lowers, so a UNION arm lowered on its own keeps them. The fixup: a `collect()` read in first-seen order over rows numbered more than once (a double `UNWIND`, or `ORDER BY … UNWIND …`, then `collect(y) … LIMIT`) was ordered by the old CTE's numbers, which ClickHouse rejects (Code 47); `first_seen_row_number` now re-derives the collect's order after renumbering (`a_collect_read_in_first_seen_order_over_renumbered_rows`; the gate was broken to check it fails). Review: 160 queries against Neo4j 5.26 on ClickHouse 26.7.1 (and 25.8.33): no query that worked on main changed its rows, 31 unread-order queries give SQL byte-identical to main, and the merged tree re-ran the same 160 with no regression. Exact LDBC BI 4 lowers only with #1594 and #1595 as well (not on main yet); the author's SF1 runs (the top-100 forum prefix, the one-hop BI 4) were not re-run in review. Open: a DISTINCT of values of no common type is now a ClickHouse Code 44 where main refused (refuse at translate time, or key it as #1482); no corpus golden pins the order with rows. Corpus goldens unchanged; lib 1537/4, integration 58/1 on main after both merges, fmt/clippy clean.
- 2026-12-05: **Uncorrelated `CALL { … }` subqueries** (PR #1589 by hari2353, with maintainer fixup `9d552583`; merged `e93bb6ac`; first slice of LDBC BI 4 / BI 16). A `CALL { <read query ending in RETURN> }` binds as `BoundOp::Call` and lowers as one CTE (`with_call_N`) cross joined to the incoming rows (`call_N`); every returned item is a plain value in the outer scope. A returned name may not shadow an outer one, the body reads no outer variable, a node / relationship / path / node id is refused, and a map passes through whole (its keys are not readable after the CALL). The body is evaluated once for all the input rows, so the fixup refuses `rand()` / `randomUUID()` in it unless the CALL opens the query (one input row): `UNWIND [1,2,3] AS x CALL { RETURN rand() AS r } RETURN count(DISTINCT r)` is 3 in Neo4j and was 1. The wiki (`Cypher-Language-Reference.md`, `Known-Limitations.md`), `STATUS.md` and the LDBC README no longer list CALL subqueries as unsupported, and say what is missing: importing `WITH` (#1594), a `UNION` body (#1595), unit subqueries, writes. Review: 43 queries against Neo4j 5.26 on ClickHouse 26.7.1: 31 equal, 5 both refuse, 3 refused where Neo4j answers (the documented slices), 2 differ only in that a CALL keeps the outer order as a plain MATCH after an ordered WITH does on main. Corpus census unchanged (1476; `LOWERED` goes to 1478 when #1594, #1595 and #1596 are all in, as `bi_bi_16` and `bi_bi_4` then lower). Open: `CALL` is matched case-sensitively (as the procedure `CALL` is); the tests read SQL text, and a few corpus goldens regenerated against Neo4j would pin the rows.
- 2026-11-08: **A label or type holding a backslash is put into SQL as the text it is** (PR #1551 by hari2353, closes #1513; spec `docs/design/LABEL_TYPE_LITERAL_ESCAPING.md`). The lowering fed decoded schema names to `Literal::String`, which holds Cypher text, so a backslash read as an escape (`P\nQ` as a newline) and a comparison matched nothing. Every such site now goes through `value_as_cypher_text` (the scan label / type columns, the label and type comparisons, `labels()` / `type()` / `label()`, `definition_is`, the `written` filters); `value::string` and the `string` closures of `rel_union_of`, `union_differs` and `definition_identity` take a decoded text and escape it themselves, so their callers never escape again (twice spells two backslashes). Live (ClickHouse 26.7.1, labels `P\nQ`, type `K\nL`): the first push of the PR fixed the columns only and an untyped relationship pattern lost its rows (3 → 1, undirected 6 → 2, walks 4 → 1); here every untyped count equals main, `type(r) = 'K\\nL'` matches (main: 0), and a relationship's element ids agree with its nodes' and with the typed pattern's. Regression test `a_name_with_a_backslash_is_spelled_alike_by_its_columns_and_comparisons` (fails on main and on the PR's first two heads). Corpus SQL unchanged (no backslash names there).
- 2026-11-07: **A relationship property named `from_id` / `to_id` no longer collides with the end columns** (PR #1550 by hari2353, closes #1521). The ends carry the internal result keys `#fromId` / `#toId` (composite `#fromId_1`, …; no property name can start with `#`, as with #1520's `#elementId`), and Bolt / the HTTP graph output (`transform_to_relationship`) read them by key, so a property named `from_id` stays a property and no longer supplies the start node's id (main: start `U:fromprop-`, properties dropped). The SQL columns keep their names `r.from_id` / `r.to_id` (`column_alias` in the lowering): the key is what disambiguates, so HTTP JSON / `cg` / embedded rows, `result_display`, the oracle script and the docs are unchanged, and a camelCase `fromId` property does not collide either; the corpus goldens change only in their `-- column r:` shape trailer (28 files, SQL lines identical to main). Live (ClickHouse 26.7.1): Bolt, HTTP Graph and embedded `query_remote_graph` right on a schema with `from_id` / `to_id` properties (simple, composite and `edge_id` relationships); 19 queries over five layouts identical to main where nothing collides. Also ignores RUSTSEC-2026-0441 (`pin-utils` unmaintained, via futures-util and hyper) in `deny.toml` and `osv-scanner.toml`.
- 2026-10-29: **CI + local toolchain pinned to Rust 1.94.1** (branch `fix/ci-toolchain-1.94.1`). New `rust-toolchain.toml` (channel 1.94.1, components rustfmt/clippy) plus the `toolchain:` inputs in `ci.yml`/`nightly.yml`/`security.yml` moved from the committed 1.92.0. The committed CI floor had lagged the toolchain the project actually builds on locally (1.94.1), so a dependency whose MSRV exceeds 1.92.0 could not compile in CI — surfaced when #1544's `serial_test 4.0.1` (MSRV 1.93.1) failed the `build` job with "rustc 1.92.0 is not supported." This sets the dev/CI toolchain only; the library MSRV `rust-version = "1.85"` is unchanged (serial_test is a dev-dependency). Verified on 1.94.1: both `cargo clippy --all-targets -- -D warnings` gates and `cargo fmt --check` clean across the tree, lib suite 1475/0/4. #1544 rebases on this; it should not bump the `toolchain:` pins itself (this slice owns them).
- 2026-10-28: **Correctness — `randomUUID()` rendered verbatim, invalid SQL on both dialects** (branch `fix/1540-randomuuid-mapping`, PR #1545, closes #1540; generator-mapping family of #966). The Cypher UUID function had no registry entry, so `WITH a, randomUUID() AS u …` emitted the bare spelling — invalid on ClickHouse (no `randomUUID()`; its generator is `generateUUIDv4()`) and on Databricks/Spark (spelled `uuid()`). **Fix:** registry entry `randomuuid → generateUUIDv4` (CH) / `uuid` (DBX), arity 0, no arg transform, added next to `rand()` → `randCanonical()` (#966); lookup stays case-insensitive. TDD red→green `test_uuid_functions` in the registry (both dialect names via `name_for`, case lookup, no transform); end-to-end probe through the production read seam on the `social_integration` corpus schema rendered `generateUUIDv4() AS "v2"` (CH) / ``uuid() AS `v2` `` (DBX) on both dialects. The drawn-value/reuse detector (`DRAWN_SQL`) is deliberately NOT touched here: that detector and `docs/design/DRAWN_VALUES.md` belong with the open #1539, and adding the outcome spellings to `DRAWN_SQL` there would conflict — follow-up once #1539 lands. The probe was local-only verification (added, swept goldens, reverted; committed corpus stays 1,548 entries).  The detector tokens follow the mapping (`randomuuid` kept — a dialect spelling the Cypher name verbatim still draws; `generateuuidv4` / `uuid` join it under the `randomUUID()` family), pinned red→green on this tip: right after the rebase onto #1539 the new randomUUID join-back refusal (join key, drawn filter, Databricks sibling) failed — the rendered `generateUUIDv4()` was no longer a drawn token, exactly the cross-PR trap both reviews outlined — and pass once the tokens land; the registry comment now states the mapping carries the tokens instead of claiming the detector already covers the outcome spellings; the spelling-tie guard (#1539) resolves this mapping's dialect spellings green.
- 2026-10-27: **P-1 follow-up: refuse reads of a drawn value that decide across CTE re-reads** (closes #1495, spec `DRAWN_VALUES.md`). ClickHouse evaluates a CTE once per read, and a CTE that draws (`rand()` = `randCanonical()`, unmapped `randomUUID()`, `now64(3)` / `now()` — nested as in `toUnixTimestamp(now())` — , or a Databricks `current_timestamp()`) draws again in each read. `bound_plan::lower::lower_over` now runs `unwind::reject_reads_of_drawn_values` on the plan it returns: a drawn CTE, read more than once by itself or through readers (the `rereads` dictate #1395), is refused when a drawn item's column is a join key of the final SELECT (the drive's readback — the issue's repro `count(b)` 0 where Neo4j answers the join), or when a drawn call filters / orders / groups its rows (no select item of its own: the reads keep different row sets, both the MATCH-WHERE and the WITH-WHERE spellings). A drawn value no second read decides on is lowered as before: dropped by the drive, read once, summed or counted, verbatim `randomUUID()`; a same-day draw (`date()` = `today()`, Spark `current_date()`) agrees across the reads and stays allowed — refusing it would be a false positive. Tokens match whole words outside quoted literals; Spark's backticked aliases and ClickHouse's quoted ones both read. Goldens byte-identical (ratchet + corpus census); offline lib suite green; live tier and e2e in CI (no local ClickHouse). Review remediation (the PR's two-axis review): the refusal reads each re-read CTE's own fate (per-CTE `DrawnFate`, no pooled facts — a read-once CTE's drawn filter can no longer false-refuse, and the message blames its own CTE `WITH <name>` and family, case-folded like the select text it matches); the plan renders once (`those_reread` consumes the parts already rendered); the pins cover Databricks' drawn filter and clock join-back plus a quoted literal spelling a drawn name; the refusal's own render is skipped when no CTE is read more than once (the #1395 re-read fact decides at `lower_over`, so the hot read path renders once); and a spelling tie pins the registry's mapped drawn call spellings to the detector's tokens — a mapping change without its token fails the guard (the #1540 cross-reference), the clock's transform-authored spellings pinned behaviorally.
- 2026-10-27: **The BFS search's local aliases are namespaced** (closes #1515; design doc `docs/design/VLP_SEARCH_ALIASES.md`, found by #1358's review). `search_cte` / `path_search_cte` name their frontier `vlp_{var}_frontier` and, in the rowwise step, the seed and kept-steps `vlp_{var}_seed` / `vlp_{var}_reached` (was the fixed `f` / `s` / `reached`, which a query's edge table named `f` shadowed: ClickHouse Code 47 on the issue's repro). The aliases' fate the corpus goldens pin changes once: 80 files regenerate, the diff is the alias text alone (verified line-by-line both sides), and the sweep is green without UPDATE after the regen. With it, `corpus_sweep`'s golden keys agree on Windows (the `\`-vs-`/` key split had counted every checked-in golden stale and made a local `UPDATE_GOLDEN=1` delete the corpus 3,166 files whole; no-op on Linux). Baked `START` / `END` / `REL` stay construction-side, out of this slice.
- 2026-10-27: **The BFS search's local aliases are namespaced** (closes #1515; design doc `docs/design/VLP_SEARCH_ALIASES.md`, found by #1358's review). `search_cte` / `path_search_cte` name their frontier `vlp_{var}_frontier` and, in the rowwise step, the seed and kept-steps `vlp_{var}_seed` / `vlp_{var}_reached` (was the fixed `f` / `s` / `reached`, which a query's edge table named `f` shadowed: ClickHouse Code 47 on the issue's repro). The aliases' fate the corpus goldens pin changes once: 80 files regenerate, the diff is the alias text alone (verified line-by-line both sides), and the sweep is green without UPDATE after the regen. With it, `corpus_sweep`'s golden keys agree on Windows (the `\`-vs-`/` key split had counted every checked-in golden stale and made a local `UPDATE_GOLDEN=1` delete the corpus 3,166 files whole; no-op on Linux). Baked `START` / `END` / `REL` stay construction-side, out of this slice. Review notes settle in the spec: the end state ("every FROM alias the search bakes" takes the same `vlp_{var}_*` scheme in #1542, with the #1085 `t` gate folding into it), and the `var` under every such identifier is confirmed bound to `VarId::name()` = `v{N}` — a lowering counter, never the query's text — so it cannot be nudged into an invalid or colliding name (the `vlp_v1_frontier`-shaped pins notice any drift).
- 2026-10-25: **P-4d cluster 2: ELEMENT_IDENTITY.md I7, element ids of Float / FixedString / 128-bit / wide-Decimal ids spelled in SQL** (closes #1528). `KeyPartType::is_spelled_in_sql` (by the column type, any ClickHouse spelling), `NODE_ELEMENT_ID_KEY` column of a returned node (NULL for an unmatched OPTIONAL MATCH), `EndSpell::Text` for a relationship's returned ends (where the node's part type is known); `transform_to_node` and the library's `extract_node_from_row` take the SQL element id. Review (3,105 queries byte-identical on plain schemas; 33 single-type tables): an OPTIONAL MATCH of a composite id made a phantom node (guarded), a node embedded in an edge table lost agreement with its ends (ends stay Rust-spelled there), `id(n)` as the element id's number broke `ORDER BY` of grouped / computed `id(n)` (reverted: `id(n)` stays the key). Live (Bolt; FixedString(4), Float64, Int128, Decimal(18,2) ids): whole node = list element = relationship start/end ids, lookups by number and by `elementId` find each node; main had `FE:ab\0\0->wxyz-` for a FixedString end and `LE:1e20->1.5-` for a Float one. The property values of Int128 / wide Decimal stay doubles (#1536).
- 2026-10-25: **Label codes: bounded registry, registered at runtime load** (from #1534's review). `LabelCodeRegistry::get_or_assign` keeps at most 254 labels (the rest share code 255, nothing kept: a client's `elementId(n) = $e` named any label text and each was kept for the life of the process); `load_schema_from_content` (`POST /schemas/load`) registers the schema's labels in sorted order as startup does (`preregister_schema_labels`). Tests: the bound, and a runtime load through the router.
- 2026-10-25: **Bolt `UInt64` above `i64::MAX`** (closes #1516). `messages::integers_exact_in_bolt` turns such a JSON number into the string of its digits before a RECORD field is packstream-encoded (the `packstream` crate wrapped it to `-1`), and `graph_objects::encode_json_value_into` does the same for a node / relationship property (it sent a Float). Live (Bolt, scratch table): a column, `max()`, `collect()` and a returned node show `'18446744073709551615'`; `i64::MAX` stays an Integer; HTTP unchanged.
- 2026-10-25: **P-4d cluster 2: ELEMENT_IDENTITY.md I4b-a, distinct numbers** (from #1532's review). `IdMapper::numeric_key` takes only a positive integer in its plain decimal spelling: key `0` (its number was key `1`'s) and `'007'` / `'+7'` (`'7'`'s) are hashed, and so are kept in the Bolt session when given; a label past the 63rd (the codes are process-wide, so a server of several schemas passes it) hashes its name with the key (`IdMapper::number_of`) and is kept too (`holds_key_bits`), where all of them shared code 63 and an equal key. Live (Bolt, scratch DB): keys 0, 3, 2336468743926, 2^47-1 and the strings `'7'`, `'007'`, `'12345678901'` each have a number that finds only them (key 0 and the integer keys from the number alone; `'007'` and the labels past the 63rd in the session that gave it). The numbers of key 0 (it was 1's), those spellings and those labels change. Review (a 6,489-id table, 300k-id fuzz: no unintended difference; duplicates 7 → 0 on a test graph) also made `0` hold its bits, and the registry reads under a read lock.
- 2026-10-25: **CI flake: `clickgraph-client` llm env-var tests** (`test_config_anthropic_default` read `OPENAI_API_KEY` while `test_config_openai_provider` had set it: failed the `build` job of #1532 once). Both tests now take one lock, and the default test clears `OPENAI_API_KEY` too. Test-only.
- 2026-10-25: **P-4d cluster 2: ELEMENT_IDENTITY.md I5b, `id()` across labels** (#1383's `id()` / UNION part; its `reduce()` and `label()` gaps stay open; user 2026-10-24 "follow your recommendations"). `id(n)` of a node of several labels, and a UNION column of `id()`s of different labels, is the node's element id returned as the server's number (`ResultKind::ElementIdNumber`, was `RelId`; `Lowerer::labeled_node_id_item`, `node_element_id_sql`, `union::mixed_ids`); Bolt keeps no session entry for a number that holds its key's bits (`is_hashed`). Live (HTTP, Bolt, scratch DB `i5b`: labels of equal keys, a string key, composite keys): 7 / 4 nodes, 7 / 4 distinct numbers equal to the `id` of the node returned whole, `WHERE id(n) = N` finds each, also in a session that never returned it whole.
- 2026-10-24: **P-4d cluster 2: ELEMENT_IDENTITY.md I5a, `id()` of a composite node** (#1531, closes #1387). `Lowerer::identity_value` of a composite id is `composite_id_value`: `value::element_id_sql` of the node's id parts (escaped, joined, a NULL part `\N`), NULL where an OPTIONAL MATCH found no node, instead of a refusal; a RETURN item, a WITH item, ORDER BY and DISTINCT take it. Live (HTTP, scratch table with ids `('a|b','c')` / `('a','b|c')`, a NULL part, a backslash and a colon): 6 nodes, 6 distinct texts, OPTIONAL MATCH NULL. Live (Bolt): `id(a)` equals the node value's id for all 6, `WHERE id(x) = $n` and `elementId(x) = $e` each find exactly that node. Review rounds 1-4 (4 independent reviewers, ~15,000 shapes): the text met Bolt numbers or another label's text in comparisons and answered where main refused (direct `IN [$n]`, then a WITH-carried id, then a RETURN alias read by ORDER BY): now refused (`Lowerer::composite_id_item`, `composite_id_vars`); `RETURN id(n)` alone did not assign a hashed number in the session, so `WHERE id(n) = N` found nothing: now assigned (`IdMapper::is_hashed`); a withdrawn assignment of every integer key of 2^31 and over (~225 MB per million ids). Left, documented: a composite id wrapped in a map / list / CASE / function or as a pattern property value is the key's text. I5b (#1383, `id()` across labels) waits on what HTTP returns.
- 2026-10-24: **P-4d cluster 2: ELEMENT_IDENTITY.md I6d, a relationship whose `edge_id` has a NULL part** (#1354 comment). `RelationshipSchema::identity_columns` (ends then `edge_id` where a part may be NULL) read by every identity site (scan, walks, unions, lists), `edge_id` parts NULL-safe. Live: 41-query battery against Neo4j agrees on every identity shape (was 16 wrong).
- 2026-10-24: **P-4d cluster 2: ELEMENT_IDENTITY.md I6c, a composite id with a NULL part is a node** (#1354; user 2026-10-24 revising 2026-10-19). `id_present` only for all-NULL ids; `identity_nullable` / `same_part` / `same_identity` (`null_safe_equal`) at self-identity sites (`a = b`, lists, IN, OPTIONAL / subquery / drive correlation, walk ends via `tie_identity`); relationship ends keep `=`. Live: 75-query battery against a Neo4j copy of the graph agrees on every identity shape; Bolt `\N` element ids read back.
- 2026-10-24: **P-4d cluster 2: ELEMENT_IDENTITY.md I6b, composite node element ids escaped.** `element_id::node_id_text` / `node_id_parts` / `node_element_id` (a composite id's parts escaped as an `edge_id`'s, NULL `\N`; one column's id its text), `value::element_id_sql` = `edge_id_sql` for several parts, `parse_node_element_id` returns the id text (one trailing `-` stripped); `id(n) = N` reads the parts back (`\N` → `IS NULL`); Bolt node / relationship ends and embedded `query_graph` through it. Live (Bolt): parts holding `|`, `:`, `\` read back by element id and by number, relationship ends and path nodes equal their nodes' ids, Browser's expand query finds both neighbours.
- 2026-10-20: **P-4d cluster 2: ELEMENT_IDENTITY.md I6, a NULL id part is no node** (#1525, closes #1354; user 2026-10-19). `Lowerer::id_present` (`IS NOT NULL` of an id's nullable parts, by column types) beside the schema filter in every node scan: node of one label, label-union arms, walk node CTEs and node relation, OPTIONAL MATCH. Live (#1354's repro): `MATCH (n:M)` 4 → 3, as walks (3); `count(DISTINCT n)`, OPTIONAL MATCH, UNION agree. Corpus SQL unchanged (no types).
- 2026-10-20: **P-4d cluster 2: ELEMENT_IDENTITY.md I4a, scoped id lookup** (#1524, closes #1388). `IdMapper::decode_for_query` reads the bit pattern only (its every-session cache read, `static_lookup_element_id`, removed with the unused Bolt parameter decoder); HTTP's mapper scoped by the request's tenant; a session naming no graph scoped to `default`. Live: a Bolt session's string-key id decodes over HTTP of the default graph, not for another tenant.
- 2026-10-20: **P-4d cluster 2: ELEMENT_IDENTITY.md I3c, unions of edge ids of several kinds** (#1523). A relationship union's identity column whose arms' values are of several kinds (string / integer edge ids, a string edge id with integer ends, a `Date` with a number) is held as each arm's text, integers of no common type in `Int128`: DISTINCT / grouping of such a union (Code 44) and walks over it (Code 386) answer, and `count(DISTINCT r)` no longer counts `'1'` and `1` as one (silently wrong on main). Live (scratch `i3c_types`, reviewer batteries `rv1520`): union errors 34 → 16 (the rest collect() of several types, cluster 5, and a property-type guard, VALUE_TYPES), none new; 149 Bolt queries same as main but 2 main errors now answering. Corpus SQL unchanged.
- 2026-10-20: **P-4d cluster 2: ELEMENT_IDENTITY.md I3b, `id(r) = N`** (#1522, closes #1410). On the server an integer compared with a relationship's `id()` (`=`, `<>`, `[NOT] IN`) is decoded through the session's id mapping (`IdLookup::element`; Bolt now assigns `RETURN id(r)` numbers there) and compared with the relationship's element id as its value spells it (`Lowerer::rel_element_id_sql`, one definition or a union of them; `RETURN id(r)` of a union lowered too); of another type or never given, none. Live over Bolt: every `id(r)` number reads back its relationship, in the session and another; `IN` / `NOT IN`, unions, unknown numbers as expected. Corpus SQL unchanged.
- 2026-10-20: **P-4d cluster 2: ELEMENT_IDENTITY.md I3a, relationship element ids carry their edge_id** (#1520, closes #1334). `TYPE:edge_id:from->to-` where the schema declares an `edge_id` (parts escaped, one to one: `element_id::edge_id_text`), spelled alike by the SQL (`value::edge_id_sql`, per definition in a union), Bolt / the HTTP graph output (from a returned relationship's new `edge_id` columns) and embedded `query_graph` (now through `transform_to_relationship`); a relationship's ends spelled as their nodes' ids (`schema_types::end_spelling`: a `Date` node's `D:2020-01-01-`, not its `DateTime` end's). Live over Bolt / HTTP (scratch `i3_types`): parallel relationships one id on main, their own here; a `Date` node's relationship attached to its node. Corpus: 44 goldens (22 queries × 2 dialects), edge-id relationships only.
- 2026-10-20: **P-4d cluster 2: ELEMENT_IDENTITY.md I2a, ids of several kinds as texts** (closes #1393). In a schema whose labels hold an id part in values of several kinds (integer and string ids), a column that mixes labels (several-labels node, union walk, relationship union, both orientations of a relationship between two labels) holds it as a text (`held_as_text`, schema-wide), spelled per label in its ids' and ends' meeting type; a typed side meeting such a column is spelled so too (`as_held`: ties, `a = b`, walk restrictions, relationship equality / uniqueness), and element ids, `id()`, search keys and write targets read it back in the row's own type. Scratch batteries (integer / string, `Date` / `DateTime` / `Float32`, composite ids): 105 shapes, answers checked by hand against the data; 56 errors on main now answer (Code 386 / 44), 4 silently wrong answers on main corrected (composite `('01', 1)` read as `('1', 1)`), none newly failing (the 10 left fail on main alike, for other reasons); corpus SQL byte-identical (1,447). Review round 1 (2 findings, fixed): times of different zones spelled each in its own zone (texts now instants in one zone, also in walk keys: #1360's zone item for walks), and a non-Nullable text of an OPTIONAL MATCH's NULL (Code 349); the reviewer's 300 shapes over 7 more schemas (19 batteries): 134 main errors answer, none newly failing, the 13 other differences corrections or row order. Review round 2 (2 regressions of round 1's fix + 1 shared with main, fixed): the inner time cast not Nullable (Code 349), an over-broad refusal of label unions, and a `Date` id with times of several zones (silently wrong on main in typed unions and walks): spelled `DayOrTime` (a time is its date's text where it is midnight in its zone), typed unions and walks of one such label hold texts. 208 more shapes over 9 schemas: 59 main errors answer. Review round 3 (fixed): `DayOrTime` used `toStartOfDay` / `toDate`, which wrap outside 1970-2106 (now by its text, any year), and walks over such ids were refused (now spelled, answering what main answered wrong). Rounds 1-3 batteries, 496 shapes over 30 schemas: 146 main errors answer, none newly failing, every other difference a correction or row order. Review round 4: 1 MINOR (the day-or-time text written in ClickHouse SQL for Databricks walk keys too: now `FunctionMapper::day_or_time_text`). Review round 5 clean (2 nits: a Databricks regression test added).
- 2026-10-19: **P-4d cluster 2: ELEMENT_IDENTITY.md I1, one comparable type per identity part** (closes #1358). Design doc `docs/design/ELEMENT_IDENTITY.md` (user 2026-10-19: a NULL id part is not a node; element ids may change format). Every producer of an identity part for comparison (ties, stored ends, undirected unions, relationship unions, several-labels nodes, directed walks via `{v}_ends`, union-walk nodes, edge-constraint joins, embedded node relations) casts to `Lowerer::comparable_targets` (integer parts folded across labels; cast only where ClickHouse has no common type); endpoints are not elided where a cast is needed. Oracle harness (Int128 copy of the data): 173 shapes, every mismatch an oracle-side `f` alias collision (#1515). Corpus SQL byte-identical.
- 2026-10-19: **P-4d: VALUE_TYPES.md T4a, list elements of no common type meet in Int128** (closes #1396). A list literal of a `UInt64` and a signed integer (known column types, negative literals) was a ClickHouse `Variant` in which equal integers are two values (`count(DISTINCT x)` 120 for 90); its elements are cast to `Nullable(Int128)` where `SqlDialect::common_type_where_none` finds no common type (ClickHouse only; a boolean is never cast). New SQL IR node `RenderExpr::Cast`.
- 2026-10-19: **P-4d: VALUE_TYPES.md T2a, an Array column's property is a list** (#1512, closes #1485). Nodes / relationships keep their table's column types (`property_column_type`); an undeclared-typed property of an `Array(T)` column is `Kind::List`, and `list_null` reads it NULL where an OPTIONAL MATCH left its element NULL (IS NULL, size, coalesce, +, count, collect as Neo4j). Checks older than column types decide on `kind_before_column_types`. Three review rounds vs the Neo4j oracle; corpus SQL byte-identical. #1358's site-by-site attempt parked into the identity cluster (`docs/design/ELEMENT_IDENTITY.md`).
- 2026-10-19: **View parameter values spelled as dialect SQL literals** (found by a #1505 reviewer): `ViewTableRef::parameterized_name` doubled quotes only; values now go through `string_value_to_sql_literal` (the Cypher-literal spelling of the value's text), verified live on a parameterized view.
- 2026-10-19: **P-4d cluster 4 S4: one record per request; Bolt failure codes by kind** (#1509, closes #1500 #1399; cluster 4 done except #1447's COUNT { } write half). HTTP: inner sites set a request-scoped flag and `query_handler` records the rest from the response status (procedures, SHOW DATABASES, COPY, exports, capacity 503 were unrecorded); Bolt: `handle_run` records every RUN once, a query error is always a FAILURE (an intercept's error reset the connection). `QueryErrorKind` set at each error site: SyntaxError, ArgumentError, ParameterMissing, DatabaseNotFound, ProcedureNotFound / CallFailed, DatabaseError.ExecutionFailed; `translate_inner_read` returns a `TranslateError`. Old drivers' agent check: `--neo4j-compat-mode` documented, default agent unchanged. Three review rounds (7 + 1 + 0).
- 2026-10-19: **P-4d cluster 4 S3: statement size limits and the translation stack** (#1506, closes #1373). A statement may have at most 1,000 clauses, nest brackets 500 deep and have 500 CASEs (user approved), refused before any parser that recurses reads it (`StatementShape`, a one-pass lexer; the clause-list count is exact); a 255 KB request had aborted a debug server. Library translations of more than 64 tokens / 8 levels run with the servers' 128 MB stack: translation on a rayon pool (≤ 8 workers, new dependency; fork- and failure-safe fallback to a thread per call), entry points that also run SQL on a thread of their own; the query context is carried over and back. Long operator chains (`1 + 1 + …`, `NOT NOT …`) still recurse per operator (documented). Four review rounds (2 + 2 + 2 + 0).
- 2026-10-19: **P-4d cluster 4 S1: one statement front end for every entry point** (#1504, closes #1370 #1371 #1372; #1447's UNION half, its COUNT { } half open). `translate::prepared`: the CYPHER / EXPLAIN / PROFILE prelude read as Neo4j does, each UNION arm's USE, writes over every arm, one schema rule (first arm's USE, else the request's / session's graph, else `default`; a later arm naming another graph refused; `default` and its alias are one graph until reloaded), consumed by HTTP /query and /query/sql, Bolt, embedded / FFI / cg. Bolt sessions without a database use `default`. Three review rounds (4 + 1 + 0).
- 2026-10-19: **P-4d cluster 3 S4: `COUNT { }` / `COLLECT { }` subquery expressions; function arity** (#1510, closes #1492 #1413; cluster 3 done except #1381's reduce() over an empty-list accumulator). COUNT = the S9 `Count` subquery (as `size(pattern)`; its RETURN items bound for their errors), COLLECT { MATCH … RETURN e } = `[pattern WHERE c | e]`; other bodies refused by name. Fixed-arity Neo4j functions refuse too few / many arguments (`count()` was `count(*)`); corpus census 1477 -> 1476 (`test_invalid_aggregation` now an error). Three review rounds (6 + 4 + 0).
- 2026-10-19: **P-4d cluster 3 S3: list predicates `all` / `any` / `none` / `single`** (#1508, closes #1420; #1381's `all(x IN nss WHERE …)`). Read as Neo4j's three-valued CASE over the sizes of list comprehensions (true / NULL / false counts; a NULL list by `size([x IN l WHERE true]) IS NULL`), so every list a comprehension takes works on both dialects; WHERE required, `q(l)` calls are syntax errors. Lists read up to 4x, predicates up to 3x (documented; a single-pass lowering is a follow-up). Corpus SQL unchanged. Three review rounds (1 MAJOR Databricks NULL guard + 3 MINOR, then 1 MINOR, then 0).
- 2026-10-19: **P-4d cluster 3 (expression grammar) S2: precedence and comparison chains as in Neo4j, XOR** (#1507, closes #1398). Levels OR < XOR < AND < NOT < chained comparisons < one predicate on an additive operand; a lone `(x)` is a parenthesized expression; keywords are words (DISTINCT / AS / ASC / DESC too: `RETURN distinctcountry` was `RETURN DISTINCT country`); XOR via `FunctionMapper::logical_xor`. Corpus SQL unchanged (two error goldens point at the operator). Three review rounds (3 + 2 + 0). Before it: S1 #1505 (closes #1489 #1421): one `symbolic_name` parser for every name, backtick names, `Cow` AST names, `PropertyOf`, SQL identifier quoting and server parameter substitution outside quotes (four review rounds).
- 2026-10-19: **P-4d: VALUE_TYPES.md T1, column types for every table** (#1503, refs #1360; user 2026-10-18: discover + freeze). The server, remote / `cg --clickhouse` (also `cg sql` / `cg validate`) and chdb sources read every table's column types at load (one `system.columns` read; DESCRIBE for a `source:`; a remote read waits at most 5 s; what fails is `Database::load_warnings`, printed by `cg`); `column_types:` declares them (a type spelling; where the table was read, one of its columns). Types add no properties; `node_id.dtype` / `*_node_id_dtype` built as before. Declared elements now get #1498's walk-key casts (#1360 item 1). Corpus SQL byte-identical with and without types (1447 queries). Three review rounds (5 + 4 + 1 real findings, all fixed). Before it: #1502 (#1501, CI tests the tool, client and embedded crates); #1409 closed as a duplicate of #1334.
- 2026-10-15: **P-1: #1355 parenthesized comparisons are not chained** (#1384, contributor @hari2353: `parse_comparison_expression` desugars `a op1 b op2 c` only when `a op1 b` was built by its own loop, `prev_is_bare_comparison`; a comparison-shaped left operand came through parentheses. Printing keeps the nested comparison's parentheses through `operand_sql` (#1471), `IN` / `IS NULL` included. Neo4j 5.26 oracle: 22 constant and 10 data queries agree (main: 20 wrong); corpus goldens unchanged, TCK 589/591 (2 skipped)).
- 2026-10-13: **P-1: #1395 a CTE read twice is lowered stable** (`bound_plan::lower::lower_over`: when the plan reads a CTE more than once, the query is lowered again with `Lowerer::stable`; the CTEs the two lowerings spell differently are the order-dependent ones (`unwind::changed_ctes`), and if one is read twice, directly or through readers (`unwind::rereads`), the stable plan is used. Stable: an unordered `collect()` in a CTE is `Lists::fixed_order` (ClickHouse `arraySort`, Spark `array_sort` by `variant_key`), the final SELECT's lists keep their order; a paged CTE and `number_rows` break ties by every column (`Lowerer::tie_breaks`: node / `edge_id` identity raw, a several-labels node's identity and every value by `CypherUnion::distinct_key`). The S11g refusal of re-read UNWIND numbering is lifted. A drive right after an aggregating WITH that reads an aggregated value joins on the WITH's grouping keys (`Lowerer::grouped_drive`, OPTIONAL and subquery drives): float aggregates and lists of maps. Spark's `CypherUnion::order_key` is `typeof` + `to_json` (a node's STRUCT casts to no VARIANT; review finding). Corpus: 7 LDBC goldens change (BI 8, 13; IC 1, 3, 5, 10; IS 2), SF1 results identical, IC1 +0.06 s; a LIMIT over scalar values read twice sorts by keys (3M rows 0.04 → 0.12 s). Follow-ups: Spark DISTINCT of a VARIANT list in a drive (as on main)).
- 2026-10-13: **Stale-issue sweep 2 + the ends-identity rule in the wiki** (#1331 #1356 closed as by design, user 2026-10-11: without `edge_id` a relationship is its stored ends; `Schema-Basics.md` / `Edge-ID-Best-Practices.md` now say so). Sweep 2 re-ran the 48 open issues #1331-#1447 on main 38fabc22: closed #1365 (mixed list as a grouping key), #1366 (LDBC union labels), #1403 (dup of #1436); partly fixed #1352 #1362 #1383 #1398; filed #1491 (ORDER BY a mixed list; 25.8 mixed lists) and #1492 (`COUNT { }` / `COLLECT { }` do not parse). Still silent-wrong (P-1 first): #1395 (a CTE read twice disagrees: 0 vs 1000 matched in 4 of 6 runs), #1396, #1393, #1360, #1402 (walk constraints as text), #1398/#1355 (#1384 pending).
- 2026-10-13: **P-1: #531 checking that an embedded node's rows agree** (user 2026-10-13: an error, not a warning; then "let's not check duplicates by default": `CLICKGRAPH_CHECK_NODE_PROPERTIES` / `cg --check-node-properties` opt in to `FunctionMapper::one_value` in the embedded node relation, counted by `CypherUnion::distinct_key`: ClickHouse `uniqUpTo(1)` of its hash + `throwIf`, Spark `count(DISTINCT)` + `raise_error`; `cg schema validate --data` (`graph_catalog::node_property_check`) checks it in ClickHouse, sampled by node id, `--full` for every row; the ClickHouse distinct key no longer fails on a NaN; reads from a relationship's row are not checked, routing them through the grouped scan measured 3-10x slower). Same day, a stale-issue sweep re-ran every issue filed before the legacy planner's deletion on main d70a1f85 with brute-force or Neo4j oracles: 45 closed as fixed or obsolete (#592 #615 #627 #640 #840 #887 #924 #927 #933 #989 #1007 #1036 #1037 #1062 #1089 #1105 #1106 #1127 #1149 #1155 #1157 #1160 #1177 #1178 #1184 #1186 #1189 #1190 #1203 #1210 #1235 #1244 #1249 #1259 #1263 #1292 #1300 #1302 #1304 #1305 #1306 #1307 #1310 #1311 #1312), #1316 closed (oracle scorecard reproduces, no BUG entry left); still open: #504 (array-valued edge column), #1068 (temporal output), #1099 (retitled: per-level path expansion, deferred); new #1487 (temporal constructors).
- 2026-10-13: **P-1: a NULL list told by its source** (#1377 #1364 #1454 #1415; user 2026-10-13: held as `[]`, `IS NULL` / `size` / `coalesce` / `count` / `collect` / `+` / `IN` / `=` / grouping read the NULL's source, `bound_plan/lower/null_list.rs`; a WITH carries `{v}__null`; the final RETURN returns NULL).
- 2026-10-13: **#1476 `db.ping()`** (cypher-shell connects in `--neo4j-compat-mode`).
- 2026-10-13: **P-1: #1432 a date is not the string of its text in DISTINCT / UNION** (ClickHouse distinct key: string-like types share a kind, others are their type's; containers follow-up #1482).
- 2026-10-13: **P-1: #1412 a simple CASE never matches NULL** (`CASE x WHEN w` lowered as `CASE WHEN x = w`, through the lowering's `=`; TCK green).
- 2026-10-13: **P-1: #1423 `x IN` a list expression is three-valued** (the bound plan lowers it to a `CASE` over `FunctionMapper` spellings on both dialects; `null IN []` is false; LDBC IC12's filter gives the same rows).
- 2026-10-13: **P-1: #1479 a list comprehension's `|` next to a name** (`[x IN l|x]` parses; only `WHERE` must be a word).
- 2026-10-13: **P-1: #1411 what follows a procedure's YIELD** (WHERE / RETURN / ORDER BY / SKIP / LIMIT applied on HTTP and Bolt; the rest refused; #1320 closed as fixed by the bound plan).
- 2026-10-13: **P-1: #1472 embedded graph values displayed** (`result_display::format_value` prints the Neo4j JSON node / relationship maps as `(:A {…})` / `[:T {…}]`; the openCypher TCK passes in full: 589 passed, 2 skipped).
- 2026-10-13: **P-1: #1470 a comparison's value as a value** (`toString()` of it is `'true'`; against a number or a string it is not equal and has no order; a comparison / `IN` / `IS NULL` / `NOT` operand of another is parenthesized; two TCK Boolean1 scenarios pass).
- 2026-10-12: **P-4c S14b: the embedded write cutover** (what `bound_plan::write` does not plan is "Not supported", with what to use instead; the legacy write planner is no longer reached).
- 2026-10-12: **P-4c S13d: embedded DELETE … RETURN as Neo4j** (read before the writes; deleted-node property reads Neo4j's error).
- 2026-10-12: **P-4c S12f: `allShortestPaths` and shortest-path elements on Databricks** (the search keeps the paths on Spark; Databricks lowers 1442 of 1442).
- 2026-10-12: **P-4c S11o1: the official LDBC queries in the census corpus** (the LDBC schema's `Message` label value fixed).
- 2026-10-12: **P-4c S14a: the Databricks read cutover** (what the bound plan does not translate is an error on every dialect).
- 2026-10-12: **P-4c S13c: embedded SET / REMOVE … RETURN on the bound plan** (re-read after the writes, refused where it would read other records).
- 2026-10-12: **P-4c S13b: embedded CREATE of nodes on the bound plan** (`BoundWrite::Create`, `lower_records`, `INSERT … SELECT` per record).
- 2026-10-12: **P-4c S13a: embedded SET / REMOVE / DELETE on the bound plan** (`bind_write_statement`, `bound_plan::write::plan_write`, `lower::write`; `RowSource::Sql` / `Read`; #1436 filed).
- 2026-10-12: **#1427**: `RETURN p ORDER BY length(p)` internal error (a returned path's item reads the path's elements; grouped, through `any_non_null`).
- 2026-10-12: **P-4c S12e: shortestPath and union walks on Databricks** (`ShortestPathSearch::recursive_steps` / `stops_early` / `grouped_steps` / `nested_recursion`; #1427 broadened).
- 2026-10-12: **P-4c S12d: UNION and grouped maps on Databricks** (`FunctionMapper::cypher_union`: VARIANT columns grouped by a kind-and-text key; map literals as VARIANT objects; executor parses VARIANT JSON).
- 2026-10-12: **#1426** (PR #1429): ClickHouse embedded-node array property read NULL (`anyIfOrNull`); #1430 filed.
- 2026-10-11: **P-4c S12c: graph values on Databricks** (`FunctionMapper::graph_values`: VARIANT objects, `ARRAY<VARIANT>` paths; `GraphValues::tuple_text` / `tuple_value_text`; executor reads VARIANT / MAP / STRUCT JSON; review: composite path keys agreed; #1426 / #1427 filed).
- 2026-10-11: **P-4c S12b: lists on Databricks** (`FunctionMapper::lists`: `filter` / `transform`, ordered `collect_list`, `Lists::tuple` positional structs, `Lists::or_empty`, `MAP<STRING, VARIANT>` maps; review: `in_list_expression`, `try_element_at`, map values via `to_variant_object`; #1420 / #1421 / #1423 / #1424 / #1425 filed).
- 2026-10-11: **P-4c S12a: UNWIND and embedded nodes on Databricks** (`FunctionMapper::array_join_clause` / `unwind` / `one_type_guard` / `any_non_null` / `list_size`, `scripts/oracle/spark/`).
  - Databricks lowers 1289 corpus queries (was 1135); a ClickHouse-vs-Spark differential over the same data: 1128 equal, the rest ties, schema-expression artifacts or filed (#1412–#1416, #1418, #1419). Spark `split` delimiter quoted (regex); Spark `range` empty when its step leads away; UNWIND positions by `posexplode` (the list read once).
- 2026-10-11: **P-4c S11j: the ClickHouse cutover** (`src/translate.rs`, `SqlDialect::reads_fall_back_to_legacy`, `TranslateError::Unsupported`, `BindError::NotARead`).
  - ClickHouse reads go through the bound plan only: what it does not lower is an error; text the clause-list parser rejects (a query without RETURN) is a syntax error on every dialect. `CLICKGRAPH_BOUND_PLAN` removed. Live suite: 4827 passed (only the 9 pre-existing multi-tenant failures).
- 2026-10-11: **P-4c S11n: lambdas of higher-order functions** (#1408, `src/bound_plan/lower/expr.rs`, `FunctionMapper::lambda`).
  - `ch.arrayFilter(x -> …, l)` and the like lower; the wiki's examples give legacy's results; a body giving a node / relationship / map and repeated parameters are refused (review).
- 2026-10-11: **P-4c S11m: a map's keys** (#1407, `src/bound_plan/lower/mod.rs` `export_map_keys`, `expr.rs` `map_key`).
  - A map literal a WITH projects carries each key as its own column; `m.k` / `m['k']` read it in its type, NULL for a missing key. 12 shapes equal to Neo4j (legacy errors on 5, wrong on 5).
- 2026-10-11: **P-4c S11l: id() as a value** (#1406, `src/bound_plan/lower/expr.rs`, `ResultKind::RelId`, `element_id_number`).
  - A node's id as a value is its key; ids compared with ids compare the elements; a carried node id stays one; `RETURN id(r)` is Bolt's number for `r` on Bolt, HTTP JSON and the library (element id text in text formats / SQL). Live: `id(r)` = `r.id` on every row.
- 2026-10-11: **P-4c S11k: FINAL on a joined table** (#1405, `src/bound_plan/lower/mod.rs` `emit`, `Join::use_final`).
  - A joined FINAL table is `JOIN t AS a FINAL`; it was refused (legacy read it without FINAL: stale versions). Equal rows on versioned-vs-deduplicated differentials (incl. ALIAS / MATERIALIZED columns, filters, CollapsingMergeTree, server engine detection).
- 2026-10-11: **P-4c S11h: edge `constraints:`** (#1400, `src/bound_plan/lower/mod.rs` `rel_constraint`, `constrained_rows`, `expr::bind_edge_constraint`).
  - A relationship of a constrained definition exists only where the constraint holds of its two nodes: single hops either way, unions of definitions, walks (the generator's forward, or the union walk) and shortest-path searches. Found by a trial of the ClickHouse cutover (34 live tests the corpus census misses).
- 2026-10-11: **P-4c S11i: shortestPath over one fixed-length relationship** (#1401, `src/bound_plan/binder.rs` `PatternBuilder::rel`).
  - A relationship of a shortest-path pattern written without a length binds as `*1..1` (identical SQL), named or not, as Neo4j binds it. The 10 live tests of #1205's bare-hop form pass without the fallback.
- 2026-10-11: **P-4c S11g: SKIP / LIMIT and collect() after an UNWIND of rows in no order** (#1394, `src/bound_plan/lower/mod.rs` `ordered_unwinds`, `unwind.rs` `number_rows`).
  - An UNWIND whose order a later SKIP / LIMIT or collect() relies on numbers the rows in any order first, its elements following each row in list order; other UNWINDs unchanged. Every lowered shape equal to Neo4j; corpus 1442 lowered (was 1440).
  - Review fix: a CTE depending on that numbering read twice (a drive or a path seed after `WITH … LIMIT`) gave wrong rows on large tables; such plans fall back (follow-ups #1395 re-read class, #1396 mixed-integer lists, #1397 collect cost).
- 2026-10-11: **P-4c S11f: UNION ALL columns of different labels or definitions** (#1391, `src/bound_plan/lower/union.rs` `mixed_elements`, `Query::as_values`).
  - A UNION ALL column of nodes of different labels or relationships of different definitions is a value in every arm (UNION, not ALL, of such a column stays refused). Every lowered shape equal to Neo4j (legacy errors on all); corpus 1440 lowered (was 1439).
- 2026-10-11: **P-4c S11e: id() compared with integers, ORDER BY id()** (#1386, `src/bound_plan/lower/expr.rs` `id_comparison`, `id_function::resolve_node_id`, `ReadOptions::id_mapper`).
  - `id(n) = / <> / [NOT] IN` integer literals read the server's ids as the `id()` rewrite does (the key in the library); ORDER BY an `id()` sorts by the key. Fixed: a Bolt-cached id decoded on HTTP kept Browser's `-` (Code 53). Live HTTP / Bolt on vs off: equal or legacy wrong. Corpus 1439 lowered (was 1437).
- 2026-10-11: **P-4c S11d: label(), and id() of what matches nothing** (#1382, `src/bound_plan/lower/expr.rs` entity functions).
  - `label(n)` as the legacy pipeline reads it (one label, the label column of a union, NULL where unmatched; list elements); `id()` of an impossible element is NULL. Corpus 1437 lowered (was 1428); every `label()` shape equal to Neo4j's `labels()[0]`.
- 2026-10-11: **P-4c S11c: lists of lists of nodes or relationships** (#1379, `src/bound_plan/lower/elements.rs` `list_value`, `expr.rs` collect of element lists).
  - `collect()` of never-NULL element lists; nested list values per depth. Retires the last #1375 repro. Every lowered shape equal to Neo4j; corpus / scorecard / live suite unchanged.
- 2026-10-11: **P-4c S11b: count() of lists of nodes or relationships** (#1376, `src/bound_plan/lower/expr.rs` `aggregate_fn`).
  - `count(l)` counts rows; `count(DISTINCT l)` distinct lists by element identities in order. Retires the legacy fallback's miscount (#1375) except where `collect()` of a list of lists still falls back.
- 2026-10-11: **P-4c S11a: path list functions** (#1374, `src/bound_plan/lower/value.rs` `count_graph_value`, `graph_size`).
  - `count(p)` / `count(DISTINCT p)` of paths and their lists; `length()` of a path's nodes / relationships as their size (legacy-compatible; `length(r)` of a variable-length list stays refused, as legacy and Neo4j); `size()` of a carried list an OPTIONAL MATCH may leave NULL.
  - Every lowered generated shape equal to Neo4j; corpus 1428 lowered (was 1420); scorecard one CG_ERROR → MATCH; live suite unchanged.
- 2026-10-11: **P-4c S10b: text only the clause-list parser reads** (#1369, `translate::translate_text_read` / `clause_list_use_name`). S10 complete.
  - `WITH a MATCH .. MATCH ..`, several UNWINDs after a WITH, MATCH after OPTIONAL MATCH after a WITH, free-standing ORDER BY / SKIP / LIMIT now run on HTTP, `/query/sql`, Bolt and the library (embedded / FFI / `cg`); what the bound plan does not translate keeps the legacy parse error.
  - 15 generated shapes equal to Neo4j; scorecard unchanged (no corpus query uses the syntax); live suite 4826 passed (9 multi-tenant failures pre-existing).
- 2026-10-11: **P-4c S10a: the bound plan is the default** (#1367, `translate::BoundPlanMode::from_env` on unless `CLICKGRAPH_BOUND_PLAN=off`; `TranslateError::Invalid`).
  - A bind error Neo4j also gives is the query's error (HTTP 400 / Bolt), not a legacy fallback; `/query/sql` and the export inner queries now pass the query text, so every route agrees.
  - Scorecard regenerated on the default: 57 CG_ERROR and 22 MISMATCH → MATCH; 4 → CG_ERROR, all reads of undeclared properties (user rule; EXTENSION). Oracle off vs on (20 schemas): 197 wrong → right. Live suite: 4825 passed, remaining failures pre-existing; 67 legacy-contract tests rewritten against Neo4j / brute-force oracles; `test_denormalized_edges` no longer replaces the shared `denormalized_flights` schema.
  - LDBC SF1: +3.5% total; slower queries are legacy-wrong (short-2, bi-6) or ≤1.6× (bi-5, bi-18); no right → wrong by hand-written ground truth. Filed #1364, #1365, #1366 (LDBC schema cannot say a Post is a Message).
- 2026-10-11: **P-4c S8d2c: composite ids in values and lists** (#1363, `emit_id_expr` under `composite_by_columns`, `src/bound_plan/lower/value.rs` `element_id_sql`, `elements.rs` `Layout`, behind `CLICKGRAPH_BOUND_PLAN=on`). S8 complete.
  - The lowering's walks spell a composite id as its tuple's text (collision-free, as S8d2a/b's keys); values' identities use it; element ids follow the contract (`|`-joined parts); list tuples hold a slot per id column; `count(DISTINCT)` of a list element of a composite identity counts its tuple; composite shortest paths read as paths with conditions are lowered.
  - Sweeps: 53 value / list shapes, every lowered one equal to Neo4j but `collect` order, shortest-path picks among equals (checked) and a comparator note. Oracle unchanged; mutation check 5 of 5; live suite unchanged.
  - Review: 2 findings fixed (a node with a NULL first id part dropped from lists and counts: a composite node is NULL when every part is; a NULL part made the element id NULL, which Bolt blanked). Filed #1362 (UNION of tuple and value lists, single ids too); #1354 (S8d1) remains.

- 2026-10-11: **P-4c S8d2b: walks of several definitions between composite ids** (#1361, `src/bound_plan/lower/mod.rs` `walks_by_keys` / `walk_key` / `walk_key_sql`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - A union walk that can visit a composite-id label goes by keys: every node's walk id and each relationship row's end is its identity as a text (label and the text of its id's tuple); the trails, search and ends' recovery read them as before; the first node is restricted and the ends tied by that key. Rows with a NULL part in a composite end relate nothing. A relation holding a key tie keeps its join order. Single-id walks unchanged.
  - Sweeps: 27 union-walk shapes, all lowered ones equal Neo4j (legacy wrong / erroring on 20); the review's 80+ rerun after fixes: equal but the undeclared-property rule. Oracle unchanged; mutation check 6 of 6; live suite unchanged.
  - Review: 2 findings fixed (a composite `to` end not NULL-filtered; Code 47 when a key tie was moved before its node). Filed #1360 (text keys vs differently typed columns, also S7b3b / S8d2a).

- 2026-10-11: **P-4c S8d2a: shortest paths between composite ids** (#1359, `src/bound_plan/lower/path.rs` `composite_key` / `Search::node_key`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - The shortest-path search keys a node by the dialect's text of its id's tuple (`toString(tuple(bank, num))`: no two ids share it, unlike the generator's `|`-joined text), computed where it reads a node or a relationship's end; the relation's ends are tied by the same key. Conditions the search cannot hold pick among the generator's trails keyed alike from their `start_<col>` / `end_<col>` (`vlp_{var}_keyed`). A relationship row with a NULL end part relates no node.
  - Sweeps: 20 composite shortest-path shapes, all equal Neo4j (legacy wrong / erroring on all 20); the review's 49, rerun, equal but older gaps. Oracle unchanged (no corpus query); mutation check 5 of 6 (the sixth a pushdown, pinned). Live suite unchanged.
  - Review: 2 findings fixed (NULL id parts related nodes; MATERIALIZED / ALIAS columns through `SELECT *`). Known gap: parts spelled differently by node and edge column types (FixedString vs String). Filed #1358 (undirected walks over columns of other signedness) and #1360 (text keys vs differently typed columns).
  - Not lowered (S8d2c): a composite shortest path read as a path (`RETURN p`, `nodes(p)`, `DISTINCT p`).

- **#1360 addressed (PR #1498).** A by-keys walk compares
  its keys as *text*, so two columns of different types spell differently and never join
  (`toString(Date)` vs a `DateTime`'s; `toString(Bool)` `'true'` vs a `UInt8`'s `'1'`).
  Each key part is now cast on **both** sides to the least common type of that part's
  (node, edge) pair, folded across every relationship type in the walk because the node
  key is one CTE shared by all of them. The target is always the wider type — an earlier
  version of this PR cast the edge side *down* to the node's type, which widened a `Date`
  to midnight and matched rows `=` correctly refuses (review finding). Nullable on either
  side keeps the `Nullable(..)` wrapper (`Code: 349` otherwise), at any wrapper depth —
  a `LowCardinality(Nullable(String))` is a nullable part, whose plain-String fold died
  `Code: 349` on a NULL one (review round 3) — and a `DateTime64` folds to the **finer**
  scale, the one `=` compares in (either side's own would truncate the other's digits and
  match what `=` refuses; review round 3). The fold is a function of the set of sides,
  not their discovery order (a pair outside the table once made the reach order-dependent;
  round 3). Covered: single and composite ids, per part; `Date`/`DateTime`/`DateTime64(scale)`;
  `FixedString`/`String`; `Bool`/`UInt8`; `Float32`/`Float64` (both cast to `Float64`, the
  type `=` compares them in — equal texts, unequal values, was the table's reverse row).
  Not covered: time columns in different zones are left uncast (a zone-less target keeps
  each column's zone, so one local text would match two instants), so a pair of one instant
  (`DateTime('Asia/Tokyo')` against `DateTime64(3,'UTC')`) stays unmatched — a follow-up
  would spell the target's zone. The fold is
  recorded under a walk's own arms before any of its restrictions are spelled, and dropped
  when the walk returns (round 3; before, a filtered or bound end read a fold a previous
  walk over a shared label had left — or none — and its seed matched nothing, and queries
  main gets right lost rows). The id parts' types come from the columns
  `auto_discover_columns` reads: a declared-`property_mappings` table has none, so its
  keys spell no casts and stay as on main (not covered; reading its types too needs a
  per-mode design — `cg sql`, Databricks and embedded chdb have no `system.columns` to
  read, and `node_id.dtype` also decides Bolt `id()` decoding). The lowerer takes the
  casting dialect from the query context (round 3; it always used ClickHouse before).
  Covered spellings: the union walk's node CTE, its relationship ends, its filtered and
  bound walks' seed rows, and the tie-back that recovers a shortest path's ends — plus,
  of the review's item 6, the *single-definition* composite `shortestPath`: its BFS
  keys (`path::Search`), the search's keyed trails, and the search's pair tie-backs now
  spell the same fold the union walks do (the fold is computed once per walk from the
  node's and the edge's ends' part types, `Lowerer::path_key_targets`). A single-column
  id's BFS joins its columns typed `=`, which already compares in ClickHouse's common
  type: its SQL is unchanged. #1358 (other signedness) and the walk-constraints text gap
  (#1402) remain.

- 2026-10-11: **P-4c S9: subquery expressions** (#1357, `src/bound_plan/expr.rs` `hoist_subqueries`, `binder.rs` `bind_subquery`, `src/bound_plan/lower/subquery.rs`, `FunctionMapper::null_safe_equal` / `Lists::collect_all`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - `EXISTS { … }`, pattern predicates, `exists(pattern)`, `size(pattern)` (Cypher 4's; Neo4j 5's `COUNT {}`), `size([pattern …])` and pattern comprehensions of values are bound as MATCHes over the expression's scope (an explicit correlation set, carried as the placeholder's arguments) and lowered as a LEFT JOIN of their matches grouped by the correlation: a boolean, count or NULL-keeping list per row. The drive reads a copy of the rows, so subqueries apply mid-MATCH, inside OPTIONAL MATCH and nested. A WITH WHERE reading a subquery of projected names is a filter after the projection.
  - Oracle: 9 queries wrong → Neo4j-equal, none the other way; corpus lowers 1420 (was 1398). Sweeps: 144 lowered shapes on five graphs, every one equal to Neo4j but 5 of the older parallel-row walk gap; the review's 400, rerun, left only filed / older defects and list order. Mutation check 8 of 8. Live suite: only legacy-refusal tests and now-correct goldens changed.
  - Review: 2 findings fixed (NULL-safe join keys past two relations, Code 403; an `EXISTS` compared with `=`), drive cost fixed; #1355 (parenthesized comparisons chained), #1356 (fixed-length parallel rows without `edge_id`) filed.
  - Not lowered: subqueries inside comprehensions / `reduce` / lambdas, property maps, the ORDER BY / WHERE of an aggregating or DISTINCT projection reading an input variable, an ORDER BY reading a projected name; comprehensions of nodes / relationships / paths.

- 2026-10-11: **P-4c S8d1: walks between composite ids** (#1353, `src/bound_plan/lower/path.rs` `standard_layout` / `edge_identity_sql`, `CteGenerationContext::composite_by_columns`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - A walk of one definition between composite ids joins each step, ties its ends and restricts its first node by the ids' columns, never by the generator's pipe-joined text (two ids can share it: `('B|1','2')`, `('B','1|2')`; legacy's walks conflate them). Composite relationships are identified by `edge_id` or their stored ends' columns (hop-vs-walk uniqueness; shortest paths over a composite `edge_id`).
  - Oracle: composite_id 12 → 15, the rest unchanged; corpus lowers 1398 (was 1380); sweeps on two scratch graphs: 30 lowered shapes equal Neo4j (legacy wrong / erroring on 22); mutation check 4 of 5 by the sweep (the fifth a pushdown, pinned by a unit test); live suite unchanged.
  - Review: no wrong answer of this slice's; an end of fewer columns than its node's id and a composite id column named `id` now refused; #1354 filed (NULL id parts dropped from zero-length walks), #1352 extended.
  - Next (S8d2): shortest paths and union walks between composite ids, composite ids in values and lists.

- 2026-10-11: **P-4c S8c: polymorphic edges and label-column node tables** (#1351, `graph_catalog` `GraphSchema::with_discriminators_as_filters`, `bound_plan/labels.rs` `Feasibility`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - A polymorphic edge is, in the lowering's view, a definition per type and pair of end labels whose rows are those its type / label columns name (a `filter:`); labels sharing a table through `label_column` are its rows of their value. `$any` ends are every label or the closed `*_label_values` (label inference alike). A polymorphic edge on a node table is read as written (not #632). A walk of one definition over a filtered / parameterized / FINAL table is the walk of definitions (S7b3a) instead of refused.
  - Not lowered: discriminators the filter grammar cannot hold; a label pair a standard definition of the type also joins (config-unsupported mix).
  - Oracle: polymorphic schemas MATCH 144 → 170, the 13 earlier unchanged; corpus lowers 1380 (was 1237). Sweeps on four scratch graphs: 95 lowered shapes all equal Neo4j (legacy wrong / erroring on 59). Mutation check 14 of 14. Live suite: 10 polymorphic walk tests now pass; legacy refusals / SQL-text tests changed, answers equal Neo4j. Review: 1 finding fixed (an FK edge on a table labels share read every label's rows: an FK edge's rows are now its owner's); #1352 filed (union walk over edge_ids of different types).

- 2026-10-11: **P-4c S8b: nodes embedded in edge tables** (#1350, `graph_catalog` `GraphSchema::with_node_relations` / `NodeRelation` / `set_node_definitions`, `src/bound_plan/lower/embedded.rs`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - An embedded label (denormalized into its edges' tables) is the relation of its roles: a `UNION ALL` of each role's columns, grouped by id (`any`, one-type guard across sources); every scan, tie, union, walk and value reads it as a node table. A node of the clause is read from its first relationship's row when that row holds all it is read for (legacy's join shape). A foreign denormalized label is its own table; uniqueness compares one definition's relationships; coupled edges are two relationships tied through their shared node (Neo4j's answer; legacy reads one row). Composite ends listed in another order are reordered; a label both embedded and in own tables is not lowered.
  - Oracle (13 schemas, on vs off): 159 wrong/erroring → Neo4j-equal, 4 known the other way (undeclared-property rule; zeek `IP.port` differs across one IP's rows). Corpus lowers 1237 (was 925). Sweeps: every lowered shape equals Neo4j but `collect` order and inconsistent properties. Mutation check 14 of 14. Live suite: no wrong answer; legacy SQL-text / refusal / contract tests changed (the contracts' new answers equal Neo4j). Review: 4 findings fixed.

- 2026-10-10: **P-4c S8a: FK edges** (#1349, `graph_catalog` `RelationshipSchema::is_edge_row_table` / `GraphSchema::with_fk_edges_as_edge_rows` / `Identifier::crosses_positionally`, `src/bound_plan/lower/path.rs` `standard_layout`, behind `CLICKGRAPH_BOUND_PLAN=on`). S8 split: S8a FK edges, then denormalized nodes, polymorphic edges / node tables, composite ids.
  - An FK edge (its table one of its ends' node tables) is read as a table of relationships: the relationship and each end their own reads, tied on ids; walks by the generator's edge-table walk. A self-referencing one relates each row's node to the node it references, whichever of `from_id` / `to_id` holds the reference (#632, legacy's and the wiki's reading); its table is read with its node's view parameters and FINAL. Crossed composite ends (same columns, other order) are refused, also for edge tables (S4 lowered them crossed).
  - Oracle MATCH 409 → 425 (one correct → error by the undeclared-property rule); corpus lowers 925 (was 787); sweeps on five graphs: every lowered shape equals Neo4j; mutation check 6 of 6; live suite: only SQL-text / legacy-encoded tests and now-correct goldens changed. Review: 3 findings fixed (self-referencing FK edges ran backwards; FK edge on a parameterized view; FINAL). #1348 filed (legacy crossed-composite guard gaps).
  - Known cost: the table is read twice (relationship and its own node); eliding the node's read is a later optimization.

- 2026-10-10: **P-4c S7e3: map literals as values** (#1347, `src/bound_plan/lower/expr.rs` `map_literal`, `Kind::Map`, `FunctionMapper::lists().map_of`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - A map literal is a `Map(String, Dynamic)` (as S6c's graph values): typed output (S4 stringified values), maps of any keys of one type; DISTINCT / grouping / UNION by S7d's DISTINCT key; `keys()` = `mapKeys`; temporal / spatial constructors keep their map form.
  - Reading a map's value (`m.k`, `m['k']`), map comparisons, ORDER BY / DISTINCT aggregates / min / max of maps, other functions of maps are refused: two review rounds found named tuples unsound (positional comparison) and `Dynamic` reads wrong (25.8 joins across integer widths match nothing, booleans equal numbers, NULL counted). Typed per-key values are a later slice.
  - Map shapes: 23 of 24 equal Neo4j (the other `duration`'s format, older); UNION sweep 145 (was 143); no regression elsewhere; oracle and live suite unchanged. Mutation check: 5 of 7 (2 unobservable, unit-test pinned).

- 2026-10-10: **P-4c S7e2b: a walk's nodes and relationships as lists** (#1346, `src/bound_plan/lower/path.rs` `PathCall::tuples` / `Search`, `elements.rs` `walk_tuples` / `path_tuples`, generator `PathValues::columns`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - A walk of one definition (generator or shortest-path search) carries `path_node_tuples` / `path_rel_tuples` when its nodes / relationships are read as a list's elements (demand pass: reads inside expressions, UNWIND lists, WITH items); the recursive CTE's empty list is typed by `(SELECT groupArray(tuple(…)) FROM t WHERE 0)` (ClickHouse 25.8 cannot convert later rows to `Array(Nothing)`). `nodes(p)` / `relationships(p)` of paths with walks and `-[r*]->` lists are lists of elements in path order.
  - Sweeps: every lowered shape equals Neo4j but known older gaps; no regression on the S7e1 / S7e2a sets. Mutation check: 7 of 7. Oracle unchanged (MATCH 409), corpus lowers 793 (was 788); live suite unchanged (`length()` of a list is refused, as in Neo4j). Review: one regression fixed (a composite `edge_id` walk now carries no tuples instead of failing to legacy).
  - Not lowered: walks of several types or labels, OPTIONAL paths, a shortestPath WHERE holding a comprehension.

- 2026-10-10: **P-4c S7e2a: lists of nodes and relationships** (#1345, `src/bound_plan/lower/elements.rs`, `Kind::Element`, behind `CLICKGRAPH_BOUND_PLAN=on`). S7e2 split: S7e2a lists built from the current rows, S7e2b a walk's nodes / relationships (variable-length and shortest paths).
  - A list's element is a typed tuple (a node's id and declared properties; a relationship's ends, `edge_id`, properties): `collect(n)`, `[a, b]`, fixed paths' `nodes(p)` / `relationships(p)`, carried by WITH; elements (UNWIND variables, comprehension parameters) read slots (typed: sortable, groupable, aggregatable — `Dynamic` values are not), compare by identity, `type()`, label tests, `count`, `collect`; returned as S6c values. Mixed labels / values, indexing, `head`, ORDER BY an element and other functions over elements are refused.
  - Sweeps: every lowered shape equals Neo4j but unordered `collect` orders; review's ~400 shapes none worse than legacy. Mutation check: 10 of 10. Oracle unchanged (MATCH 409), corpus lowers 788 (was 784); live suite unchanged. Review: 3 wrong answers fixed (mixed lists returned raw tuples; a boolean on an integer column read 1 / 0; `+` of lists of different labels).
  - Known (older): parallel equal relationships with no `edge_id` are one in DISTINCT; relationship `elementId`s are built from their ends (Bolt merges parallel ones).

- 2026-10-10: **P-4c S7e1: lists of values** (#1344, `src/bound_plan/lower/expr.rs` `comprehension` / `element` / `list_addition`, `unwind.rs` `Kind`, `mod.rs` `order_collect`, `FunctionMapper::lists`, behind `CLICKGRAPH_BOUND_PLAN=on`). S7e split: S7e1 values, S7e2 lists of nodes / relationships / paths, S7e3 maps.
  - List comprehensions over values (`arrayFilter` / `arrayMap`, NULL of a NULL list, nested, a kind UNWIND reads); boolean list elements cast (`[1, 0]` → `[true, false]`); `collect()` over ordered rows (rows numbered first, values sorted by the number; DISTINCT keeps the first); the binder moves an aggregate's `DISTINCT` to the whole argument; `+` with a list concatenates (ClickHouse `plus` adds arrays element by element); an aggregate in a comprehension body is an error, as in Neo4j.
  - Sweeps: 138 shapes on the S7d graph, 133 equal Neo4j (legacy 103); the review's 344 shapes on a graph of Decimal / Date / LowCardinality / arrays, 316 equal Neo4j (legacy 214); no shape worse than legacy; the rest are known gaps (map values S4/S7e3, `x / 2` #847, mixed-type lists, NULL lists, parse gaps). Mutation check: 13 of 14 (the survivor, an ordered `collect` without its sort, answers alike because ClickHouse happens to keep the window's order; unit tests pin it). Oracle MATCH 409 unchanged; live suite unchanged but the flaky timing test. Review: 2 wrong answers fixed (list `+`, `max(DISTINCT a > 1)` shown as 1 / 0), loud errors fixed (comparing two comprehension parameters).
  - Not lowered: comprehensions over nodes / relationships / paths (S7e2); `+` of a list and a value that may be NULL; Databricks. Quantifiers (`all`, `any`, …) do not parse on either path.
- 2026-10-09: **P-4c S7d: Cypher UNION / UNION ALL** (#1343, `src/bound_plan/lower/union.rs`, `FunctionMapper::cypher_union`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - Each arm is lowered on its own to a CTE of its RETURN's columns in the UNION's order (matched by name), keeping its ORDER BY / SKIP / LIMIT; one `UNION ALL` CTE reads them. Values are cast to `Dynamic` (ClickHouse's common type of `Bool` and an integer converts one into the other). UNION ALL with an ordered arm: ordered by arm, then by `row_number()` over the arm's keys. UNION: grouped by each column's `(kind, text)` (`1` = `1.0`, ≠ `'1'` ≠ `true`; FixedString / Enum / UUID / dates are strings) and by each returned element's identity (an `edge_id` that is not a property; a relationship's graph value has its ends' `elementId`). Fixed on the way: the demand pass ignored the arms' RETURNs (an OPTIONAL or several-label element failed "not exported").
  - Sweep (152 shapes, 26 row for row): 145 lowered, 143 equal Neo4j, 2 a map literal's value type (S4); legacy wrong on 42, errors on 53, orders 2 differently. Mutation check: 19 of 19. Oracle MATCH 408 → 409; live suite unchanged but for that UNION's scorecard entry (now correct). Review (about 250 queries): fixed the DISTINCT key's string kind (FixedString / Enum / UUID / dates), `-0.0`, map-literal key order, and a node with a `Dynamic` column (Code 44).
  - Not lowered: a node against a value or a node of another label in one column; Databricks.
- 2026-10-09: **P-4c S7c: UNWIND of a list of values** (#1342, `src/bound_plan/lower/unwind.rs`, `FunctionMapper::unwind`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - The rows so far become a CTE whose SELECT repeats each row per element (`ARRAY JOIN` after the joins), exporting the scope plus the element. Whether the expression is a list is decided from it (`Kind`): an empty list / NULL gives no rows, a value that is not a list is the list of itself, a value of unknown type must be a list (`arrayConcat` fails otherwise, instead of a map's entries becoming rows). Order: one input row → by position; ordered rows → numbered, then by position; several rows in no order → `Lost` (a later SKIP / LIMIT / `collect()` not lowered).
  - Sweep (138 shapes, 38 row for row): 120 lowered, 117 equal Neo4j, 1 a map literal's value type (S4), 2 loud; legacy wrong on 14, errors on 25. Mutation check: 13 rules, 10 caught by the sweep, 3 by unit tests. Oracle and live suite unchanged. Review (about 280 shapes on three graphs): no wrong row count; fixed boolean elements (1/0), `split()` of NULL, and the `NOT a IS NULL` precedence of the NULL test.
  - Not lowered: lists of nodes / relationships / paths and a property of a map element (S7e); Databricks. Shapes only the clause-list parser takes (`MATCH .. UNWIND .. MATCH`) still fail to parse on the server until the seam parses with it first.
- 2026-10-09: **P-4c S7b3b: shortestPath / allShortestPaths over several types, definitions or labels** (#1341, `src/bound_plan/lower/path.rs` `Search` / `UnionWalk::search` / `union_ends_cte`, `mod.rs` `build_union_path` / `shortest_relation` over `path::Walk`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - The S6b / S6d search, walk back and pick read a `path::Search` (one table's, SQL unchanged; or a union walk's, a node identified by its `label:id` text, relationship rows carrying their ends' texts); pairs' ends recovered by label and id. A condition may read an end of several labels. Fixed on the way: OPTIONAL with a condition (a union path's identity now has `start_id` first).
  - Sweeps (452 shapes × 3 typings): 426 lowered, every one equal to Neo4j (2 modulo a Neo4j 5.26 OPTIONAL fallback bug); legacy wrong on 306, errors on 98. Not lowered: a condition reading a property several of an end's labels declare (raw guard). Mutation check: 10 of 10 (after adding 14 shapes for the two that first survived). Oracle and live suite unchanged. Review: one silent wrong answer fixed (a condition's end joined without its `filter:` / FINAL).
  - Cost (scale 100, pinned pair): 0.5 s directed to 3.1 s undirected `allShortestPaths` values (legacy 16–170 ms, wrong on 3 of 6). Known: a condition with values over an unbounded undirected walk enumerates millions of trails (S6b design; out of memory with `RETURN p`, or over every type of the graph).
- 2026-10-09: **P-4c S7b3a: variable-length relationships of several types, definitions or labels** (#1340, `src/bound_plan/lower/mod.rs` `build_union_path` / `walk_arms` / `walk_nodes` / `key_differs`, `path.rs` `union_path_ctes`, behind `CLICKGRAPH_BOUND_PLAN=on`). S7b3 split: S7b3a walks, S7b3b shortest paths.
  - Any variable-length relationship but one type of one definition between nodes of its label is a recursive walk of the union of its definitions (pruned to those a path between its ends can use), nodes keyed by label and id, each step joining the node it enters; one spelling of a relationship's identity for every scan (fixes an S7b2 `DISTINCT p` overcount, 19 vs 16); a walk over a polymorphic edge is refused (it pruned to nothing: live-suite finding).
  - Neo4j oracle: 0 correct → wrong, MATCH 404 → 408. Sweeps (73 shapes × 3 typings, 17 × 2): every lowered shape equals Neo4j or errors by design; legacy errors on 51, wrong on 19. Prior sweeps unchanged. Mutation check: 14 of 14; two cross-checks keep every answer. Review: one regression fixed (an unknown type at `*0..` matched nothing; Neo4j: the path of none).
  - Cost (scale 100, loaded machine): pinned walks 300–820 ms (legacy 80–330 ms; one legacy shape 17.7 s), `RETURN p` 1.5 s: each step hashes the CTE unions. Follow-ups: values after the join, arms joined to their end's table.

- 2026-10-08: **P-4c S7b2: a relationship of several possible types or label pairs** (#1339, `src/bound_plan/lower/mod.rs` `rel_arms` / `rel_union` / `tie_end` / `turned_ends`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - `[:A|B]`, untyped relationships, a type of several tables, an undirected type both ways as two tables, a node of several labels joined several ways: one CTE of an arm per definition and orientation (its `filter:`, view parameters, FINAL), identity (type, stored end labels, id; NULL-padded), each end tied to the row's label and id. A relationship carried from an earlier clause matched undirected joins a two-row orientation relation (a self-loop once). `type(r)`, `r:T`, written types read the type column; `RETURN r` is a relationship value; uniqueness and equality compare definition and identity. Also: a carried relationship re-matched at a bound node of another label now matches nothing (it tied ids alone).
  - Neo4j oracle: 0 correct → wrong, MATCH 404 → 405; the corpus lowers 759 queries (was 754). Scratch-graph sweeps (103 shapes, three property typings): every lowered shape equals Neo4j or errors by design (a string-and-number property; an undeclared property); legacy errors on 51 and is wrong on 42–43. Mutation check: 17 of 17 change answers. Timing (scale 100): pinned shapes 8–20 ms (legacy 9–13 ms); the whole-graph untyped count 698 ms (legacy 143 ms).
  - Review (~300 shapes, five graphs): two findings, fixed. A bound relationship matched undirected beside a variable-length one was Code 47 (`table_aliases` did not read inside `CASE`). A property whose labels' / types' columns have a common type was converted (`Bool` as `UInt8`, `Float32` as `Float64`, `Date` as `DateTime`), also for S7b1 nodes: now one CTE column per definition, read through `one_type_guard` as one value only when the types agree up to integer width, string representation and nullability (an integer beside a float is now an error). Known gaps (loud): string vs number ids across definitions (Code 44 / 386); element ids without end labels.

- 2026-10-08: **P-4c S7b1: a node of several possible labels** (#1338, `src/bound_plan/lower/mod.rs` `label_union` / `end_labels` / `holds_label`, behind `CLICKGRAPH_BOUND_PLAN=on`). S7b split: S7b1 labels, S7b2 several types / label pairs (with S7a's refusals), S7b3 variable-length over them.
  - `MATCH (n)`, `(n:A|B)`, a carried node: one CTE of an arm per label (its `filter:`, view parameters, FINAL), identity (label, id); a relationship of one type at it reads the one label pair it joins and filters the node's label; `n:L`, `labels(n)`, written labels read the label column; `RETURN n` is a node value. A property another label declares is NULL in an arm without it (as Neo4j; user decision); one several arms have is cast to one type or fails (`FunctionMapper::one_type_guard`: ClickHouse's `Variant` answered differently, review finding).
  - Neo4j oracle: 0 correct → wrong (one match → error: an undeclared property, the rule); the corpus lowers 754 queries (was 744). Scratch-graph sweeps (83 shapes): every lowered shape equals Neo4j or, reading a differently typed property, errors; legacy wrong on 35–38. Mutation check: 10 of 11 change answers (the other is a pinned refusal). Timing (scale 100): 2–169 ms, at most legacy's except `RETURN n LIMIT 25` 68 ms (legacy 11 ms, without labels).

- 2026-10-08: **P-4c S7a: undirected relationships** (#1337, `src/bound_plan/lower/mod.rs` `decide_rel` / `both_directions`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - `(a)-[r:T]-(b)`: read in the directions the schema defines (an exact lookup); both, when they are one table, from a CTE of the table's rows as stored and reversed (a self-loop once, as Neo4j), with the stored columns under their own names, so identity, uniqueness, values and exports need no case of their own. Variable-length and shortest paths walk the same relation (`CteGenerationContext::walk_relation`).
  - Refused (S7b): a bound relationship matched undirected, two directions as two schemas, a variable-length relationship whose type has several schemas (it matched nothing for a pair of labels the type does not join, also directed: review finding).
  - Neo4j oracle: 0 correct → wrong, MATCH 402 → 405; the corpus lowers 744 queries (was 701). Generated shapes on four graphs (self-loops, parallel and mutual edges, no `edge_id`, composite `edge_id`): every lowered shape equals Neo4j (115/114/108/107); legacy is wrong on 40–77. Mutation check: 8 of 9 change answers (the other is equivalent).
  - Timing (scale 100, join statistics on): every pair 58 ms (directed 47 ms; 400 ms on a first run without statistics), `*1..3` from one user 215 ms, a pinned `shortestPath` 512 ms (directed 111 ms; legacy returns 2 rows). Details: EXPLICIT_SCOPE §4.6.

- 2026-10-08: **P-4c S6d: a shortestPath's path as a value** (#1336, `src/bound_plan/lower/path.rs` `walk_ctes`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - A shortest path's paths are recovered when read (values, or DISTINCT / grouping by it): one recursive CTE walks back over the search's levels, reading the search once, following the parents the search keeps per node: one for `shortestPath` (one path per pair; values built only for it), all for `allShortestPaths` (a row per path, no counting). With conditions, the passing pairs are walked and the others' trails carry their values.
  - Fixed: `WITH p` over a shortest path (and `WITH DISTINCT p`, grouping by `p`) failed with Code 47.
  - 218 Neo4j-answered shapes on each of four graphs equal Neo4j (`shortestPath`: every path one of Neo4j's `allShortestPaths`); Bolt 9/9; corpus oracle unchanged (MATCH 402). Review: no wrong answer; `allShortestPaths` with 940K paths ran out of memory, fixed by walking the kept parents. Mutation check: 16 of 18 change answers.
  - Timing (scale 100): pinned pairs 359–466 ms with values; one start to every end 0.96 s for `RETURN p` (100K paths), 0.73 s for `WITH DISTINCT p`; 940K `allShortestPaths` 0.57–0.74 s (legacy: out of memory). Details: EXPLICIT_SCOPE §4.11.

- 2026-10-08: **P-4c S6c: paths and lists as values** (#1333, `src/bound_plan/lower/value.rs`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - `p`, `nodes(p)`, `relationships(p)` and a `-[r*]->` list as RETURN / WITH items, in Neo4j's own JSON form (Query API: `elementId`, `labels`, `properties`, …; a path is its nodes and relationships in turn), with ClickGraph's element ids. Bolt decodes them into Node / Relationship / Path structures; the graph output and embedded `query_graph` take their elements.
  - A variable-length part carries its nodes / relationships through its search, only when read (`PathValues` in the generator). `size()` of the lists is counted from the path. DISTINCT and grouping go by the elements' identities (two empty lists are equal).
  - The legacy path returns ids for `nodes(p)`, type names for `relationships(p)`, and a variable-length path's two ends without properties.
  - Neo4j oracle, switch on, vs S6b (new comparator on both): 0 correct → wrong; 4 → correct; MATCH 398 → 402. The corpus lowers 701 queries (was 688). 184–192 generated shapes on each of four graphs equal Neo4j (legacy: 104–117 wrong, 64–69 errors). Bolt through the Neo4j driver equals Neo4j on 19 queries.
  - Oracle comparator: values compare in Neo4j's Query API form; an empty list keeps its column (the S4c comparator artifact).
  - Review: five defects fixed (DISTINCT by a path split across two variable-length parts, one NULL for an unmatched OPTIONAL path, types without properties, values built for a passed-through path, Bolt merging parallel relationships); #1334 (relationship element ids ignore `edge_id`) and #1335 (DISTINCT over millions of large values) filed. Mutation check: 35 of 36 caught (the other is unobservable).
  - Timing (scale 100): 10K paths with values 91–106 ms (50 ms for ids only on legacy); 1M paths 1.07 s for `p`; DISTINCT over 2.9M paths 22 s / 39 GiB (#1335). Details: EXPLICIT_SCOPE §4.11.

- 2026-10-07: **P-4c S6b: shortestPath / allShortestPaths** (#1332, `src/bound_plan/lower/path.rs`, behind `CLICKGRAPH_BOUND_PLAN=on`; #1312 on the new path).
  - A breadth-first search per first node (a recursive CTE carrying the visited nodes, stopping once the last node's values are reached); `allShortestPaths` counts the shortest paths per node and repeats each pair's row (UInt256, loud on overflow).
  - WHERE conditions on the path hold before the pick (#1312): bounds from above bound the search; a pair whose distance satisfies the rest has its shortest paths; the others pick among the trails that satisfy them (Neo4j's exhaustive semantics, verified). No relationship uniqueness against the rest of the MATCH (as Neo4j).
  - Rows with one node at both ends and a range from 1 have no path (Neo4j fails them at run time).
  - Neo4j oracle, switch on, vs S6a: 0 correct → wrong; 2 errors → correct; MATCH 396 → 398. The corpus lowers 688 queries (was 656). 216 generated shapes on each of four graphs equal Neo4j (legacy: 76/84/1/87 wrong, 20 errors).
  - Review: five defects fixed (deep graph recursion limit, trail search on any length condition, carried value, `*0..0` types, start choice); #1331 filed (parallel rows without `edge_id`, shared with legacy).
  - Timing (scale 100): pinned pairs 116–205 ms (legacy 165–348 ms, or an error); one or a few starts to every end 195–340 ms (legacy out of memory or error); `allShortestPaths` 178–274 ms. Details: EXPLICIT_SCOPE §4.11.

- 2026-10-07: **P-4c S6a: variable-length relationships** (#1330, `src/bound_plan/lower/path.rs`, behind `CLICKGRAPH_BOUND_PLAN=on`; `OPTIONAL MATCH p = …` parses on both paths).
  - A `-[:T*a..b]->` is a relation of paths from the recursive-CTE generator, called once with every input explicit, and tied to its endpoints like any element: closed paths, hops before/after, WITH-carried ends and chained paths need no special case (#1310, #1210, #1177 shapes on the new path).
    - The walk starts at the most restricted end (CTE-carried, own conjuncts, tied rows), forward or backward, with those conjuncts and a semi-join on the rows tied to it inside the first step. A path relation is joined first (ClickHouse probe side).
    - An unbounded range is unbounded (trail semantics; loud at ClickHouse's recursion limit). The legacy path silently cuts at 5 hops (#1329).
    - Relationship uniqueness between hops and paths of one MATCH (#1203 shapes), with one identity spelling (stored pair) for every walk.
    - `length(p)`, NULL for an unmatched OPTIONAL `p`.
  - Neo4j oracle, switch on, vs S5: 0 correct → wrong, MATCH 369 → 396. The corpus lowers 656 queries (was 460). About 400 generated path shapes per graph on three graphs equal Neo4j; legacy gets 16–58 wrong and errors on 80.
  - Review: five defects fixed (zero-hop from another label, DISTINCT by a path list, an anchored OPTIONAL path, a cross-joined start, forced-forward paths). Mutation check: 28 of 29 caught (the other is unreachable).
  - Timing (scale 100): restricted shapes 65–131 ms vs 50–122 ms legacy; shapes where legacy walks from every node 7–8 s or out of memory → 72–282 ms; exact `*2` 9 → 67 ms (legacy expands exact ranges into hops). Details: EXPLICIT_SCOPE §4.11.

- 2026-10-07: **P-4c S5: OPTIONAL MATCH as one unit** (#1328, `src/bound_plan/lower/`, behind `CLICKGRAPH_BOUND_PLAN=on`; Bolt NULL fix on both paths).
  - An OPTIONAL MATCH lowers to the rows so far LEFT JOIN its matches, a CTE holding the pattern with its WHERE inside, joined on the variables it shares. Its WHERE decides which matches there are and never drops an input row. Multi-hop patterns are all-or-nothing (#1235 on the new path).
    - Shared nodes need no restriction to the input (they exist). A node `Q` reads only by identity comes from the relationship's endpoint column, and the input's conjuncts over the shared nodes' own columns are copied into `Q`.
    - A shared relationship, a variable only the WHERE reads, or a multi-hop pattern whose anchor nothing restricts uses a distinct drive of the input. A value joins NULL-safely, and a relationship without `edge_id` also joins on its properties (parallel edges).
    - Unmatched elements are NULL in label tests, `type()` and cross-label comparisons. A later `MATCH (b)` of a NULL node drops the row.
  - Neo4j oracle, switch on, vs S4c: 0 correct → wrong, MATCH 365 → 369. The corpus lowers 460 queries (was 405).
  - 48 further OPTIONAL shapes: 47 equal Neo4j on the new path (one is a LIMIT tie); the legacy path gets 21 wrong and errors on 6.
  - Bolt: unmatched elements and their `id()` are NULL. The vendored PackStream serializer wrote nothing for a JSON null, so every Bolt record holding a NULL failed in the client, on both paths; it now writes `0xC0`.
  - Review: about 220 generated shapes against Neo4j. Three defects were fixed: a NULL variable only the WHERE reads emptied the clause; parallel edges shared their matches in the drive; an unrestricted multi-hop `Q` ran out of memory.
  - Timing (social benchmark, scale 100): an anchor restricted by its own WHERE is 1.5–3× faster than legacy; unselective anchors are about 1.5× slower; a WHERE on another variable than the anchor is about 4× slower (8 → 33 ms). Choosing the form from table statistics belongs to P-5. Details: EXPLICIT_SCOPE §4.9.

- 2026-10-07: **P-4c S4c: the result shape** (`src/bound_plan/lower/`, `src/translate.rs`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - Whole nodes and relationships (`n`, `n AS x`, `n.*`) and `id(n)` lower in the final RETURN, under the legacy column names. The lowering also returns what each item is. `ReadTranslation::return_metadata()` is the one seam Bolt, the HTTP graph output and embedded `query_graph` read, on either path.
  - Bolt and graph output now use the new path for the queries it lowers.
  - Neo4j oracle switch off vs on: 0 correct → wrong, 22 wrong → correct (12 new here). Corpus lowering 371 → 405. Over 25 whole-entity shapes, Bolt equals Neo4j. Every on/off difference is a legacy defect: reversed `(a)<-[r]-(b)` relationships, aliased whole nodes, bogus properties after WITH, flat columns for grouped nodes, empty graph output.
  - Live suite on vs off: 41 differences (28 after S4b). The 13 new ones are 12 known-wrong Neo4j goldens that are now correct, and one timing test.
  - Each result item lists its own columns, and the transformers read only those. This fixes a defect present on both paths: `RETURN n, n.name` gave the node a `name_2` property, because columns were collected by prefix.
  - Review: no wrong rows; HTTP Graph + `sql_only` failing with the switch off was fixed.

- 2026-10-07: **P-4c S4b: lowering WITH, free-standing ORDER BY / SKIP / LIMIT** (`src/bound_plan/lower/`, behind `CLICKGRAPH_BOUND_PLAN=on`).
  - A WITH ends a segment: the rows so far become a CTE whose columns are the WITH's output scope (carried elements export identity/endpoint columns plus the properties later clauses read; values export their value). Later patterns tie to the exported identity; a carried relationship can be matched again and takes part in uniqueness.
  - The WITH modifiers run in the fixed order ORDER BY, SKIP, LIMIT, WHERE (#1311 on the new path). Rows keep their order through exported key columns until a MATCH; after DISTINCT / aggregation the order is marked lost and a SKIP / LIMIT or `collect()` relying on it is refused.
  - Neo4j oracle switch off vs on: 0 correct → wrong, 10 wrong → correct; the 47 newly lowered corpus queries with a WITH all equal Neo4j (2 are rejected by Neo4j). Corpus lowering 314 → 371. About 400 ad-hoc WITH shapes compared with Neo4j: no unexplained difference.
  - Review found three defects and a Databricks `size()` regression; all fixed with tests.
  - Not reached yet: entry points parse with the legacy parser first, so syntax only the clause-list parser accepts gets the legacy parse error; routing it belongs to S10. The result shape (whole-entity returns, `id()`, Bolt, graph output) is S4c.

- 2026-10-06: **P-4c: undeclared properties on the bound-plan path follow the legacy rule** (user decision).
  - An undeclared property reads the same-named column (a missing one is a ClickHouse error); NULL only for discovered elements (`closed_properties`) and in Neo4j-compat mode. Before, the lowering gave NULL always.
  - Live suite on vs off: 27 differences (was 30); the unknown-property error test and the two `u.score` tier tests now agree. Oracle verdicts unchanged.

- 2026-10-06: **Excluded columns are unknown properties (NULL)** (follow-up to #1322, user decision).
  - For an element with `auto_discover_columns`, the discovered and declared properties are complete: an excluded column or any other undeclared name reads as NULL in the legacy planner too (`closed_properties` on the node/relationship schema, checked in `ViewResolver`). The bound-plan path already did this.
  - Elements without discovery keep the legacy identity fallback; whether it goes is still the S10 decision.

- 2026-10-06: **#1322: `auto_discover_columns` in every loading mode** (P-1 fix, ahead of P-4c S4b).
  - Only the server's startup loader read the columns; `POST /schemas/load`, embedded chdb, remote, SQL-only, Databricks, `cg` and the bindings ignored the flag without a word. The legacy planner's raw-column fallback for unmapped properties hid it, and the bound-plan path (unmapped → NULL) would have exposed it.
  - One schema builder (`to_graph_schema_with_columns`); each mode reads the columns its own way (server client, chdb `DESCRIBE` of the `source:`, remote `system.columns`). Without a database the schema is refused, as is a discovering table with no columns. Polymorphic edges gain the option (documented, previously ignored).
  - Live suite unchanged apart from `test_auto_discovery.py`, whose aspirational xfails are now real tests; the excluded-column case stays xfail on the legacy path (raw-column fallback) and passes with the bound plan on.

- 2026-10-06: **P-4c S4a: lowering MATCH / WHERE / RETURN (standard layout)** (#1321, `src/bound_plan/lower/`).
  - `CLICKGRAPH_BOUND_PLAN=on` routes a query to the bound-plan path when it binds and lowers (HTTP `/query` and `cypher_to_sql`); everything else, and the default `off`, is the legacy pipeline. Legacy SQL is unchanged.
  - Lowering: each element is its own `v{N}` scan, joined in path order with ties in the later scan's ON; relationship uniqueness per MATCH; impossible patterns and unknown labels return no rows; unmapped properties are NULL. Printed by `render_plan_to_sql_plain`, which runs none of the legacy repair passes and none of the name-keyed column resolution.
  - Neo4j oracle with the switch on: 82 queries take the new path, 79 equal Neo4j (the other 3: 2 rejected by Neo4j, 1 known UInt8/`true` data issue). 0 correct → wrong, 8 wrong → correct.
  - Review found six defects (tenant isolation, impossible elements next to real scans, `collect`/`sum` of no values, constant ORDER BY/GROUP BY keys, identity across labels, nodes nested in expressions), a second review three more (relationship identity across edge definitions, `count` of an impossible element, `sum`/`collect` of always-NULL expressions); all fixed and re-checked on Neo4j.
  - Live suite on vs off: 17 differences, none a new-path defect; six encode legacy behaviour that differs from Cypher (errors for unknown labels/types/properties, reading unmapped columns), decided at S10. Filed #1320 (legacy EXISTS over an impossible pattern is true for every row).
  - Binder fix: a relationship reused from an earlier MATCH now brings its bound type to label inference.

- 2026-10-06: **P-4c S3: binder, explicit scope and label inference** (#1319, `src/bound_plan/`).
  - `bind_statement` turns a clause-list statement into a bound plan: every variable is resolved once against the current scope and gets a `VarId`; WITH/RETURN outputs are new bindings; OPTIONAL MATCH bindings are nullable.
  - Scope rules follow Neo4j 5.26 and are unit-tested (31 tests): ORDER BY/WHERE visibility after WITH, implicit grouping, UNION columns matched by name, comprehension locals, re-binding after WITH (#1304), a WITH scalar reusing a node name (#1263).
  - Labels are inferred from the schema to a fixed point. An unknown label or impossible pattern is an empty set (no rows, as in Cypher), not an error.
  - Whole corpus: 1443 bound, 35 fall back (graph patterns inside expressions), and the 4 bind errors are all queries Neo4j also rejects. A hang on closed patterns `(a)-[r]->(a)` was found and fixed before merge.
  - Review against Neo4j found nine defects (list vs relationship reuse, ORDER BY alias vs projected expression, `RETURN *` order, misplaced aggregates, comprehension locals in grouping, grouping-key properties, value variables as nodes, and three minor ones); all fixed, each test mutation-checked.
  - Not wired into translation yet; S4 lowers the bound plan.

- 2026-10-06: **P-4c S2: clause-list parser** (`src/open_cypher_parser/clause_list.rs`).
  - `parse_clause_statement` gives each query, and each UNION arm, as clauses in source order. The legacy parser and pipeline are unchanged; the two share the clause and expression parsers, and the WITH head is factored out as `parse_with_head`.
  - The grammar follows Neo4j 5.26, with each rule tested both ways:
    - a WITH owns ORDER BY, SKIP/OFFSET, LIMIT, WHERE in that fixed order, and its WHERE filters after the LIMIT (#1311);
    - an out-of-order or post-clause ORDER BY / SKIP / LIMIT is a free-standing clause that sees only the previous clause's output;
    - there is no free-standing WHERE;
    - RETURN ends the query.
  - `clause_list_parity.rs`: both parsers agree on all 1482 corpus queries the legacy parser accepts that end with RETURN. The new parser rejects every corpus query the legacy one rejects, plus the 2 with no RETURN. The tests are mutation-checked.
  - Newly parsed: `WITH a MATCH .. MATCH ..` (Neo4j: 35), several UNWINDs after a WITH, MATCH after OPTIONAL MATCH after a WITH, and OFFSET.
  - The review caught three problems in the first cut: clauses accepted after RETURN, a free-standing WHERE, and WITH modifiers modelled as "written order" (wrong scope rules). All are fixed.

- 2026-10-06: **P-4c S1: Neo4j result oracle and result goldens (standard layout)** (#1316 tracks the findings).
  - `scripts/oracle/` loads a schema's logical graph from its YAML and ClickHouse tables into Neo4j 5.26, runs corpus queries on both, and compares rows exactly (`compare.py`):
    - ORDER BY key sequences are checked;
    - a LIMIT answer must be a valid subset of Neo4j's full answer;
    - relationship endpoints are compared;
    - integers compare exactly.
  - `tests/corpus/expected/` holds Neo4j's answers, `scorecard.json` (verdict plus a signature of each wrong outcome), `triage.json`, and a per-schema data fingerprint.
  - `tests/integration/test_neo4j_result_goldens.py` checks ClickGraph against them in the live suite. A known-wrong entry must keep its recorded wrong outcome: a fix, or a drift to another wrong answer, fails until the scorecard is regenerated.
  - Baseline (`social_integration` + `standard`): 343 correct and 101 known-wrong. Of those, 51 are BUG (11 of them in existing issues: #1210, #1190, #1235, #933) and 11 are KNOWN_LOUD. The other 50 are semantic decisions:
    - 16 refusals where Cypher answers;
    - 15 mis-tagged corpus entries;
    - 14 untyped booleans;
    - 5 ClickGraph extensions.
    - Each non-bug category was confirmed by re-running a rewritten query on Neo4j.
  - New wrong rows include:
    - `WITH a ... RETURN a` (7 shapes) leaks database and CTE columns;
    - `type(r) IN [...]` is ignored (60 vs 40);
    - an undirected anonymous relationship is matched in one orientation;
    - `labels(x)[1]` is treated as 1-based;
    - an unlabeled shortestPath returns 120 rows instead of 1;
    - an aggregate over an empty match returns no row, or `count(*) = 1`;
    - a missing property in a multi-type path is returned as `""`, not NULL;
    - an undirected OPTIONAL MATCH with an anchor WHERE drops anchors and invents rows.
  - The `#1181` chained-path shapes over-count against Neo4j (509 vs 415): their hand-written oracle was weaker than Cypher's relationship uniqueness.
  - An adversarial review found the first cut passing 7 wrong answers (a count-only LIMIT rule) and a triage rule hiding a real bug. Both are fixed, and the fixes are covered by `scripts/oracle/test_compare.py`.

- 2026-10-06: **P-4c S0.5: one read translation seam** (`src/translate.rs`, #1314).
  - Every read entry point now goes through `translate_read`: HTTP `/query` and `/query/sql`, Bolt, both `apoc.export`/`COPY TO` inner queries, the server export helper, embedded `cypher_to_sql*` (and through it FFI, Go, Python and `cg`), and the corpus and golden harnesses. Executed SQL is byte-identical; corpus and goldens are unchanged.
  - `SEMANTIC_SESSION_SETTINGS` (`join_use_nulls = 1`) is now one list used by the connection pool, the `clickhouse` client and chdb. SQL handed to users (`sql_only`, `/query/sql`, `query_to_sql`) carries it as a trailing `SETTINGS` clause. Before, that SQL run elsewhere returned `''`/`0` and a false `IS NULL` for unmatched OPTIONAL rows (#1314).
  - The generated-alias and CTE counters are per query. They were process-global and every HTTP/Bolt request reset them, so a concurrent request could rewind another query's counter mid-translation and re-issue `t{N}`. A golden test caught this only when the harness started resetting through the seam.
  - `translate_read` always runs in a per-query context; it opens one for library callers without one. The adversarial review found that `/query/sql` and the HTTP `apoc.export` path translated with no context. There, 96 concurrent `/query/sql` requests produced different SQL and some failed planning. Both now set up their context like `/query` does (schema, schema name, table stats, dialect). A router test fires concurrent requests and fails without the fix.
  - `/query/sql` now runs the same `id()` rewrite and analyzer passes as `/query`, and it has its own cache route. It used to share `/query`'s key and could have put its analyzer-less SQL into the cache that `/query` executes from.

- 2026-10-06: **#1308: a WHERE comparing a path endpoint with a node outside the path** (P-4b root B).
  - `MATCH (z)-[:R]->(c)-[:R*1..2]->(b) WHERE b = z` / `b.x = z.x`: the conjunct was categorized as a filter of the path's recursive CTE, which cannot see `z`. Most layouts got Code 47; on the denormalized `*0..N` arms it was silently dropped (24 vs 6).
  - The categorizer now leaves a conjunct naming any alias outside the path out of the CTE. The outer WHERE carries it (`outside_path_outer_predicate`): a bare outside node is lowered to its single id column, and it is mapped against the hop that owns it. OPTIONAL paths refuse it (it belongs in the LEFT JOIN's ON).
  - The path tie of a carried endpoint is completed when another condition already ties the WITH CTE: `WITH c, z MATCH (c)-[*]->(b) WHERE z.x = b.x` had its WHERE equality taken as the CTE join key in place of the tie (111 vs 12). This part came over from the #1297 repair branch.
  - Outside-node sweep (3 layouts, 4 predicate forms, chains/trailing hop/comma/post-WITH/OPTIONAL): ~120 ERR→OK, 4 WRONG→OK, 2 WRONG→ERR, 0 regressions; every other sweep unchanged.
  - Review (3 ERR→WRONG fixed before merge):
    - A carried path endpoint left untied by a WHERE column equality taken as the WITH CTE's join key, in a chain #1182 did not verify, is now refused (160 vs 20).
    - A conjunct comparing the other path's endpoint in a two-path pattern is refused (73 vs 159).
    - A closed path keeps the old in-CTE placement, so Code 47 is unchanged. Filed #1310: with a fixed hop at its node a closed path loses its closure (77 vs 14, silent on main).

- 2026-10-06: **#1177 (part): a WHERE on a chained hop's node after a WITH is applied** (P-4b root B).
  - The #1170 chained-hop predicates were gated off in any query with a WITH, and nothing else emitted them: `WITH c MATCH (c)-[:R]->(a)-[:R*1..2]->(b) WHERE a.id = 1` returned every row (202 vs 66 standard; also denormalized and polymorphic), silently. That includes #1182's verified chains.
  - The gate is gone (only a WITH nested in the pattern's own subtree still gates). A conjunct on CARRIED nodes only is left out: it is already applied where the node is (path CTE or WITH CTE), and emitted again it was spelled through both namings (`t.start_p1_c_user_id`). A conjunct mixing a scope node with a WITH value (`a.age > lim`) is emitted (review: 202 vs 85 on main too).
  - Filter sweep (WHERE `=`/`<>` on every node of 9 post-WITH shapes + WITH bodies, 3 layouts): 19 WRONG→OK, 0 regressions. Unfiltered sweeps unchanged.
  - Still open on #1177: `MATCH (c) WITH c MATCH (c)-[:R]->(a)-[:R*1..2]->(b)` (a WITH over a bare node scan) is refused even without a filter. Filed #1302 (denormalized hop-path-hop filter on the middle node maps to the wrong column, no WITH needed).
- 2026-10-05: **#1297 repaired: two WITH-carried nodes in the middle of a path chain** (P-4b root A/B; follows the #1299 refusal).
  - `WITH c, z MATCH (a)-[:R]->(z)-[:R]->(c)-[:R*1..2]->(b)` and `(a)-[:R]->(c)<-[:R]-(z)-[:R*1..2]->(b)` now translate (denormalized 16, was 96 then refused; standard/polymorphic refused before).
  - #1182's verified-chain allowlist admits the two carried ends of ONE fixed hop anywhere in a path chain (each end in at most two slots; a closed chain stays out).
  - The WITH CTE join's completion tie for a carried path endpoint (#1308) covers these shapes (`c_z` for a path starting at `z`). An OPTIONAL hop at either carried node is refused (review: 0 vs 4 polymorphic, 30 vs 22 denormalized).
  - Carried node labels are published from the export contract (`with_cte_labels`, generation-scoped like `with_cte_identity`); the #1175 hop-vs-path guard uses them to rebuild a carried pattern part's context (polymorphic), and takes the layout verdict from any part that rebuilds.
  - New direction-aware mid-chain sweep: 34 ERR→OK (standard 12, denormalized 10, polymorphic 12), plus 6 ERR→OK in the two-carried sweep; with WHERE filters on every node, 228 ERR→OK; polymorphic filtered incoming-hop shapes 6 WRONG→OK; 0 regressions. One polymorphic WRONG→ERR (#1300, loud only by accident).

- 2026-10-05: **#1297: a carried node the WITH CTE join cannot be tied to is refused** (P-4b root B).
  - Next to a path in a chain outside #1182's verified allowlist, the relationship-uniqueness predicate between two fixed hops (it does not mention the CTE) became the WITH CTE's `ON`: a join tied to nothing. Denormalized `WITH c, z MATCH (a)-[:R]->(z)-[:R]->(c)-[:R*1..2]->(b)` returned 96 vs 16; the backwards-path pin `test_1182__outside_reversed_vlp_hop_after_not_repaired_den` returned 24 vs 4 (silent).
  - Both now fail with a clean render error. Not a repair: the real fix is tying a mid-chain carried node (needs the export contract's id columns on the denormalized CTE, which is `SELECT *` here, #1189).
  - Sweeps: 2 WRONG→ERR, 0 other changes. Three corpus pins change (two to `.err`, one message).

- 2026-10-05: **#1291: a path out of the end of an earlier path, across a WITH** (P-4b root A/B).
  - `MATCH (c)-[*1..2]->(a) WITH a MATCH (a)-[*1..2]->(b)` exported the first path's `start_id` for the carried `a` (485 vs 339 standard, 21 vs 5 polymorphic, 42 vs 40 denormalized, 54 vs 32 composite; silent).
  - Cause: `expand_table_alias_to_select_items` preferred `PlanCtx::get_vlp_endpoint(alias)`, which keeps ONE entry per alias for the whole query. The later path (`a` is its START) overwrote the earlier one (`a` is its END). It now uses the context entry only when it describes the same path (`rel_alias`) as the plan being rendered.
  - Path-then-WITH sweep: 4 WRONG→OK (one per layout), 0 regressions. The denormalized exact-length first path (`*2..2`) still fails loudly on main and here (`a.Dest` unknown); not this bug.

- 2026-10-05: **#1294: a hop between two WITH-carried nodes is kept** (P-4b root B).
  - `WITH c, z MATCH (z)-[:R]->(c)-[:R*1..2]->(b)`: the hop's join referenced only CTE-backed aliases, so `clear_stale_joins_for_cte_aliases` dropped it (111 vs 99, silent).
  - #1182's verified-chain allowlist now admits the two carried ends of the chain's first fixed hop (path chains only).
  - The #1175 guard no longer bails when such a hop's context cannot be rebuilt (no endpoint labels after the barrier): it has the path's relationship type, so the path's layout verdict stands for it.
  - standard / denormalized / polymorphic: 10 shapes ERR→OK, 0 regressions.

- 2026-10-05: **#1287: a path ending at an earlier-bound node** (P-4b root B / #1203 partial).
  - A path whose endpoint side is a CartesianProduct (a comma-bound or WITH-carried endpoint) had no VLP context, so it was expanded as a hop: its own relationship was joined as an extra, untied edge table (427 vs 167).
  - The #1175 hop-vs-path uniqueness guard now also covers comma/cartesian scopes and post-WITH scopes. It binds only hops of the path's own MATCH clause; hops of other clauses are ignored instead of bailing.
  - Standard carried-node sweep: 12 WRONG→OK.
  - The #1182 tests' oracle had locked the missing hop-vs-path uniqueness; it now applies Cypher's full per-MATCH uniqueness.
  - Filed #1294: a hop between two carried nodes is pruned. It is loud only by accident now and pinned in the corpus.

- 2026-10-05: **#1283: WITH body ties a carried node** (P-4b root B; `WITH_EXPORT_CONTRACT.md` §3.2). Fixed:
  - denormalized 2-WITH hop (36 vs 8);
  - a path off a carried node in a WITH body (1100 vs 111);
  - LDBC IC1 `shortestPath` between carried nodes (distance to the nearest friend for all);
  - composite path endpoint exported through WITH (`bank_id` = `'BANK|ACCT'`).

  Any untied carried endpoint in a WITH body is now refused loudly instead of CROSS JOINed. Filed #1291 (chained paths across WITH) and #1292 (undirected path between comma-bound nodes).

- 2026-10-05: **P-4b S4: composite carried-node identity** (closes #1286).
  - `join_builder` takes a CTE-backed endpoint's identity from the WITH export contract instead of the label-derived `node_id`, which is lost after the barrier (a composite node fell back to `c.id`, Code 47).
  - The VLP↔CTE composite tie concatenates the contract's columns instead of `{alias}_{col}` names a WITH CTE never emits (0 rows vs 16, silent).
  - The 42 corpus goldens through the new read are byte-identical; 4 composite corpus entries were added.

- 2026-10-05: **P-4b S1 + S2** (#1285, #1288).
  - S1: a test-only ratchet over the ClickHouse goldens. Each `with_* AS a` → `a.col` reference must name an exported column; the known violations are allowlisted with their issue.
  - S2: `render_plan/cte_export.rs` WITH export contract, stored in `CteSchemaMetadata.exports`. A path between two WITH-carried nodes is now tied at both ends. It was silently wrong: 95 vs 20 standard, 10 vs 5 polymorphic.
  - `denorm_id_column_in_cte` was replaced by the contract, byte-identical.
  - The #1189 producer fix is deliberately deferred (loud→silent on 4 denormalized shapes, `WITH_EXPORT_CONTRACT.md` §3.1).
  - Filed #1286 (composite carried path, 0 rows) and #1287 (extra untied edge join, 427 vs 167).

- 2026-10-05: **P-4b S0: WITH export contract plan** (branch
  `docs/with-export-contract`). Root-cause audit of the WITH bug family →
  `docs/design/WITH_EXPORT_CONTRACT.md`. Evidence: 5 corpus goldens freeze
  references to CTE columns the CTE does not export; live probes show composite
  `c.id` (Code 47), FK-edge post-WITH hop refused, and denorm silent 36 vs 8 (filed
  #1283). Docs only.

- 2026-09-06: **Correctness — mixed-access whole-node RETURN silently dropped
  an endpoint** (branch `fix/1154-mixed-access-whole-node-endpoint`, PR #1159,
  closes #1154 fixed-hop half). On a MIXED-access edge
  (`classify_edge_table_pattern` -> `Mixed`) whole-node expansion sourced its
  property set from the structural plan-walk, which returns the EDGE's embedded
  map — incomplete for BOTH roles at once: the embedded role loses its
  non-embedded properties (`a.name`), the own-table role has no entry at all
  and the endpoint VANISHES from the projection. Directed, `RETURN a, b`
  returned ONE column for two nodes; undirected, `normalize_branch` NULL-padded
  the missing side into right-count/wrong-value rows. Two corrections to the
  issue as filed, both verified: NOT VLP-specific (a plain single hop fails
  identically) and the undirected half is NOT latent (silently wrong on main
  today). AUTHORITY is the node's `property_mappings`, NOT the edge access
  strategy — on a mixed edge both roles' strategies are partial, which IS the
  defect; a first cut keyed on the strategy fixed only the own-table role
  (measured). Wired at BOTH whole-node sites (`TableAlias` branch and the `n.*`
  wildcard branch, where undirected UNION arms land). Load-bearing gate,
  established by MUTATION on the corpus: the pattern must have bound SOME
  endpoint node table. Of four guards, one was DEAD across all 2400 shapes and
  was REMOVED rather than shipped unexercised; another is kept with an explicit
  comment that it is intent, not a filter. Review round 1 found a **CRITICAL**:
  the gate reads the outermost plan (`GraphJoins` is the root, above the
  Projection the builder sees) and disjoined across UNION branches, so a
  COLLAPSED arm passed on its SIBLING's evidence and emitted the dangling
  columns the gate exists to prevent. Fixed by consulting only branches owning
  the alias's relationship and requiring EVERY one to bind — "every", not
  "exactly one": the undirected split reuses the SAME rel alias in both arms,
  and an "exactly one owner" rule silently restored the NULL padding while all
  single-clause tests passed. Round 2 found two more, both mine: a **HIGH**
  regression (across a WITH barrier the second pattern's endpoint join is
  spelled with the EDGE-side id column -> Code 47 where main returned rows;
  the corruption happens in a render-stage rewrite AFTER the gate, so it cannot
  be detected there — abstain across a barrier, filed **#1160**) and a
  **MEDIUM** over-abstain (any `ORDER BY`/`LIMIT`/`SKIP` above a Union root hid
  it from the branch lookup, silently switching the fix OFF for the very
  undirected shape at issue). Final verification, two corpora vs clean main in
  isolated target dirs: 2400 two-node shapes (109 changed) + 2940 multi-clause
  shapes (68 changed), all confined to the three mixed-access schemas; live
  **22 ERROR->OK, 95 OK->OK, 0 OK->ERROR**. Every fixed-hop shape matches an
  independent per-property oracle row-for-row, undirected per-arm roles
  included (#908 class). 11 regression tests, each verified to FAIL when the
  gate it pins is removed; one is labelled in-code as a BEHAVIOR pin only,
  because no fixture produces a mixed-verdict cartesian. Filed alongside:
  **#1157** (VLP whole-node still truncates — CTE-column path, different
  mechanism), **#1158** (chained mixed-access renders `JOIN ON 1 = 1`, rows
  where the shared middle variable holds TWO values; comma form has the mirror
  defect), **#1160**. Process lesson reinforced twice more: my sweep generators
  emit ONE query clause and no clause modifiers, and all three review findings
  lived in exactly that gap — a gate too LOOSE (CRITICAL) and a gate too TIGHT
  (MEDIUM) are indistinguishable from "tests pass" without mutation.

- 2026-09-05: **Correctness — whole-node `RETURN o` on a denormalized
  undirected VLP emitted the edge-table alias** (branch
  `fix/1152-whole-node-cte-metadata`, PR #1156, closes #1152). `RETURN o` and
  `RETURN o.city` reach DIFFERENT expansion sites: the per-property form is
  resolved upstream by `rewrite_expr_for_vlp`; the whole-node form is expanded
  by `SelectBuilder`'s `n.*` branch against the BASE TABLE through the denorm
  alias->edge-alias remap, so the outer scope got `t1.origin_city` — an alias
  bound only INSIDE the CTE body (Code 47, loud). **A first attempt (PR #1153)
  suppressed that remap upstream and was CLOSED UNMERGED**: the only available
  discriminator there is VLP-endpoint-ness, which also catches the flat chained
  render (remap load-bearing -> new loud regression) and the mixed-access arm
  (-> silently WRONG rows). Probing confirmed the target, the flat render and
  the mixed-access arm are INDISTINGUISHABLE at that layer. The fix therefore
  lives one layer down, in the emitter, where each arm's own
  `CteColumnMetadata` states which column carries which
  `(cypher_alias, cypher_property)` pair — the same query-bound truth
  #1140/#1143 already consume. No upstream gate, so the over-broad-gate class
  does not apply, and the flat render (which scans a BASE TABLE) is excluded
  structurally rather than by a blacklist. Everything unresolvable ABSTAINS
  byte-for-byte. Review found H1 (the abstain contract was FALSE on the
  composite-denorm path: metadata advertises `start_code` while the body emits
  `start_origin_code`, so the rebind named a column no arm defines — loud only
  by luck; where a physical column IS named `code` it would be silently wrong)
  and M1 (the `[]`-no-candidates abstain arm, on which the whole safety
  argument rests, passed all five tests under a mutation that replaced it with
  a guess). Both fixed in `87c7d643`: intersect the metadata against the names
  the CTE BODY actually exports, and pin the abstain arm with the
  duplicate-projection shape `RETURN o.city, o` (under the mutation `o.city_2`
  binds `t.end_id` — an airport CODE under a CITY alias). Verified: target 38
  rows PAIRWISE identical to an independent oracle; #1155 flat chained
  unchanged (22 rows); #1154 mixed-access still abstains and stays loud.
  Reviewer's 4,902-shape sweep: 344 changed, 0 worked->loud, 0 value changes,
  0 gaining an edge-alias reference. Exposed + filed **#1154** (mixed-access
  whole-node silently DROPS the other endpoint — directed `RETURN a, b`
  returns ONE column) and **#1155** (chained denorm VLP renders flat and
  IGNORES the hop range: `*1..2` and `*1..3` both 22 rows vs oracle 68), both
  pre-existing on main. Two process lessons banked: a corpus sweep is only as
  good as its GENERATOR (mine missed chained shapes, then multi-type /
  shortestPath / path-variable shapes — H1 lived in that gap), and a guard test
  must be verified by BREAKING its gate, not by running it on main.

- 2026-09-05: **Correctness — denormalized VLP projection was NOT
  role-symmetric, so each undirected arm pruned the column the OTHER arm's role
  needed** (branch `fix/1146-role-symmetric-vlp-projection`, PR #1151, closes
  #1146). UPSTREAM of #1140/#1141/#1143: those fixed WHICH column a reference
  resolves to; no rewrite can succeed when the column was never projected. Both
  sides now filter by the UNION of the two aliases' REQUIRED sets. The
  include-all flags deliberately stay PER ALIAS — my first cut ORed them too and
  widened a simple `RETURN o.city` from 2 projected columns to 6; separate, the
  cost is ZERO extra columns for a query that needs none. Review proved the
  "only ever adds columns" property STRUCTURALLY (`needs_all_for` and
  `required_for` are complementary, so the filter only runs where main's set was
  already `Some(X)` and HEAD's is `Some(X ∪ Y) ⊇ X`), swept 25 live shapes
  row-for-row with zero differences, and machine-verified across all 111 repo
  YAMLs that no SHIPPED schema has two logical properties sharing one physical
  column. I RETRACTED a claimed bonus fix mid-review (expression ORDER BY keys —
  the requirements analyzer records a wrapped property differently from a bare
  one, so it stays abstaining, byte-identical to main). EXPOSED **#1152 OPEN**
  (whole-node `RETURN o` on a denorm VLP emits the edge-table alias
  `t1.origin_city`; loud, byte-identical on main). **#1149 remains OPEN and
  blocked**: I built its fix, found it turned the loud Code 47 into SILENTLY
  WRONG rows (Phoenix vanished; every count off) because the reversed CTE lacks
  the column, and reverted — the WITH barrier never maps logical→physical, a
  defect role-symmetry does not reach.

- 2026-09-05: **Correctness — denormalized undirected-VLP AGGREGATE bound the
  reversed arm to the FROM-role column** (branch
  `fix/1143-denorm-aggregate-arm-select`, PR #1150, closes #1143). The
  aggregation-union path computes ONE shared inner SELECT from the outer plan
  and text-substitutes `t.start_` <-> `t.end_` (`swap_vlp_start_end`) for a
  role-swapped branch — keeping the first arm's PHYSICAL column under the
  flipped prefix (`t.end_origin_city`, projected by no arm, Code 47). It
  survived because on every OTHER schema pattern both roles map to the same
  physical column, so the bare prefix flip is accidentally correct. The
  reversed branch already carried the right answer in its own `select`
  (resolved per-arm upstream); the emitter now uses it — the same
  `build_branch_inner_select_with_own_items` path the non-VLP branches already
  take. Gated on the branch carrying a NON-AGGREGATE item: an
  aggregate-args-only shape contributes a different helper-column count per arm
  and would turn the loud Code 47 into an equally loud Code 53, so it stays on
  the legacy path (pinned by a boundary test). Live: 4 shapes Code47 -> correct,
  counts EQUAL the independent ungrouped oracle. Ratchet caught the first draft
  (a COMMENT naming the raw YAML keys bumped the token count with no new
  branching) — reworded, no baseline bump. EXPOSED **#1149 OPEN** (the sibling
  WITH-barrier aggregation path has no swap branch at all and emits the
  UNMAPPED Cypher name `t.start_city` on BOTH arms; loud, byte-identical on
  main).

- 2026-09-05: **Correctness (ground-rule-1) — unprojected / expression ORDER BY
  keys on the undirected VLP union bound the START role in BOTH arms** (branch
  `fix/1140-unprojected-order-key-role-map`, PR #1148, closes #1140; review
  history on the auto-closed #1145). #1139
  fixed only keys resolvable through an OUTPUT ALIAS; a key with no projection
  to chain through (`RETURN a.bank_id ORDER BY a.balance`) or an EXPRESSION key
  (`ORDER BY toUpper(a.bank_id)`) fell to the legacy path and sorted the
  reversed arm by the WRONG endpoint — silently mis-sorted rows. Each arm's own
  `Cte` already records its role assignment structurally
  (`vlp_cypher_start_alias`/`vlp_cypher_end_alias`); an arm assigning the
  OPPOSITE roles now has the key's `start_*`/`end_*` prefixes flipped. TWO
  first-cut bugs recorded in the commit: (1) reading `plan.ctes` PER ARM never
  fired — only the OUTER plan carries `ctes` (the reversed arm has zero), so
  the name→roles map is captured once and threaded through the recursion;
  (2) returning `Replace(clone)` for non-column nodes stopped `map_render_expr`
  and left the EXPRESSION shape unfixed — must `Recurse`. Ordered strictly
  AFTER #1139's chain, so projected keys are untouched; self-loop endpoints
  (`start == end`) return None. Live (`db_composite_id`): pre-fix the balance
  column comes back scrambled (…15000, 7800.25, 3100.75); post-fix all 32 rows
  ascend monotonically with each balance matching its own account.
  THREE adversarial review rounds each found a CRITICAL, all one class (see
  the `fallback-to-a-proven-wrong-spelling` lesson): (1) prefix flipped but
  column not re-resolved -> binds the other endpoint's value; (2) re-resolving
  via a SCHEMA-WIDE scan let an unrelated denormalized label rewrite an
  unrelated (even non-denorm) query, plus HashMap-iteration nondeterminism;
  (3) the correct per-arm `CteColumnMetadata` lookup STILL fell back to (1)'s
  spelling on its None branch — reachable through any EXPRESSION key because
  the pruner only projects the opposite-role column for BARE keys — emitting a
  Code 47 that main does NOT have. Final: resolve through the arm's own
  metadata and ABSTAIN when the lookup misses (reproducing main byte-for-byte).
  EXPOSED #1143 (aggregate/GROUP BY, same class, loud) + #1146
  (other-endpoint key never projected); #1147 filed then CLOSED as my own
  false report (the repro queried an undeclared property).

- 2026-09-05: **Correctness — denormalized undirected-VLP ORDER BY bound the
  LOGICAL property name (`t.start_city`) instead of the projected PHYSICAL,
  role-correct column** (branch `fix/1141-denorm-undirected-vlp-order-by`,
  PR #1144, closes #1141). A denormalized node whose `from_properties`/
  `to_properties` DISAGREE on a property's physical column reaches the emitter
  in RAW Cypher form — the #471 guard
  (`order_by_property_is_ambiguous_denorm_standalone`) deliberately declines to
  pick one mapping up front. `rewrite_expr_for_vlp` then prefixed that raw name
  verbatim, emitting a column no arm projects (Code 47, loud). New helper
  `vlp_denorm_role_column` resolves it PER ENDPOINT through the schema-catalog
  accessor `NodeSchema::denorm_role_properties` (axis-dispatch rule; ratchet
  clean), which also gives each undirected arm its OWN role — the #1138 class,
  for a shape #1139 could not reach (the raw spelling never matched an output
  alias, so the output-alias chain always fell through to the legacy path). The
  node_id property was equally broken (`t.start_code`) and resolves the same
  way. Gated OFF for the multi-type union CTE (`vlp_multi_type_*`), a DIFFERENT
  generator that names columns by CYPHER property — rewriting those re-dangles
  a working shape (caught in development by the zeek corpus golden, now pinned
  by a boundary test). Live: 38 rows == the independent `o.code` id path == a
  hand-computed two-arm oracle. EXPOSED **#1143 OPEN** (aggregate/GROUP BY on
  the same shape binds `t.end_origin_city` — end role + FROM-role column;
  loud, byte-identical on main).

- 2026-09-05: **Correctness (ground-rule-1) — `*0..0` (and the `*0` spelling)
  rendered as a plain ONE-hop join instead of the zero-hop identity** (branch
  `fix/1135-zero-zero-hop`, PR #1142, closes #1135). `exact_hop_count()`
  returned `Some(0)` and every consumer treats `Some(n)` as an n-edge flat
  r1..rN chain — which has no zero-length form: live, `*0..0` returned the
  1-hop pairs where the answer is one identity row per node. Silent-wrong on
  ALL id shapes. Fixed at the SINGLE SOURCE OF TRUTH: `exact_hop_count()`
  returns None for (0,0), routing via `is_range()` to the recursive CTE whose
  zero-hop seed with `max_hops == Some(0)` (no recursive arm) is exactly this
  shape — the generator already handled it. (A first cut flipped only the
  from_builder gate; the sibling flat-join walkers disagreed → invalid SQL —
  the walkers-must-agree hazard, avoided by fixing the shared predicate
  instead.) Live: identity rows == oracle; *1..1/*2..2/*0..1/undirected/WHERE
  boundaries all correct; 240-combo sweep = exactly the `*0..0` shape (+
  thread-id noise in a pre-existing panic). TWO CORPUS GOLDENS HAD FROZEN THE
  BUG (`test_zero_length_path`, `test_zero_length`): their own source Python
  tests assert `a.name == b.name` and row_count 1 — the #933-class stale-golden
  trap; regenerated with justification. 2 tests (targeting one fails on main).
  Suite green (1738 + 694 + ratchet), clippy clean.

- 2026-09-05: **Correctness (ground-rule-1) — undirected-VLP union ORDER BY
  key bound the START role in BOTH arms → silently mis-sorted rows** (branch
  `fix/1138-order-col-role`, PR #1139, closes #1138). The synthesized
  `__order_col_*` key was rewritten ONCE globally against the primary
  direction; the reversed arm projects role-swapped VALUES (`t.end_bank_id AS
  "a.bank_id"`) but received the same start-roled KEY — its rows sorted by
  the WRONG endpoint (live: b1/b2 interleaved with b3 mid-stream).
  Property-agnostic, pre-existing (found by the #1137 review). Fix:
  extraction captures each key's OUTPUT ALIAS from the outer plan;
  `add_order_by_columns_to_select` (which recurses per arm) re-resolves the
  key through the arm's OWN select item carrying that alias — comparison on
  the normalized `<alias>.<col>` spelling, since the two pipelines produce
  different RenderExpr shapes for the same column. Two dead-ends recorded:
  an exact-expression match fails (the reversed arm's select is
  role-swapped), and a role-swap-the-key heuristic mis-fires when BOTH
  endpoints are projected (`t.start_bank_id` legitimately exists in the
  reversed arm as the OTHER endpoint's value). Live: single-key fully sorted
  (b1×9,b2×9,b3×2), two-key nested sort correct with each key role-matched
  per arm. 360-combo sweep: 1 diff (the target family). 2 structural tests,
  both fail on main (the two-key one was tightened after passing on main —
  a weak test proves nothing). Suite green (1738 + 692 + ratchet), clippy
  clean, zero golden churn.

- 2026-09-05: **Correctness — ORDER BY / GROUP BY on a composite id COMPONENT
  collapsed onto the whole pipe-joined `t.start_id`** (branch
  `fix/1136-order-by-composite-component`, PR #1137, closes #1136). The late
  SELECT/ORDER BY rewriter (`rewrite_expr_for_vlp`, to_sql_query.rs) uses an
  `ends_with("_id")` HEURISTIC to detect id references — `a.bank_id` matched
  and was widened to the whole concat: silently wrong ordering
  (concat-LEXICOGRAPHIC), Code 215 under aggregation, Code 47 in union forms.
  Same class as #1131, different seam (outer projection vs both-endpoint
  WHERE). Fix: a NEW task-local registration
  (`register_vlp_composite_id_components`, query_context.rs, reset in
  `clear_all_render_contexts`) recorded at VLP CTE generation; the rewriter's
  id heuristic consults it FIRST and binds the projected `<prefix>_<col>`
  (#1130's both-arm projection makes that column exist). Live: ORDER BY rows
  correctly grouped b1×5,b2×5 == oracle; the aggregate form (was Code 215)
  returns b1:5,b2:5 == oracle. Single-column ids never register → heuristic
  path byte-identical (boundary-tested). 240-combo ORDER BY sweep: exactly 1
  diff (the target shape). 2 tests (targeting one fails on main). Suite green
  (1738 + 690 + ratchet), clippy clean, zero golden churn.

- 2026-09-05: **Correctness — zero-hop (`*0..N`) composite VLP emitted a
  malformed base arm (Code 44, loud)** (branch `fix/1132-zero-hop-composite`,
  PR #1134, closes #1132). `generate_zero_hop_base_case` interpolated the RAW
  comma-separated composite column string (`start_node.bank_id, account_number
  as start_id` — alias on the SECOND column, concat never built). Fix: route
  the seed id through the composite-aware `emit_id_expr` (#604/#713 pattern:
  thread the column vector, don't stringify), emit the per-component columns
  in the #1130 GROUPED order so UNION ALL binds correctly, and skip components
  in the props loop (a first cut double-projected → Code 44; caught by the
  full-projection probe per the pruning-can-mask lesson). Live: count 15 ==
  oracle AND the full 4-column 15-row matrix row-for-row identical to a hand
  enumeration. 240-combo `*0..2` sweep: 3 diffs = the fix on 2 composite
  schemas + a thread-id in a pre-existing panic message (byte-equal
  otherwise). Focused review (PR #1134) passed all 6 directed attacks (3-arm
  alignment incl. pruned subsets; filters; closed; cross-type refusal;
  nodes(p)/#1077 arrays; LDBC 1454 unchanged) but found a **HIGH the fix
  newly exposed**: the undirected two-CTE split gave BOTH arms `min_hops: 0`,
  so the direction-independent zero-hop identity rows were seeded twice —
  silently DOUBLED (30 vs oracle 25), loud→silent via #1132 making the shape
  render at all (the loud-fix-exposes-silent-bug class). Fixed in-PR: the
  swapped Incoming arm's min bumped to 1, seed lives in the forward arm only
  (25 == oracle; single-walk single-id and LDBC shapes byte-identical/4431
  unchanged; the hop-2 mixed-direction UNDERCOUNT 20-vs-22 is PRE-EXISTING
  #583/#887-family, byte-identical on main). Review also re-confirmed
  pre-existing: ORDER BY on a composite component maps to whole `t.start_id`;
  `*0..0` renders as a plain 1-hop join (semantics bug, all id shapes).
  3 tests (targeting ones fail on main). Suite green (1738 + 688 + ratchet),
  clippy clean, zero golden churn.

- 2026-09-05: **Correctness (ground-rule-1) — cross-endpoint COMPOSITE
  component comparison silently widened to whole-id equality** (branch
  `fix/1131-composite-component-cross-endpoint`, PR #1133, closes #1131).
  `WHERE a.bank_id = b.bank_id` on a composite-id VLP was lowered by the #1103
  path to `start_id = end_id` — the FULL pipe-joined id, i.e. a CYCLE test —
  silently excluding same-bank different-account paths: live 0 vs an oracle 3.
  Post-#1130 every component is projected in BOTH arms (grouped order), so the
  fix maps a component reference to its own `<prefix>_<col>` column (len==1
  ids keep the collapse). Whole-node identity (`a <> b`) now expands to the
  per-component AND — row-equivalent to concat equality and safer for values
  containing `|`; live-verified 10 == oracle 10; the #1103 golden-locking test
  updated accordingly with the rationale. Single-col LDBC comparison unchanged
  (still `start_id = end_id`). 240-combo sweep: exactly 1 diff (the target
  shape). 2 tests (targeting one fails on main). Focused adversarial review
  (PR #1133, no CRITICAL/HIGH) UPGRADED the identity claim: on a
  separator-injection fixture ('x|y'+'z' vs 'x'+'y|z', identical concats)
  main's concat equality DROPPED a `<>` row AND fabricated a phantom `=`
  "cycle" — the per-component expansion is strictly MORE correct, not merely
  row-equivalent. Also live-verified: mixed one-operand conjuncts (2==2),
  `<>` (7==7), ordering `<` (5==5, main 7 via concat lexicographic
  false-positives); FK-edge/undirected/shortestPath/multi-type/renamed-component
  all bind correctly. Review re-confirmed **#1132** (zero-hop composite
  malformed — the zero-hop base arm never got composite-capable id emission)
  + found LOW: a component physically named `id` collides with the whole-id
  alias (Code 179, loud, pre-existing). Suite green (1738 + 686 + ratchet),
  clippy clean, zero golden churn.

- 2026-09-05: **Correctness — a filter on a COMPOSITE node_id COMPONENT was
  left unrewritten in the VLP wrapper → Code 47 (loud)** (branch
  `fix/1123-composite-id-filter-component`, PR #1130, closes #1123). A
  composite id's `end_id` is a pipe-joined concat with no per-component
  target, so BOTH channels — a schema `filter: "bank_id = 7"` AND a user
  `WHERE b.bank_id = 'x'` — emitted a bare `end_node.bank_id` in the wrapper.
  Fix: composite id components FALL THROUGH the id-skips (the #1118
  schema-filter block and the regular VLP property builder, both sides) and
  are projected as ordinary `<prefix>_<col>` columns; the #1128
  boundary-aware rewrite binds the wrapper predicate to them. Single-column
  ids keep the skip (rewrite onto `end_id`, locked by a boundary test). Live
  on a populated composite fixture: Code 47 → **2 == oracle** (both
  channels). 240-combo sweep vs main: exactly 1 diff (the target shape).
  2 tests (targeting one fails on main). Adversarial review (PR #1130) found a
  **CRITICAL** in the first cut and BLOCKED the merge: the recursive arm
  emitted composite components INTERLEAVED per column while the base arm
  groups them — UNION ALL binds by POSITION (#908 class), so every hop>=2 row
  swapped `start_account_number`↔`end_bank_id`, silently scrambling
  RETURN-position component reads (PRE-EXISTING on main: hop>=2 was always
  wrong, no WHERE needed) and making the new wrapper end-filter read scrambled
  data (loud→WRONG: 2 rows vs oracle 4; a filter on a NONEXISTENT bank
  returned 3 phantom rows; my count(*) validation passed only because pruning
  happened to align the arms — correctness depended on which columns the
  query RETURNed). Fixed in-PR by aligning the recursive block to the base
  arm's grouped order (+ keying start pass-throughs on the START composite,
  not end's): all reviewer repros now == oracle, and main's pre-existing
  RETURN-position scramble is fixed too (10/10 rows correct). Structural
  arm-order test added (fails on main). Suite green (1738 + 683 + ratchet),
  clippy clean, zero golden churn.

- 2026-09-05: **Correctness (ground-rule-1) — schema-filter column colliding
  with a differently-mapped declared property mis-bound the wrapper predicate
  to the WRONG column** (branch `fix/1122-structural-end-filter-rewrite`,
  PR #1128, closes #1122). `filter: "kind = 'A'"` + `property_mappings: kind:
  decoy` → two coupled defects: the #1118 projection SKIPPED the collision
  (leaving the filter unprojected) and `rewrite_end_filter_for_cte`'s
  cypher-ALIAS-spelling replace then rewrote `end_node.kind` onto `end_kind`
  — the declared property's projected column, holding `decoy`'s value. Valid
  SQL, WRONG ROWS, no error: live pk 3 where the answer is pk 2, with the
  COUNTS agreeing by coincidence (1 either way — a count-only oracle passes
  this defect; assert on IDs). Fix: (1) project the collision under a mangled
  `__sf_<col>` alias bound to the REAL column; (2) DELETE the alias-spelling
  replace — filters reach the rewrite already property-mapped (verified: a
  236-combo end-WHERE sweep and the full suite are byte-identical without it),
  so it had no covered use and was purely the mis-bind vector; an uncovered
  reliance now fails LOUD, never silently against the wrong column. LDBC
  matrix re-verified (1343/1454/1343/199). New fixture
  `schemas/test/decoy_schema_filter.yaml` + 3 tests (targeting one fails on
  main). Adversarial review (PR #1128, VERIFIED no regression across ~50
  differential shapes + the full #1122 shape matrix incl. shortestPath /
  zero-hop / undirected / closed — main wrong or Code 47 on most) found the
  retained plain `str::replace` re-created the decoy bind on a PREFIX PAIR
  (`kind` + `kind_extra`→decoy2): shortest-first replace corrupted
  `end_node.kind_extra`→`end_kind_extra`, correctness DEPENDENT ON THE YAML
  PREDICATE ORDER (pk 3 one order, pk 2 the other) — and the pruner deleted
  the dead mangled projection, erasing the evidence. Reworked in-PR: rewrite
  now longest-first + word-boundary (`replace_column_token`) + literal-aware
  (`rewrite_outside_string_literals`) — the #934 primitives from the same
  file; both orders now pk 2 == oracle, and the id-prefix (`pk_flag` with
  node_id `pk`, was Code 47 both binaries → now pk 3 == oracle) and
  literal-corruption (`= 'end_node.full_name'` edited inside the VALUE) cases
  verified fixed too. Also hardened the `__sf_` mangle against a declared
  property literally named `__sf_<col>` (escape by doubling; was a loud
  resurrected skip). Fixture gained the Q prefix-pair label + 2 tests. Suite
  green (1738 + 680 + ratchet), clippy clean, zero golden churn.

- 2026-09-05: **Correctness (ground-rule-1) — the type-inference ViewScan
  rebuilds dropped `schema_filter`, silently disarming every downstream
  schema-filter application for inferred-label nodes** (branch
  `fix/1125-flat-closed-single-hop-schema-filter`, PR #1126, closes #1125).
  Most visible on the FLAT closed single-hop `(a:Country)-[:R]->(a)` / `*1..1`
  (the closed endpoint always goes through label inference): a City self-loop
  leaked through a `:Country` pattern — 2 vs an oracle 1, and the property form
  returned the excluded row's value. ROOT CAUSE upstream of #1120's symptom:
  three ViewScan-rebuild sites in `analyzer/type_inference.rs` set
  `is_denormalized`/properties but not `schema_filter`/`node_label`. Fix: carry
  both through, via a NEW schema-catalog API
  `NodeSchema::carryable_schema_filter()` (denorm returns None — #1119's family
  keeps its behavior; first cut used raw `is_denormalized` branches and the
  RATCHET rejected it, again). The MULTI-label inferred arm deliberately does
  NOT carry (one label's filter would wrongly restrict the others — caught live
  when `(a:Person)-[r]->(b)` grew a spurious `WHERE b.type = 'City'`; locked by
  a boundary test). CONSEQUENCE for #1120: the labeled closed CTE shapes now
  resolve their filter through the NORMAL plan-walk (end-wrapper placement,
  row-equivalent under `start_id = end_id`; re-verified 4/5/12 == oracles), so
  the #1124 label-fallback no longer fires — kept as a defensive net, comment
  updated. Adversarial review (PR #1126, no CRITICAL) CORRECTED my
  change-surface claim: the real surface is LARGER than the 4 closed
  single-hop shapes — single-label inferred-target opens
  (`(a:Person)-[:IS_LOCATED_IN]->(b)`) also gain a node join +
  `WHERE b.type='City'` (semantically correct — main was internally
  INCONSISTENT, applying the filter on ORDER BY but not count(*) forms of the
  SAME query — but it defeats the count-only join-elision optimization for
  filtered targets, a perf cost). That load-bearing join EXPOSED a latent
  schema misdeclaration (review H1): `ldbc_snb.yaml` `WORK_AT to_id:
  OrganisationId` vs physical `CompanyId` (other 3 LDBC schemas were right) —
  fixed in the same PR, 21357 == oracle. Review M2 filed as **#1127** (OPEN,
  pre-existing): multi-label UNION arms apply NO per-label filter, so a
  stray-subtype edge row over-returns and single- vs multi-label forms of the
  same traversal disagree; correct design = per-arm filters, locking test
  annotated accordingly. 3 regression tests (targeting one fails on main).
  Suite green (1738 + 675 + ratchet), clippy clean, zero golden churn.

- 2026-09-04: **Correctness (ground-rule-1) — a CLOSED VLP pattern
  `(a:Country)-[:R*2..3]->(a)` dropped its node schema `filter:` entirely,
  silently** (branch `fix/1120-closed-vlp-schema-filter`, PR #1124, closes
  #1120). `DuplicateScansRemoving` replaces the repeated endpoint's subtree
  with `Empty`, and the surviving side's ViewScan is rebuilt WITHOUT
  `schema_filter` — so both plan-walks in `extract_schema_filter_from_node`
  returned None and the filter vanished. Cycles through EXCLUDED nodes were
  counted: on a cyclic fixture with a Country 3-cycle + a City 2-cycle,
  directed `*2..3` returned 5 vs an oracle 3; zero-hop `*0..2` 12 vs 5
  (counting City zero-hops); undirected `*2..3` 20 vs 12. INVISIBLE on LDBC's
  acyclic Place graph (0 == 0 by coincidence) — the cyclic-oracle lesson again,
  and the cycle must contain EXCLUDED nodes or it also agrees by coincidence.
  Fix: when both walks return None on a closed pattern, re-resolve the filter
  from the SCHEMA by label into the base arm's START slot; same variable ⇒ same
  node ⇒ once suffices (the closure predicate `start_id = end_id` equates the
  endpoints; unlabeled intermediate hops stay unfiltered — verified by an
  adversarial Country→City→Country cycle that must and does count). POSITIVE
  gate on `JoinStrategy::Traditional` (the first cut used raw
  `is_denormalized`/`is_fk_edge` flags and the RATCHET CAUGHT IT — rule 7
  works). Adversarial review (PR #1124, no CRITICAL/HIGH) CORRECTED the scoping
  claim: the Traditional gate is WIDER than "standard schema" — POLYMORPHIC
  edges over standard node tables and the standard-node arm of MIXED schemas
  also classify Traditional, so the fallback fires there too, and is verified
  correct live (polymorphic closed *2..3/*2..2/*0..2 → 4/3/6 == oracles, main
  7/4/10; now pinned by a committed polymorphic test + fixture). Truly
  denormalized and FK-edge closed shapes ARE byte-identical to main (#1119
  class). Review also surfaced **#1125** (OPEN): the FLAT single-hop closed
  shape (`(a:Country)-[:R]->(a)`, `*1..1`) still drops the filter (2 vs oracle
  1) — it renders via the #994 fold with no node join at all, leaving a seam at
  exactly hop 1. Composes with a user WHERE (1 == oracle 1). The #1118 boundary test `ldbc_1118_closed_pattern_unchanged` was
  UPGRADED to `ldbc_1120_closed_pattern_schema_filter_in_base_arm` (correctness)
  + 2 new boundary tests. Suite green (1738 + 671 + ratchet), clippy clean,
  zero golden churn.

- 2026-09-04: **Correctness (ground-rule-1) — a node schema `filter:` column was
  never projected into the VLP CTE, so the end-filter reference went out of
  scope** (branch `fix/1118-vlp-schema-filter-column-projection`, PR #1120,
  closes #1118). A node-level YAML `filter:` (`Country.filter: "type =
  'Country'"`) is combined into the end-filter slot, but #607 defers the end
  predicate to the OUTER WRAPPER, which can only reference columns the recursive
  CTE projects. `filter_properties` is built from the query TEXT plus
  `PropertyRequirements` — a schema filter is a SCHEMA fact invisible to both —
  so the column was pruned and the wrapper emitted a bare `end_node.type`:
  ClickHouse **Code 47 on every multi-hop-capable shape**. Reachable in the
  SHIPPED LDBC schema, whose `City`/`Country`/`Continent`/`University`/`Company`
  labels are all `filter:`-discriminated views over one physical table. Live
  matrix on `ldbc` SF1, each verified against a hand-computed edge-distinct
  oracle: `*1..2` Code 47 → **1343**, `*0..2` Code 47 → **1454**, shortestPath
  Code 47 → **1343**; `*1..1` (1343) and `*2..2` (0) already passed — they render
  as flat joins / a base-case-only CTE where `end_node` IS in scope — and the
  START-side filter (base arm, 111) was always correct. Fix: re-add the schema
  filter's columns to `filter_properties` AFTER pruning, mirroring how a user
  WHERE's columns reach the CTE via `extract_properties_from_filter`; the
  declared property that maps to the column supplies the output alias, falling
  back to the raw column name for the undeclared case (LDBC's `type`). Gated PER
  ENDPOINT — a mixed-access pattern has one embedded and one own-table endpoint,
  so a whole-pattern gate is wrong in both directions. 5 regression tests
  (`ldbc_1118_*`), full suite green (1738 + 668 + ratchet), clippy clean, **zero
  golden churn**. Exposed **#1119** (OPEN): a DENORMALIZED endpoint drops its
  schema filter entirely and SILENTLY (6 vs an oracle 3 on a purpose-built
  fixture) — unreachable in every shipped schema, filed rather than half-fixed.
  Also exposed **#1120** (OPEN): a CLOSED pattern `(a:Country)-[:R*2..3]->(a)`
  drops its schema filter entirely and silently (5 vs an oracle 3). Both are
  byte-identical on main and on this branch. NOTE on oracles: the closed-pattern
  defect is INVISIBLE on LDBC's acyclic `Place` graph (0 == 0 by coincidence) —
  finding it needed a cyclic fixture in which the filter actually discriminates,
  reinforcing the `cyclic-oracle-for-edge-uniqueness` lesson. Adversarial review
  (no CRITICAL/HIGH) additionally found: the first cut projected a column for the
  START endpoint too, which `prune_vlp_columns` silently deleted again everywhere
  EXCEPT the undirected mixed VLP, where it survived as dead weight and made the
  denorm family's SQL differ — so the block is now END-endpoint-only and gated off
  the denorm/mixed strategies (whose end filter stays in the base arm); and two
  further PRE-EXISTING defects in `rewrite_end_filter_for_cte`'s textual
  `str::replace`, filed as **#1122** (a cypher property named after a different
  physical filter column mis-binds the predicate — SILENT: returns pk 3 where the
  answer is pk 2, and the COUNTS agree by coincidence) and **#1123** (a filter on a
  COMPOSITE node_id component is left unrewritten → Code 47, loud).

- 2026-09-04 (backfill): the six PRs merged 2026-08-31..09-04 were NOT logged
  here at merge time, contrary to §1 rule 3. Recorded now, newest first:
  **#1117** `af49fb47` — #1113 follow-up: the count/size pattern-comprehension
  inner-WHERE renderer returned `""` for an unhandled variant, which POISONED
  the parent operator (`toLower(x.name) = 'bob'` → `WHERE  = 'bob'`; a `CASE`
  predicate vanished entirely → live count 4 where the oracle is 2). Now returns
  `Option<String>`; `None` propagates and all 5 call sites refuse.
  **#1116** `7e858353` — #1113: an inner WHERE rejected by the #882 allowlist was
  dropped instead of refused (silent over-count).
  **#1115** `24c874a0` — #1112: node identity in RETURN position emitted an
  invalid `a.* = b.*`.
  **#1114** `af1d3e93` — #1111: a denormalized both-endpoint WHERE predicate was
  applied on the base case, not the wrapper (cyclic fixture: 14 vs an oracle 9).
  **#1110** `04240dbf` — #1104: node-identity comparison across mismatched
  node_id arity now refuses loudly instead of comparing incomparable keys.
  **#1109** `8cd13f6e` — #1103: a both-endpoint WHERE predicate was applied on
  the BASE CASE, deleting legal paths (`*1..2` 3728 vs an oracle 3942) and
  leaking self-paths (`*1..3` 52 vs an oracle 0).

- 2026-08-09: **Correctness (ground-rule-1) — `ORDER BY <expr> DESC` placed
  NULLs last, but Neo4j places them first (and Databricks ASC diverged too)**
  (branch `fix/order-by-null-placement-1065`, PR #1066 `44232ef2`, closes
  #1065). A bare emitted `ORDER BY … ASC|DESC` inherited each backend's own
  NULL-placement default, diverging from Neo4j on 3 of 4 (dialect × direction)
  cells (Neo4j: nulls last on ASC, first on DESC; ClickHouse: last on both;
  Spark/Databricks: first on ASC, last on DESC). Most visibly `ORDER BY x DESC`
  returned NULLs last where Neo4j returns them first — an observable silent-wrong
  ordering. This is the general normalization pass that closed **#556**
  explicitly deferred (it handled only the narrow `id()`-union-salvage key).
  Fix: new `FunctionMapper::order_by_nulls_clause(descending)` returning the
  minimal `NULLS …` suffix each dialect needs from its own default (Rule #7 —
  routed through the mapper, ratchet neutral): ClickHouse DESC→`" NULLS FIRST"` /
  ASC→`""` (CH ASC default already correct → stays bare → zero CH-ASC golden
  churn); Databricks DESC→`" NULLS FIRST"` / ASC→`" NULLS LAST"`. Applied at all
  4 user-facing ORDER BY direction render sites in `to_sql_query.rs`; internal
  window/VLP/pagerank orderings (format-string SQL) untouched; the id()-salvage
  key keeps its own direction-independent `NULLS LAST` (id() is never NULL).
  Live-verified (CH `DESC` → `NULL,3,2,1`; ASC unchanged); Databricks
  inspection-verified vs the Spark oracle (not executable here, same as #556).
  439 goldens regenerated — every changed line is exactly the appended NULLS
  clause (no structural drift; no CH golden gained `ASC NULLS`; no
  wrong-direction or doubled clause). 2 new discriminating goldens
  (`order_by_nulls_placement_1065`), unit tests both dialects. Full suite green
  (1731 lib + 603 integration), ratchet neutral. Adversarial review APPROVE.

- 2026-08-09: **Doc — flag pattern-comprehension aggregate scalar forms as
  interim, not Neo4j-correct** (branch `docs/pattern-comp-agg-1062`, PR #1063
  `47fd2b1d`; tracking issue #1062 filed, #1053 cross-linked). Comment-only. On
  loop restart, the tip of main was PR #1058 (`2121fa0b`), which fixed the
  constant-`1` fold (`MIN(1)`→`MIN(target_prop)`) for numeric aggregates over a
  pattern comprehension — a real improvement, but it settled on a **scalar**
  answer that is **not** Neo4j-correct and locked it into 8 goldens. Oracle
  ([Neo4j aggregating functions](https://neo4j.com/docs/cypher-manual/current/functions/aggregating/)):
  `min()`/`max()` over a set of lists returns the **whole list**; a pattern
  comprehension is one list per outer row, so `min`/`max`→whole list,
  `collect`→list-of-lists, `sum`/`avg`→**error**, `count`→1 per outer row,
  empty→`null`. Live-verified on `db_standard` @ `2121fa0b`. Full fix is
  design-cycle-shaped (list-value modelling + dialect-aware loud-error/null),
  tracked on #1062; maintainer chose to keep #1058's scalar as a documented
  stepping-stone and add an `INTERIM (#1062)` caveat at the emit site so the
  code + goldens are not mistaken for verified output. No functional change.

- 2026-08-08: **Correctness (ground-rule-1) — comparison/predicate results
  rendered as ClickHouse `UInt8` `1`/`0` instead of Neo4j boolean `true`/`false`
  in RETURN/WITH projections** (branch
  `fix/comparison-boolean-projection-1057`, PR #1059 `57b0eb9f`, closes #1057).
  A boolean-valued PROJECTION item — comparison (`>`/`<`/`=`/`<>`/…), `IN`,
  `STARTS WITH`/`CONTAINS`/`ENDS WITH`, `=~`, `IS NULL`/`IS NOT NULL`, boolean
  scalar fns (`toBoolean`/`isEmpty`/…), `EXISTS`, and schema-declared Boolean
  columns — was emitted as a bare CH expression whose result type is `UInt8`, so
  the wire value was `1`/`0` rather than Neo4j's `true`/`false` (silent
  type-fidelity divergence; a client reading `n.age > 30 = 1` gets the wrong
  type). Oracle: Neo4j `RETURN n.x > 2 AS b` yields boolean true/false;
  NULL-propagation preserved (`null > 2` → null). Same class as #851
  (head/last) and #1051 (max/min-empty). ROOT: the render-site classifier
  (`type_inference.rs::infer_operator_type`) already proves these
  `RenderType::Boolean`; that type just wasn't applied at projection emit. FIX
  (Rule #7 dispatch, no baseline bump): wrap a SELECT item in the dialect's
  native boolean cast when `infer_render_type` proves it Boolean, routed through
  a new `FunctionMapper::cast_bool` (CH `CAST(expr AS Nullable(Bool))`;
  Databricks `CAST(expr AS BOOLEAN)`). Applied at the TWO projection emitters:
  `SelectItems::to_sql` (main path — also renders inner CTE / non-aggregate
  UNION-branch projections, covering WITH-barrier + UNION) and
  `build_union_inner_select` (the aggregate-over-UNION pre-aggregation rows for
  undirected/bidirectional + aggregation and polymorphic/multi-source schemas —
  a SEPARATE emitter that `SelectItems::to_sql` does not reach; the outer
  aggregate SELECT inherits `Nullable(Bool)` by alias reference). The
  aggregate-over-UNION emitter was a coverage gap caught in adversarial review
  and closed before merge. Correctness boundary: CH `Bool` is physically
  `UInt8`, so the wrap is transparent to every downstream op (`= 1`, arithmetic,
  `sum`, `AND`, GROUP/ORDER/DISTINCT) — only the wire display changes (GROUP BY
  on a wrapped boolean key preserves counts + the NULL group); `Nullable(Bool)`
  is NULL-safe (bare `CAST(NULL>2 AS Bool)` throws Code 70);
  conservative-None means a comparison nested inside `if()`/`CASE`/a lambda
  condition stays `UInt8` and WHERE-position predicates are untouched; a Boolean
  column needs a schema `property_types` declaration to be typed (an undeclared
  `UInt8` column is left as-is — honest under-specified-schema outcome).
  Live-verified on db_standard + polymorphic (comparisons/IN/STARTS WITH/
  CONTAINS/ENDS WITH/=~/IS NULL/NOT → true/false in direct, WITH-barrier, UNION,
  VLP, and undirected+aggregate positions; NULL preserved; WHERE unaffected).
  Full suite green (1727 lib + 603 integration incl. new discriminating
  `bool_projection_1057` + `bool_projection_agg_union_1057` both dialects +
  `cast_bool` unit tests + ratchet no-bump + clippy + fmt); 4 pre-existing
  goldens regenerated (`IS NOT NULL`/`toBoolean` projections — pure bool-wrap).
  Adversarial review (2 rounds): APPROVE.

- 2026-08-08: **Correctness (ground-rule-1) — `max()`/`min()` over an empty
  input set returned the ClickHouse type default instead of Neo4j `null`**
  (branch `fix/max-min-empty-set-null`, PR #1052 `402fc953`, closes #1051).
  Cypher `max()`/`min()` over zero input rows returned CH's bare-aggregate type
  default (`0` / `''` / epoch) rather than Neo4j's `null` — silent-wrong (a user
  reading `max(age)=0` believes a real 0 exists). Per the Neo4j KB, on zero rows
  `sum`→0/`stDev`→0.0 but `avg`/`min`/`max`/`percentile*`→null. Same
  silent-wrong class as #851 (`head([])`/`last([])` type-default → null). ROOT:
  the function registry mapped Cypher `min`/`max` → CH plain `min`/`max`; the
  NULL-on-empty combinator (`FunctionMapper::min_or_null()`) existed but was
  wired only into the VLP `length(path)` rewrite (#349), never the general
  aggregate path. FIX (one seam, Rule #7): route the `min`/`max` registry
  entries through the existing dialect dispatch (`name_for`) — `clickhouse_name =
  minOrNull`/`maxOrNull`, `databricks_name = Some("min")`/`Some("max")`
  (Spark/ANSI `min`/`max` already return NULL on empty, so Databricks stays
  byte-identical). Both the direct SELECT and WITH-barrier CTE aggregate paths
  render through the registry (Path A), so one change fixes both; Path C
  (`render_expr_to_sql_string`) only renders WHERE/filter/IN-list positions
  where Cypher disallows aggregates, so it is unaffected. Correctness boundary:
  ONLY the zero-row case changes — non-empty groups are byte-identical
  (`min`==`minOrNull` with ≥1 row), all-NULL input already returned NULL under
  bare CH `min`, grouping-aggregation-over-empty correctly stays 0 rows.
  Live-verified on db_standard (empty→null direct + WITH-barrier; non-empty /
  GROUP BY / string-max unchanged; Databricks dialect emits plain `max`/`min`).
  Full suite green (1726 lib + 599 integration incl. new discriminating
  `max_min_empty_set_returns_null_via_or_null_1051` + ratchet no-bump + clippy);
  11 goldens regenerated (pure `max(`→`maxOrNull(` / `min(`→`minOrNull(`
  substitution). Adversarial review: APPROVE, no BLOCKING/MAJOR after extensive
  live probing (dispatch completeness, Nullable ripple, semantics, dialect
  split, test quality). Review surfaced a SEPARATE pre-existing bug filed as
  a follow-up: pattern-comprehension `min([(u)-[:R]->(x) | x.prop])` aggregates
  the constant `1` not the projected value.

- 2026-08-08: **Correctness — OPTIONAL anchor-less count/aggregate dropped
  isolated-anchor rows** (branch `fix/1041-optional-anchorless-count-drops-null-row`,
  PR #1048, closes #1041). An OPTIONAL single hop projecting NO node column
  (bare `count(*)`/`count(r)`/`r.<prop>`) silently dropped every zero-degree
  anchor's NULL-extended row (live db_standard directed: returned 9, true 10;
  undirected loud-errored). ROOT: the `SingleTableScan` optimization in
  `GraphJoinInference` (`inference.rs:~3277`) collapses to a bare edge scan
  when `neither_node_referenced`, WITHOUT checking optional-ness — a
  cardinality-preserving move only when result rows == edge rows (mandatory
  hop, OR fully-optional hop with no required driver). FIX: disable the
  collapse iff the hop is optional AND has a REQUIRED endpoint
  (`hop_is_optional && (!left_is_optional || !right_is_optional)`) — the
  required endpoint becomes the FROM driver whose rows must survive; the edge
  stays a LEFT JOIN so NULL-extension is preserved. Mandatory hops and
  fully-optional patterns (leading `OPTIONAL MATCH`, cartesian) keep the
  collapse (byte-identical). This also (a) makes the #583 undirected
  doubled-edge swap reachable for anchor-less counts (was loud — no LEFT JOIN
  to swap), and (b) corrects a SECOND silent-wrong bug the #983 test had
  frozen: OPTIONAL closed self-loop `count(*)` returned 10 (all edges) on
  main, true 5 (constraint now in the LEFT JOIN ON, not an outer WHERE).
  Two adversarial review rounds: R1 caught **B1** (mirror-direction
  over-count when the ANCHOR ITSELF is optional — leading 9→10, cartesian
  54→60), fixed by the required-endpoint refinement; R2 confirmed resolved +
  found the refined gate fixes EXTRA silent-wrong bugs (required-endpoint on
  the TO side: main 54→10; composite intended: main 8→10). Live-verified all
  layouts; full suite (1724 lib + 598 integration incl. new
  `anchorless_optional_count_preserves_anchor_1041` with both B1 shapes +
  ratchet + clippy) green; no axis-token bump (uses existing is_optional
  flags).

- 2026-08-08: **Correctness — composite single-hop undirected OPTIONAL
  spurious NULL row (FINAL #583 layout — cluster CLOSED)** (branch
  `fix/583-composite-undirected-optional-null`, PR #1045, composite stage of
  #583). The last remaining layout: an undirected single-hop `MATCH (a)
  OPTIONAL MATCH (a)-[:R]-(b)` over a COMPOSITE-key self-ref edge (both
  endpoints keyed by a multi-column node id, e.g.
  `(a:Account)-[:TRANSFERRED]-(b:Account)` on `[bank_id, account_number]`)
  split into two independent NULL-extending arms → spurious `(anchor, NULL)`
  for pure sinks + phantom `(NULL, neighbor)` (live db_composite_id: 20 rows,
  4 wrong; correct = 16, 0 NULL). Rather than a fourth parallel stage,
  composite FOLDS into the merged **standard** doubled-edge path — it is
  "standard with N-column keys" (a composite plain-edge self-ref is
  `is_plain_edge_table()`, non-polymorphic, same-label; the per-column
  composite join equality the builder already emits works UNCHANGED against a
  doubled subquery). Three surgical edits: (1) `doubled_edge_walk_compatible()`
  accepts composite endpoints (was `Identifier::Single`-only), requiring EQUAL
  from/to arity for the positional swap; (2) the standard analyzer core drops
  its two `Identifier::Single` gates (arity now enforced by the helper) — the
  #617-VLP and #583-poly cores KEEP their `Single` gates, so composite does
  not leak into them; (3) `build_standard_doubled_edge_subquery` swaps EVERY
  from/to column POSITIONALLY (`to[i] AS from[i]`, `from[i] AS to[i]`) and
  fails LOUD (`None` → caller errors) on arity mismatch. The join-swap seam is
  unchanged. Positional-swap soundness: both the swap and the join conditions
  derive from the SAME `rel_schema.from_id`/`to_id`, so column ordering cannot
  diverge (adversarially verified, incl. a cross-bank fanout probe: CHASE's 4
  accounts → exactly the 4 real transfers, not the 16 a bank-only join would
  fan out). Live-verified: 16/0-NULL exact match to a hand-derived oracle;
  isolated account → exactly one `(anchor, NULL)`, pure sinks → none;
  `count(r)` correct (no spurious NULL group); `r.<prop>` resolves; directed
  control unchanged. Full suite (1723 lib + 597 integration incl. new golden
  `composite_undirected_optional_renders_doubled_edge_583` + ratchet + clippy)
  green; no axis-token bump (routes through `columns()` /
  `doubled_edge_walk_compatible()`). **#583 is now fully closed** — denorm
  (#1029) + standard (#1039) + poly (#1043) + composite (#1045) all converge
  on one doubled-edge-AS-edge mechanism. Bounded residuals: **#1041**
  (anchor-less projections, all layouts) + a newly-filed bare-disconnected-
  clause NIT (legacy two-arm fallback, pre-existing, identical across layouts).

- 2026-08-08: **Refactor — #887 Phase 1–2 `EdgeUniquenessPolicy` predicate fold**
  (branch `refactor/887-edge-uniqueness-policy`, PR #1049). Byte-identical.
  Introduced `EdgeUniquenessPolicy { kind, identity }` (`variable_length_cte.rs`)
  as the single authority for a VLP recursive arm's edge-vs-node uniqueness
  DECISION + cycle-check spelling, replacing the two inline `uses_edge_uniqueness`
  copies (VLC `&self`, CM `&CteGenerationContext`) that kept drifting apart
  (#806/#628/#710/#808/#606/#978/#980 were each "one site disagreed"). Built from
  resolved PRIMITIVE inputs (the two callers read `min_hops`/`shortest_path` from
  different owners); both copies now delegate to it, and the 3 single-alias gates
  (standard/mixed/denorm) route through `recursive_cycle_predicate()`. The 2
  fk-edge arms keep their two-alias `build_fk_edge_tuple` spelling (fk-tuple fold
  deferred), routing only the decision. Landed via the doc §5 debug_assert spike
  (commit 1 asserts byte-identity under the debug corpus sweep; commit 2 deletes
  the inline copies). Zero golden churn, full suite (2357) + ratchet + clippy
  green, net −56 lines. Completes the Phase 1–2 refactor; the flat pairwise guard
  stays predicate-shaped (out of scope by design).

- 2026-08-08: **Correctness — polymorphic single-hop undirected OPTIONAL
  spurious NULL row** (branch `fix/583-polymorphic-undirected-optional-null`,
  PR #1043, poly stage of #583; composite stays OPEN). The polymorphic analog
  of the standard stage below: an undirected single-hop `MATCH (a) OPTIONAL
  MATCH (a)-[:R]-(b)` over a polymorphic edge (all types in one shared table
  discriminated by a type column + per-endpoint label columns) split into two
  independent NULL-extending branches → spurious `(anchor, NULL)` + phantom
  `(NULL, neighbor)`. Live: plain 24 rows → 25 (one NULL, isolated anchor);
  `count(r)` shed a spurious `NULL` group. Fix mirrors the standard stage
  (analyzer keeps ONE `was_undirected` GraphRel; render swaps the edge join for
  a doubled subquery via `collect_graph_rels` + loud-if-unswapped) with two
  poly-specific adaptations: (1) the type/label discriminator lives in the edge
  join's `pre_filter` (which the SQL generator wraps as `(SELECT * FROM <table>
  WHERE …)`), so the swap folds it into BOTH orientation arms and CLEARS
  `pre_filter` to avoid a double-wrap; passthrough columns come from
  `doubled_edge_passthrough_columns()` (includes the discriminator columns). (2)
  Same-label is checked on the QUERY endpoints, not the rel schema — a poly
  edge's `from_node`/`to_node` are the `$any` sentinel, so
  `rel_schema.from_node == to_node` is vacuously true for every poly edge
  including a cross-label one (AUTHORED User→Post), where a symmetric filter
  would be wrong on the reverse arm; the gate requires the two query GraphNodes
  to carry the same concrete label. Live-verified: discriminator preserved
  (undirected FOLLOWS = 24 incidences, not inflated by the other types sharing
  the table); cross-label AUTHORED correctly keeps the legacy split. Same
  bounded **#1041**-class loud residual (anchor-less projections). **Composite**
  is the last remaining #583 layout. Full suite (1723 lib + 596 integration +
  ratchet) green; zero golden changes (render regression test added).

- 2026-08-08: **Correctness — standard single-hop undirected OPTIONAL spurious
  NULL row** (branch `fix/583-standard-undirected-optional-null`, PR #1039,
  standard stage of #583; polymorphic/composite stay OPEN). The standard
  (separate-edge-table) analog of the denorm stage above: an undirected
  single-hop `MATCH (a) OPTIONAL MATCH (a)-[:R]-(b)` split into two independent
  `LEFT JOIN` branches under `UNION ALL`, each NULL-extending blind to the
  other — producing a spurious `(anchor, NULL)` AND (worse than denorm) a
  phantom `(NULL, neighbor)` row from the neighbor-driven second branch. Live:
  plain 24 rows → 23 (one NULL, for a genuinely isolated anchor); `count(b)`
  shed a spurious `NULL` group. Fix mirrors the denorm stage exactly: an
  analyzer pre-pass (`normalize_undirected_standard_single_hop_optional_rels`,
  gated on `is_plain_edge_table() && !is_polymorphic() && same-label && scalar
  from/to ids`) keeps the hop as ONE `was_undirected` GraphRel, and the render
  SWAPS just the edge join's target table for a doubled-edge subquery (each edge
  row in both orientations, from/to swapped under their original names, aliased
  AS the EDGE via `build_standard_doubled_edge_subquery`) — the neighbor and any
  sibling joins are left untouched, and the edge alias + all its physical
  columns stay exposed so `count(r)` / `r.<prop>` resolve. Every matching hop in
  the tree is collected (`collect_graph_rels`, both `CartesianProduct` branches)
  and swapped; any un-swappable normalized hop fails LOUD (never a silent
  single-direction render). Three adversarial review rounds hardened this: round
  1 caught 3 blockers from an initial AS-neighbor approach (edge-var Code 47,
  `count(*)` silent-wrong, dropped sibling joins) → reworked to the AS-edge swap;
  round 2 caught a loud→silent regression on disconnected multi-clause patterns
  (left-biased `find_graph_rel` missed the right-branch hop) → fixed with the
  tree-walking collector; round 3 confirmed clean. `is_polymorphic()` dispatch
  predicate added to the schema catalog (rule 7). **Scoped standard-only**:
  polymorphic keeps the discriminator via the legacy path; composite excluded
  (scalar-id gate); fk-edge never had the bug; #583 stays OPEN for those.
  Follow-up **#1041** filed (anchor-less projections like bare `RETURN count(*)`
  fail loud where the edge is promoted to FROM — bounded, loud-over-silent).
  Full suite (1723 lib + 595 integration + ratchet) green.

- 2026-08-07: **Correctness — denorm closed `*0..N` VLP drops every cycle
  (#978/#980, #887 Phase 2b; PR #1040)**.
  `DenormalizedCteStrategy` stayed NODE-unique for closed zero-hop patterns
  (`uses_edge_uniqueness` required `min_hops >= 1`), so `(a)-[:R*0..]->(a)`
  silently returned only zero-length self rows (the #605/#625 guard premise).
  Fix mirrors standard #628: closed zero-hop (`is_closed_pattern` = alias
  equality) is edge-unique; the #978 (inference.rs) + #980 (filter_builder.rs)
  fail-louds are deleted. The zero-hop base's empty `path_edges` seed exposed a
  LATENT SHARED defect on live run: bare `[]` = `Array(Nothing)` is rejected by
  the ClickHouse recursive-CTE engine against the recursive arm's
  `Array(Tuple(...))` (CANNOT_CONVERT_TYPE) — the standard #628 path had the
  identical latent bug (users/follows were empty, so never live-hit). Both
  standard + denorm zero-hop bases now seed a TYPED-empty array via the new
  `typed_empty_edges_seed` (`variable_length_cte.rs`): `(SELECT
  arraySlice([tuple(__seed_edge.<identity>)], 1, 0) FROM <edge source> AS
  __seed_edge LIMIT 1)` — an uncorrelated scalar subquery over the edge table,
  the only source of the real element dtypes (schema has no edge-id type
  info); dialect-routed (`arraySlice`/`slice`, `tuple`/`struct`, `[…]`/
  `array(…)`). Live-verified both paths with hand-computed oracles: denorm
  `*1..`=12, `*0..`=17 (LAX 5, SFO/JFK/ORD/ATL 3); standard 3-cycle fixture
  `*1..`=3, `*0..`=6 (then reverted). Corpus: 2 renamed entries, 4 old `.err`
  goldens removed, 4 regenerated + 4 churned (628 + optional self-ref). Full
  suite (2354) + ratchet green.

- 2026-08-04: **Correctness — denorm/coupled single-hop undirected OPTIONAL
  spurious NULL row** (branch `fix/583-denorm-undirected-optional-null`,
  PR #1029, denorm stage of #583; standard/poly/composite stay OPEN). An
  undirected single-hop `MATCH (a) OPTIONAL MATCH (a)-[:R]-(b)` over a
  fully-denormalized (or coupled, e.g. zeek) edge table was split by
  `BidirectionalUnion` into two per-direction branches, each independently
  `LEFT JOIN`ing the `__denorm_scan_a` anchor CTE and NULL-extending blind to
  the other. An anchor matching in only ONE physical role got a spurious
  `(anchor, NULL)` row from the non-matching branch — silent wrong results
  (ground-rule-1). Live: denorm 18 rows → 16; zeek 12 → 10; `count(b)` was
  Code 53 (arms projected different column counts). Fix mirrors the #617
  doubled-edge VLP strategy for the single hop: a new analyzer pre-pass
  (`normalize_undirected_denorm_single_hop_optional_rels`) keeps the hop as ONE
  `was_undirected` GraphRel instead of splitting, and the render targets a
  doubled-edge subquery (every physical edge in both orientations, role columns
  swapped) under the existing single anchor LEFT JOIN — so NULL-extension
  happens once, only for genuinely zero-neighbor anchors. Passthrough columns
  are sourced from the relationship schema's `all_valid_physical_columns()` so
  the edge-identity column (`edge_id`, which `count(r)` lowers to and which is
  NOT necessarily in `property_mappings`) is always projected — otherwise
  `count(r)` referenced an unprojected column (Code 47). **Scoped denorm/coupled
  only**: standard/polymorphic still two-arm split (unchanged) — a loud guard
  there would regress standard `count(b)`, which SQL's NULL-skipping
  `count(col)` renders accidentally correct today; composite excluded
  (single-column-id requirement keeps gate and render helper in lockstep);
  fk-edge (distinct from/to labels) prunes to a single branch and never had the
  bug; #583 stays OPEN for the excluded layouts. Chained-optional patterns
  defer to the #589 loud guard (the pre-pass skips when
  `has_chained_optional_nested_undirected_edge` holds, so it can't silently
  disarm #589 by normalizing the inner hop's direction away). **Two adversarial
  review rounds (worktree-isolated)**: round 1 caught the `count(r)` Code-47
  regression (doubled-edge dropped the unmapped edge-id column — masked because
  corpus goldens render without executing); round 2 confirmed the fix live
  (built a full-column table, executed `count(r)` and `RETURN r.flight_id`,
  both correct) and confirmed all chained shapes back to #589-loud. If the
  doubled-edge subquery cannot be built for a rel the analyzer marked
  `was_undirected`, the render fails LOUD rather than silently reverting to a
  single-direction join. 3 coupled-schema goldens rewritten to lock the new
  single-doubled-edge shape (node-grain wrap + determinism preserved); a render
  test asserts the unmapped edge-id column is projected in both arms; 4 corpus
  regression entries added. fmt/clippy/1700 lib + 592 integration/ratchet/
  corpus_sweep all green; differential sweep shows control queries
  byte-identical to main.

- 2026-08-04: **Correctness (ground-rule-1) — pattern_union node-property JSON key mismatch returned empty strings** (branch `fix/1024-pattern-union-json-key`, closes #1024 facet 1). On the fully-unlabeled `pattern_union` path (`MATCH (a)-[r]->(b) RETURN a.name`), node props are packed into `start_properties`/`end_properties` JSON blobs. The blobs used bare column expressions, so ClickHouse re-qualified the SECOND blob's keys on a User→User self-join (`to_node.full_name`), and the single-property extractor's bare-DB-column lookup missed → empty strings (silent-wrong). A bare `AS <col>` collides (Code 179 MULTIPLE_EXPRESSIONS_FOR_ALIAS on the self-join). Fix (3 sites): (1) `cte_extraction.rs` keys each blob column `AS _s_<db_col>`/`_e_<db_col>` — a role-unique SLOT prefix applied by the OUTPUT slot (swap-aware: the undirected reverse branch routes to-role cols into `start_properties` and keeps `_s_`); (2) `select_builder.rs` extractor asks the `_s_`/`_e_` prefixed key, gated on `has_pattern_combinations` (VLP-multitype path unchanged — separate producer, bare keys); (3) `result_transformer.rs` whole-node cleaner strips `_s_`/`_e_` BEFORE the `.`-qualifier split (byte-identical to prior behavior for unprefixed keys). Live-verified on ClickHouse 25.8: directed `a.name`=3×Alice, undirected adds reversed FOLLOWS b→a=Bob with Post-reverse branches correctly empty (no `name`), `a.user_id`/`id(a)`/`WHERE a.name=…`/dotted-col `a.ip` all correct, standalone `(a:User)` scan unaffected. 28 goldens regenerated + eyeballed (pattern_union + denorm_selfloop_multitype). Regression test `pattern_union_node_property_uses_slot_prefixed_json_keys_1024` fail-when-reverted on BOTH the extractor prefix and the swap slot-prefix. Adversarial review: fix correct + strict improvement, no HIGH holes; surfaced two PRE-EXISTING (baseline-identical) residuals — #1027 (undirected denorm self-loop cross-side prop → empty on reverse branches, filed) and a dotted-denorm whole-node strip quirk (addressed by the prefix-first ordering). Facets 2 (ORDER BY→Code 47) and 3 (polymorphic count no-FROM), plus a 4th sibling (end-side `b.name` on mixed-type unlabeled → `WHERE false`), remain separate follow-ups logged on #1024.

- 2026-08-04: **Correctness — self-loop constraint for closed unlabeled
  single-hop over pattern_union + loud guard on the closed unlabeled VLP**
  (branch `fix/987-unlabeled-closed-self-loop`, PR #1025, closes the last
  silent-wrong facet of #987). A fully-unlabeled closed single-hop
  `MATCH (a)-[r]->(a)` (same variable both endpoints, no node label, no rel
  type) fans out to a `pattern_union_{alias}` CTE (UNION ALL over every edge
  type) and NEVER applied the self-loop constraint → counted ALL edges
  (standard 26, fk_edge undirected 16) where 0 is correct. Same silent
  over-count #983 fixed for the labeled/single-type path, but that injection
  lives after the `pattern_combinations` early-return in filter_builder and
  never ran for the fan-out. Fix: emit `start_id = end_id AND start_type =
  end_type` on the CTE, gated on `is_pattern_union_in_scope`. BOTH conjuncts
  load-bearing — `start_id = end_id` alone false-matches a cross-type id
  collision (proved live: User#1 authored Post#1, so an AUTHORED branch
  self-matches); `start_type = end_type` pins both endpoints to the same node
  type (necessarily true for a closed same-variable pattern). The scope gate is
  essential: polymorphic `count(*)` collapses the closed pattern to a bare
  `SELECT count(*)` with no FROM/no CTE (pre-existing #1024), where a
  CTE-column reference would be a loud Code 47 — the gate keeps the change
  strictly additive (poly `count(*)` byte-identical to main). **Adversarial
  review (worktree-isolated) APPROVE / not-a-blocker**, but caught that a
  fully-unlabeled VLP `(a)-[r*1..2]->(a)` collapses to this same single-hop
  pattern_union with `variable_length` hard-set to `None` (traversal.rs),
  dropping the multi-hop spec — so the self-loop filter would turn main's wrong
  `26` into a different wrong `0` (true cycle count 4, via the labeled
  recursive path). Fixed properly (not just the comment): a LOUD guard at the
  collapse site (traversal.rs, `rel.variable_length.is_some() &&
  shortest_path_mode.is_none() && left_conn == right_conn`) rejects the closed
  unlabeled VLP with an actionable message (label the pattern → recursive path).
  Scope held tight — only the CLOSED case is made loud; the OPEN unlabeled VLP
  collapse is equally pre-existing-wrong but left unchanged (tracked #1024);
  shortestPath and labeled/typed closed VLP untouched (→4). Live-verified
  across all 5 schema variations (standard/denorm/fk_edge/polymorphic/composite,
  including inserted real self-loops → correct membership, deleted after).
  Corpus: 4 self-loop goldens (directed/undirected/open-control/fk-cross-type) +
  1 `.err` golden (closed-unlabeled-VLP-fails-loud), both dialects. Filed
  orthogonal #1024 (pattern_union projection defects: blank node-property
  projection, ORDER BY Code 47, poly no-FROM collapse, open unlabeled VLP
  collapse). fmt/clippy/2328 tests/ratchet/corpus_sweep all green.

- 2026-08-04: **Correctness — carry role-independent non-node WITH projections
  into denorm-union branches** (branch `fix/1021-denorm-with-sibling-projection`,
  PR #1022 `6a471c77`, closes #1021). On a denormalized schema, a WITH clause
  projecting a node expands into a UNION of role branches (origin/dest), each
  projecting only the node's own denorm columns; a sibling non-node projection
  (`['x'] AS xs`, `5 AS n`) was dropped from every branch → the outer `<cte>.xs`
  reference was unresolved (Code 47). Root cause: `apply_with_items_projection`'s
  `is_denorm_union` branch (with_to_cte) discards the rendered `select_items`
  (which contain the sibling) in favour of the per-branch node SELECTs. Fix:
  append each ROLE-INDEPENDENT sibling to every branch, gated by
  `is_role_independent_carryable` — a POSITIVE allowlist, EXHAUSTIVE over
  `RenderExpr` (no `_` catch-all): carry only literals/params/pure-combinators
  thereof, with NO column/alias ref, NO aggregate, NO correlated
  subquery/pattern-count. A role-DEPENDENT scalar (`toUpper(a.code)`), a
  `PatternCount` (`size((a)-...)`), or a `count(*)` aggregate is NOT copied — one
  rendered form binds one role's column / correlates to the outer node and would
  be silent-wrong (or dangling) in the other branch; it stays dropped → LOUD
  (ground rule 1). Adversarial review caught that the first cut's
  `!references_alias(...)` blacklist was non-exhaustive (missed
  `PatternCount`/`ExistsSubquery`/`CteEntityRef`) → replaced with the positive
  allowlist, which the review confirmed needs no re-review (strictly more
  conservative). Live-verified: literals/scalars carried, node/aggregate/pattern
  siblings stay loud. Golden `denorm_with_carries_role_independent_sibling_
  projection_1021` (+ PatternCount + aggregate assertions). Note: the issue's
  `denormalized_flights.yaml` fixture has a separate broken column mapping
  (`OriginCityName`). Full suite green.

- 2026-08-04: **Correctness — resolve reduce()/map/list outer-column refs across a
  WITH barrier** (branch `fix/1018-reduce-outer-col-across-with-barrier`, PR
  #1019 `de8529cb`, closes #1018). A `reduce()` (or map/array literal) whose
  init/list/body referenced an outer node column across a WITH barrier kept the
  pre-barrier alias (`u.user_id` not the CTE column `u_xs.p1_u_user_id`) → Code
  47. Two hand-rolled walkers both dropped `ReduceExpr` (#929/#946
  non-exhaustive-walker bug class): (1) `remap_property_access_for_cte`
  (with_to_cte, the column remap) had an `other => other` catch-all silently
  skipping `ReduceExpr`/`MapLiteral`/`ArraySubscript`/`ArraySlicing`/`InSubquery`
  — added descent arms mirroring the already-exhaustive sibling collector
  `collect_property_accesses` (#529/#640); the wrapper arms are load-bearing (a
  reduce NESTED in a map/array literal needs them to be reached, verified broken
  on main). (2) `variable_scope::rewrite_render_expr` (alias/scope resolution)
  lumped `ReduceExpr` in its leaf/no-op group — moved it out with a
  binder-SHIELDED descent (`rewrite_render_expr_shielded`): outer-scope init/list
  resolve normally, the body shields the lambda `accumulator`/`variable` so a
  binder shadowing a WITH var isn't corrupted into a CTE column (#949; nested
  reduces re-shield their own binders). Once the ref is correct the CTE
  projection-carry exports the column automatically → the whole-node-carry form
  is fixed too with no separate change (prior recon wrongly predicted a 3rd
  independent gap). Live-verified: init ref, body ref, whole-node carry,
  reduce-in-map-literal, binder-shadow, nested-reduce outer-binder — all correct.
  Golden `reduce_referencing_outer_column_across_with_barrier_1018`. Adversarial
  review APPROVE 0-defect (found 1 orthogonal pre-existing: denorm WITH-CTE
  doesn't project a non-node literal-list column → filed). Full suite green.

- 2026-08-03: **Correctness — short-circuit `reduce()` over a WITH-bound empty
  list** (branch `fix/957-reduce-with-bound-empty-list`, PR #1016 `5b7521e6`,
  closes #957). Follow-up to #955 (which only caught an INLINE `[]` at the reduce
  site). `WITH [] AS xs … reduce(…, y IN xs | …)` projects an untyped
  `Array(Nothing)` column, and the reduce sees `xs` as a column REFERENCE (not a
  `List` literal), so #955 didn't fire → `arrayFold(…, u_xs.xs, …)` → live Code
  53 TYPE_MISMATCH (CH can't fold `Array(Nothing)`; CAST doesn't help —
  verified). Fold over empty = init, so a plan-level pre-pass in
  `render_plan_to_sql` (after `flatten_all_ctes`) collects CTE columns projected
  as empty `[]` and rewrites reduces over them to the inline-`[]` form → the
  existing #955 render-site short-circuit applies the correct dialect init cast
  (pre-pass carries NO dialect SQL, Rule #7). Covers SELECT / filters / GROUP BY
  / HAVING / ORDER BY / CTE bodies / UNION branches. SCOPE-SAFE (2 silent-wrongs
  caught by adversarial review): a name is treated as statically-empty only if
  projected `[]` EVERYWHERE — a WITH rebind (`WITH [] AS xs WITH [1,2,3] AS xs`)
  or a cross-UNION-arm same-name non-empty binding disqualifies it, so it folds
  normally (correct) rather than wrongly short-circuiting to init; the rare
  empty-but-shadowed case falls back to a still-LOUD Code 53, never silent-wrong.
  Live-verified (empty→7, rebind→13, non-empty→13, string→'seed', ORDER BY,
  nested-reduce init). Golden + 2-round review APPROVE. Residual pre-existing
  loud gap: reduce init referencing an outer column across a WITH barrier (Code
  47, untouched non-empty path identical). Full suite green.

- 2026-08-03: **Correctness (ground-rule-1) — extend composite crossed-pairing
  loud guard to the Traditional strategy** (branch
  `fix/1010-traditional-composite-misorder-guard`, PR #1013 `4e05753b`, closes
  #1010). #672 part 1 (#1009) guarded the composite `FkEdgeJoin` branches against
  a same-name-set/different-order positional zip (`add_identifier_condition`
  crosses `region = forum_id AND forum_id = region` → silent-wrong). The same
  crossing was reachable, unguarded, through the `Traditional` strategy (separate
  edge table — the common shape), which zips node_id columns against edge
  from/to_id columns the same way. Fix: call the guard at both Traditional
  composite pairings; rename `guard_composite_fk_pairing` →
  `guard_composite_positional_pairing` (strategy-neutral) and reword its message
  (`#672/#1010`). No-op unchanged for single-column ids, same-order pairings
  (incl. real schemas like `cs_composite_id` LIVES_IN/AUTHORED whose edge
  `from_id` equals the node_id in the same order — live-verified no false-fire),
  and the undetectable different-NAME cross-table case; `MixedAccess` (single-col
  join_col → length mismatch) and `EdgeToEdge`/`SingleTableScan`/`CoupledSameRow`
  (single-column `add_condition`) are untouched. New fixture
  `composite_traditional_misordered.yaml` + golden
  `composite_traditional_misordered_same_nameset_fails_loud_1010` (both
  directions fail loud + correct different-name Traditional renders) + corpus
  `.err` goldens (both dialects); existing #672 `.err` goldens reworded to the
  strategy-neutral message (message-only). Adversarial review APPROVE 0-defect.
  Full suite green; fmt/clippy/ratchet clean.

- 2026-08-03: **Correctness (ground-rule-1) — loud guard for crossed composite
  FK-edge column pairing** (branch `fix/672-composite-fk-misorder-loud-guard`,
  PR #1009 `b8b47cf1`, closes #672). A composite FK-edge join zips the FK columns
  with the target `node_id` columns POSITIONALLY (`add_identifier_condition`).
  When the FK and `node_id` column-name vectors are the SAME SET of names in a
  DIFFERENT order (e.g. FK `[forum_id, region]` vs `node_id [region, forum_id]`),
  the zip pairs each column with a different-named column from the same set
  (`region = forum_id AND forum_id = region`) → silently wrong rows. New
  `guard_composite_fk_pairing()` at both composite `FkEdgeJoin` branches
  (Left/self-ref, Right) fails loud (`UnsupportedPattern`, naming the crossed
  columns + remedy) for exactly that case, and is a byte-identical no-op for
  single-column FK-edges, same-order pairings, and the undetectable
  different-NAME cross-table case (which still renders — fixed in part 2 / #696).
  Axis-dispatch clean (pure column-name-vector comparison, no schema-flag
  branching; ratchet unchanged). Two fixtures exercise BOTH branches:
  `composite_fk_edge_misordered.yaml` (FK on from_node → Right) and
  `composite_fk_edge_misordered_left.yaml` (FK on to_node → Left); golden
  `composite_fk_edge_misordered_same_nameset_fails_loud_672` asserts the branch
  label per case + that the correct different-name fixture still renders; 4 guard
  unit tests + corpus `.err` goldens (both dialects, both directions). Completes
  #672 (part 2 was #696); the same crossing through the `Traditional` strategy
  (separate edge table) is a tracked follow-up (#1010). Full suite green;
  fmt/clippy/ratchet clean.

- 2026-08-03: **Correctness — mixed-access VLP end-node filter deferred to the
  wrapper, not applied per-hop** (branch `fix/1003-mixed-vlp-end-filter-per-hop`,
  PR #1005, closes #1003). On the mixed-access VLP strategy, an end-node `WHERE`
  was injected into the base AND every recursive inner arm of the recursive CTE
  (`generate_mixed_base_case`/`generate_mixed_recursive_case`), constraining the
  endpoint at EVERY hop (an intermediate node on any longer path) instead of only
  the terminal endpoint — silently dropping valid paths (`MATCH (a:Person)-[:
  REPORTS_TO*2..3]->(b:Person) WHERE b.name='Alice' RETURN a.name` returned 0 rows
  where {Alice, Bob} is correct; range forms silently UNDERcounted). Found while
  live-verifying #934; filed separately, not conflated. Root cause: the two mixed
  generators were the ONLY VLP arms injecting the end filter unconditionally; every
  other generator already consults the #607 gate `end_filter_in_base_recursive_case
  ()`, which returns false for a multi-hop mixed VLP so the terminal predicate is
  applied ONLY in the outer `vlp_* AS (SELECT * FROM ..._inner WHERE end_name = ...
  AND hop_count >= min)` wrapper (which already exists and carries it). Fix: gate
  both mixed injection sites on that same helper — reuses existing #607 machinery,
  no new predicate. Mixed-only (fully-denorm uses DenormalizedCteStrategy,
  wrapper-only already; single-hop `*1..1` is a flat self-join, never reaches these
  generators). Start filters untouched (start fixed across recursion). Live-verified
  on both mixed schemas across `*2..3`/`*1..3`/`*1..2`/`*0..2`, all matching hand
  oracles (fixes the reported silent-drop AND several silent-undercounts).
  **Adversarial review APPROVE, zero defects** (structural complementarity
  `needs_inner_cte` ⟺ `!end_filter_in_base_recursive_case` proven so no shape loses
  its filter; combined start+end, rel-filter, 25-query differential sweep all clean;
  #934 own-table resolution intact in the wrapper). Review flagged 3 pre-existing
  Code-47 bugs (identical on main, NOT regressions) — filed #1006 (flat `*1..1`
  `t1.name` projection) and #1007 (exact-bound `*N..N` outer-join + zero-hop
  start-denorm `*0..N`). lib 1691 + integration 586 + corpus + ratchet + clippy +
  fmt green; new `mixed_vlp_end_filter_deferred_to_wrapper_not_per_hop_1003` test +
  updated #934 test + 2 corpus entries. Ratchet clean.

- 2026-08-03: **Correctness — mixed-access VLP resolves a denorm endpoint's
  non-id WHERE against its own table (Code 47 fixed, both arms)** (branch
  `fix/934-mixed-vlp-denorm-start-non-id-where`, PR #1002, closes #934). On the
  mixed-access VLP strategy, a `WHERE` on a DENORMALIZED endpoint's NON-id
  property was blindly rewritten to the edge alias (`start_node.<col>`/`end_node.
  <col>` -> `rel.<col>`) for a column that lives on the node's OWN table, not the
  edge → ClickHouse Code 47 (e.g. `MATCH (a:Person)-[:REPORTS_TO*2..3]->(b:Person)
  WHERE a.name='Alice'` → `rel.name` which the `reports` edge lacks). Pre-existing;
  the id-property WHERE (`a.pid` -> `rel.mgr_id`) was correct and unaffected. The
  `*_own` own-table LEFT JOIN #908 already emits (`SELECT pid, any(name) ... GROUP
  BY pid`) is where the non-id columns resolve — but only the PROJECTION path used
  it. New `rewrite_denorm_endpoint_filter` does an ordered rewrite: pin each id
  column (`relationship_from/to_column`) to `rel.`, then route remaining non-id
  `*_node.` to `*_own.`, mirroring `mixed_denorm_endpoint_property_items`'s
  id-vs-non-id branch. Applied to the base AND recursive arms (the recursive arm
  was the round-1 review's Defect 1: an end-denorm `*n..m` m>=2 still emitted
  `rel.name` on the UNION arm → Code 47). Hardened two ways from review:
  `replace_column_token` is word-boundary-aware (an id column `mgr_id` must not
  over-match a non-id `mgr_id_extra`), and both steps run only OUTSIDE
  single-quoted literals (`rewrite_outside_string_literals`, `''`-escape aware) so
  a value literal containing the prefix text isn't corrupted. Added committed
  fixture `schemas/test/foreign_selfloop_end.yaml` (to-role embedded) to exercise
  the end-denorm mixed arm. Live-verified: `WHERE a.name='Alice'` now executes
  (was Code 47) and returns `{Alice, Carol}` matching a hand oracle over the
  3-cycle. **Adversarial review: 2 rounds — round 1 CHANGES NEEDED (3 defects:
  recursive-arm Code 47, prefix-collision, literal corruption), all fixed; round 2
  APPROVE, zero new defects** (differential sweep byte-identical except intended
  moves; live results correct; boundary/literal/collision all confirmed). Scoped
  strictly to the Code-47 column RESOLUTION. A SEPARATE pre-existing bug surfaced
  while verifying live — the mixed-VLP end-node WHERE is applied at every hop
  inside the CTE, not just the terminal endpoint (silent-wrong, drops valid paths;
  reproduces on standard-end too) — filed as **#1003**, deliberately NOT conflated.
  lib 1691 + integration 583 + corpus + ratchet + clippy + fmt green; 2 unit + 2
  golden tests. Ratchet clean (no axis-branch).

- 2026-08-03: **Correctness — scalar `exists(v.prop)` lowers to `IS NOT NULL`**
  (branch `fix/995b-scalar-exists-is-not-null`, PR #1000). The Cypher
  property-existence FUNCTION `exists(v.prop)` (semantically `v.prop IS NOT NULL`,
  distinct from the `EXISTS { pattern }` subquery) passed through UNMAPPED: Path A
  (`to_sql_query.rs`) emitted the invalid literal `exists(u.full_name)` → ClickHouse
  Code 46; Path C (`cte_extraction.rs`, VLP/pattern-comp) emitted `WHERE false` →
  SILENTLY dropped every row (ground-rule-1). Fixed at the single canonical
  AST→LogicalExpr conversion site (`query_planner/logical_expr/ast_conversion.rs`,
  `FunctionCallExp` `TryFrom`): lower `exists(<PropertyAccess>)` to the existing
  `combinators::is_not_null()` — covers BOTH render paths at the source,
  dialect-agnostic (pre-dialect-pinning; `IS NOT NULL` is standard SQL). Gated
  STRICTLY to a single `PropertyAccess` arg — every other shape (0/2+ args, bare
  var, computed expr, the Databricks HOF `exists(array, lambda)` 2-arg form) stays
  a `ScalarFnCall` on the unmapped-function path, no guessing. No registry/HOF
  collision (Cypher list predicates are any/all/none → `arrayExists`; there is no
  scalar `exists`). Property mapping preserved (inner PropertyAccess survives → the
  analyzer still maps `u.name → u.full_name`). Adversarial review APPROVE (5 attack
  vectors, zero findings). Tests: `scalar_exists_property_lowers_to_is_not_null` +
  `scalar_exists_non_property_arg_is_not_lowered`; corpus `test_995b_*` (6 goldens).
  Fail-when-reverted confirmed; 1689 lib + 580 int + corpus 0-churn + ratchet
  net-zero. KNOWN RESIDUAL (out of scope): Path C renders `WHERE false` for ANY
  unsupported scalar predicate (e.g. `exists(f.age+1)`) — a separate broad
  Path-C-silently-drops-unsupported-predicates issue, not introduced here.

- 2026-08-03: **Correctness — closed single-hop preserves an inline node-property
  map on the start node** (branch `fix/995-closed-single-hop-inline-node-property`,
  PR #999, closes #995). A CLOSED single hop with an inline node-property map on the
  START node — `MATCH (a:TestUser {name:'Alice'})-[:TEST_FOLLOWS]->(a) RETURN
  a.user_id` — silently DROPPED the `{name:'Alice'}` filter, returning ALL
  self-loops instead of just Alice's (ground-rule-1 silent-wrong; filed from the
  #987 facet-1 review). Root cause is in the PLANNER TRAVERSAL, not the recent
  closed-hop JOIN collapse: a closed hop names the same alias `a` at both endpoints,
  and the "not-connected" branch of `traverse_connected_pattern_with_mode` registers
  `a`'s `TableCtx` twice — the second (end-node) `register_node_in_context` did a
  blind `HashMap::insert` of a fresh empty-prop `TableCtx` OVER the first, discarding
  the start node's inline map BEFORE `convert_properties_to_operator_application`
  could lower it to an `a.name = 'Alice'` equality. Empirically last-write-wins: the
  map on the start node was dropped, the same map on the end node survived. The
  WHERE-clause form and the OPEN hop `(a)->(b)` were always correct — WHERE
  predicates aren't keyed to node registration, and open endpoints have distinct
  aliases. Fix: the end-node registration now APPENDS to the existing ctx when the
  alias is already present, a verbatim mirror of the sibling "start already in ctx"
  branch (whose identical end-node guard already preserves multi-pattern filters like
  `(p1 {id:$a}), (p2 {id:$b}), path=shortestPath(...)`); the open case stays a plain
  register — byte-identical to before. This converges the inline-map and WHERE
  collection paths for the closed hop, removing a latent "one placement works, the
  other silently drops" divergence. **Live oracle-verified** (Alice `1→1` + Bob
  `2→2` self-loops inserted, then table restored): fixed query returns only Alice;
  the unfiltered closed hop still returns both — the fix is selective, not
  over-filtering. **Adversarial review APPROVE, zero defects** (all placements
  reproduced; label-clobber guarded by `end_node_label.is_some()`; same-prop double
  is idempotent; dropped `is_explicitly_named` inconsequential for the same-variable
  closed hop — `RETURN *` alias set byte-identical to main; guard proven
  closed-hop-only in this branch; 24-query fix-vs-main differential = exactly 6
  intended hunks, rest byte-identical). New golden
  `closed_single_hop_inline_node_property_preserved_995` (start/end/both/open × 2
  dialects) + 3 corpus entries; lib 1689 + integration 581 + corpus + ratchet +
  clippy + fmt green. Ratchet clean (routes through existing `PlanCtx` APIs, no
  axis-branch). Standard schema, bounded silent-wrong.

- 2026-08-03: **Correctness — self-ref FK-edge closed single-hop emits the
  self-loop constraint** (branch `fix/987-fk-edge-selfloop`, PR #997, refs #987
  FK-edge facet). A self-referencing FK-edge closed single-hop
  `(a)-[:PARENT]->(a)` (the "edge" IS the node table — FK columns on the node row)
  was broken two ways: the count(*) form (SingleTableScan strategy) silently
  counted ALL rows (live: 5 where 1 correct), and the property form (FkEdgeJoin
  strategy) had a duplicate alias → Code 179. The two forms take DIFFERENT analyzer
  strategies, so each got its own fix. Self-loop = "node is its own parent" =
  `fk_cols == node_id_cols`. Both analyzer-side, both composite-safe via a new
  `helpers::self_loop_filter` (per-column AND, never a bare `format!`): FkEdgeJoin
  `(false, false)` arm emits ONE FROM-marker with the self-loop as `pre_filter`
  (promoted to WHERE); SingleTableScan arm ANDs the self-loop into the edge scan's
  pre_filter (survives count(*) elision). Live-verified on both single-id
  (`a.parent_id = a.object_id`) and composite (`a.parent_region = a.region AND
  a.parent_id = a.object_id`) fixtures: count → 1, property → the self-parent's
  name, both = oracle. No double-add with denorm (denorm closed self-hops use the
  render-side #983 filter and are structurally not FK-edges —
  `is_self_referencing_fk_edge()` requires no node_properties). OPEN self-ref +
  non-self-ref FK untouched. Rule #7: routes through `is_self_referencing_fk_edge()`
  (ratchet clean). **Adversarial review APPROVE, zero defects** (both bugs confirmed
  on main; composite pairing positionally correct; 32-query differential sweep
  byte-identical except the intended family; denorm structurally isolated). 1689
  lib + 580 integration + corpus + ratchet + clippy + fmt green; no golden churn.
  **This completes the silent-wrong facets of #987**; only the unlabeled
  `(a)-[r]->(a)` facet (pattern_combinations early-return) remains.

- 2026-08-03: **Correctness — closed single-hop property form binds the node
  once (Code 179 fixed)** (branch `fix/987-facet1-dup-alias`, PR #994, refs #987
  facet 1). A closed single-hop `(a)-[:R]->(a)` in PROPERTY-projection form bound
  `a` to BOTH the start-node scan (FROM marker) and a separate end-node JOIN with
  the SAME alias → ClickHouse Code 179 (MULTIPLE_EXPRESSIONS_FOR_ALIAS). Live:
  `MATCH (a:TestUser)-[:TEST_FOLLOWS]->(a) RETURN a.name` errored 179 on main.
  Root cause in the ANALYZER (`generate_pattern_joins`, `JoinStrategy::Traditional`
  `(false, false)` arm): it emits a FROM marker for the left node plus a
  `right_node_join()` for the right node, both with the same alias when
  `left_connection == right_connection`. Fix: detect the closed hop
  (`t.left_alias == t.right_alias`, non-VLP) and fold BOTH endpoint equalities onto
  the edge join (`edge.from = a.id AND edge.to = a.id`) instead of the duplicate
  node scan — binds `a` once, self-contained (implies `edge.from = edge.to`).
  Live-verified: returns exactly the self-follower's name (= oracle). A closed hop
  can only hit `(false, false)` or `(true, true)`; the latter already emits just
  `edge_join(true, true)`, so only `(false, false)` changed. Covers all directions
  + multi-prop + named-rel + `*1`/`*1..1`; OPEN/denorm/FK-edge/closed-VLP unchanged.
  **Bonus:** the OPTIONAL closed hop was ALSO Code-179 on main and is repaired here
  (fold into LEFT JOIN ON, optional semantics intact). Corpus golden
  `test_self_loop_membership` was locking the Code-179-broken SQL (`ds_groups AS g`
  twice) → regenerated to single-scan, now executes. **Adversarial review APPROVE,
  zero defects** (isolated `CARGO_TARGET_DIR` builds; byte-identical across 4
  schemas × ~50 non-closed queries; only intended closed-hop diffs; ratchet clean;
  zero unintended golden churn). 1689 lib + 579 integration + corpus + ratchet +
  clippy + fmt green. Remaining #987 facets: FK-edge self-ref (different
  `node_id == fk_col` test) + unlabeled `(a)-[r]->(a)` (pattern_combinations
  early-return). Filed #995 (pre-existing: inline node-property filter on a closed
  hop silently dropped).

- 2026-08-03: **Correctness — denorm closed single-hop now emits the self-loop
  constraint** (branch `fix/987-denorm-self-loop`, PR #992, refs #987 facet 2).
  #983 fixed the STANDARD closed single-hop `(a)-[:R]->(a)` self-loop-constraint
  drop (a bare `count(*)` elides the node joins that implicitly enforced
  `from == to`) but excluded denormalized schemas out of caution. A denorm closed
  single-hop `(a:Airport)-[:FLIGHT]->(a)` therefore still bare-counted ALL edges
  instead of just self-loops (`Origin == Dest`) — silent over-count (live: 10
  flights returned where only 1 is a self-loop). For a denorm edge the endpoint
  columns (`from_id`/`to_id` = `Origin`/`Dest`) live on the single edge=node scan,
  so `<alias>.from_id = <alias>.to_id` is exactly the self-loop constraint —
  structurally identical to the standard case #983 already handles. Fix removes
  the two `!is_node_denormalized` conjuncts from #983's gate. Renders
  `WHERE t1.Origin = t1.Dest` → live returns 1; property form + anchor-WHERE
  (`(t1.OriginState = 'GA' AND t1.Origin = t1.Dest)`, live GA=1/CA=0) both
  AND-combine via the normal predicate flow. FK-edge stays EXCLUDED (its "edge" is
  a node table whose endpoint is a FK column → `node_id == fk_col`, a different
  test, separate #987 facet); OPTIONAL and VLP paths untouched; standard/composite
  #983 byte-identical. **Adversarial review APPROVE, zero findings** (isolated
  `CARGO_TARGET_DIR` builds; confirmed 10→1 vs hand oracle; `from_id`/`to_id` are
  the identity columns across every denorm fixture; all controls byte-identical;
  ratchet clean — removes predicate calls, no baseline bump; zero `UPDATE_GOLDEN`
  churn). 1689 lib + 578 integration + corpus + ratchet + clippy + fmt green.
  Remaining #987 facets: property-form duplicate-alias Code 179 (join-builder);
  FK-edge / OPTIONAL / unlabeled closed single-hop self-loop.

- 2026-08-03: **Correctness — composite-key OPTIONAL VLP now fails loud instead
  of silently mismatching** (branch `fix/979`, PR #990, closes #979). An OPTIONAL
  variable-length path anchored on a node with a COMPOSITE node id silently
  returned wrong counts. The recursive VLP CTE emits its `start_id`/`end_id` as a
  pipe-joined `concat(toString(a.c1), '|', toString(a.c2))` composite key, but the
  anchor `LEFT JOIN` in the optional-VLP join builder (`inference.rs`) keyed off
  only the FIRST id column (`a.region = vt0.start_id`) — a single column that can
  never equal the `concat(...)` composite — so the LEFT JOIN matched nothing and
  every anchor was NULL-extended. Live-proven on composite tree data: a node with
  two ancestor paths reported `count(*) = 1` instead of 2 (oracle a=2/b=2, main
  1/1); a manually composite-keyed join matched the oracle exactly. Added a loud
  `AnalyzerError::UnsupportedPattern` gated on `anchor_schema.node_id.id.is_composite()`
  (a schema-catalog `Identifier` API, Rule #7-clean). Both closed
  (`(a)-[*..]->(a)`) and non-closed (`(a)-[*..]->(b)`) shapes, plus the reversed /
  undirected forms and the anchor-at-end path, all route through this single block
  → one guard covers them (surviving-silent-wrong check: every written form now
  errors). Composite-id VLP endpoints stay loud rather than silently wrong
  (#604/#623/#625/#627, ground rule 1); this is the OPTIONAL-VLP facet.
  **Unaffected (still render):** non-optional composite closed VLP (keys off the
  CTE's own `t.start_id = t.end_id`, no anchor table), non-optional composite
  non-closed VLP, single-hop composite OPTIONAL (a plain relationship), and
  single-column optional VLP on any schema (byte-identical to main).
  **Adversarial review APPROVE:** built two clean binaries in isolated target
  dirs, confirmed the undercount on main, verified no false-loud and no surviving
  silent-wrong, ratchet-clean, zero `UPDATE_GOLDEN` churn. One MINOR message
  over-promise ("executes correctly" for the closed non-optional workaround, which
  has a separate pre-existing loud Code 215) fixed in-PR. 1689 lib + 577
  integration + corpus + ratchet + clippy + fmt green. Facet of the #989
  `VlpEndpointResolution` epic (folded there as a completed row).

- 2026-08-03: **Correctness — closed single-hop relationship now emits the
  self-loop constraint** (branch `fix/983-closed-single-hop-self-loop-constraint`,
  PR #986, closes #983). A closed single-hop `(a)-[:R]->(a)` (and `*1`/`*1..1`,
  which is stripped to a plain relationship for single-type edges) matches only
  SELF-LOOP edges (`from_id == to_id`) but silently counted ALL edges — the
  constraint survived only IMPLICITLY through the two node-join ON clauses, and a
  bare `count(*)` elides those (unreferenced) node joins → `FROM <edge> AS t1`
  with no constraint. Live: 6 → 0 (no self-loops), self-loop present → 1. The
  `extract_filters` GraphRel arm now computes the self-loop equality via
  `Identifier::to_sql_equality` (composite-safe per-column AND, proper quoting)
  and INJECTS it into the normal `all_predicates` flow — NOT an early return — so
  anchor WHERE + schema filters + OPTIONAL null-safe filters are preserved.
  Scoped: STANDARD separate-edge-table + NON-optional only (denorm/FK-edge gated
  out — their edge shares a table with a node; OPTIONAL excluded — a self-loop
  WHERE would drop null-extended rows). OPEN `(a)->(b)` untouched; closed `*2..2`
  keeps its CTE `start_id = end_id` (#625). **Adversarial review (2 rounds):**
  round 1 caught a schema-filter drop (early-return bypass), an OPTIONAL-
  semantics violation, AND a composite-key invalid-SQL CRITICAL (`t1.from_a,
  from_b = t1.to_a, to_b` — the bare `format!` used Identifier's comma-joining
  Display); the restructure (inject-not-early-return + `!is_optional`) fixed the
  first two and `to_sql_equality` fixed the third; round 2 independently verified
  (17-query×2-dialect main-vs-branch diff = exactly the intended lines). 1689 lib
  + 576 integration + corpus + ratchet + clippy green; single-column output
  byte-identical; composite golden test load-bearing. Only golden churn: one
  additive `WHERE t0.member_id = t0.group_id` on `test_self_loop_membership`.
  **Filed #987** (follow-ups: property-form duplicate-alias Code 179 join-builder
  defect; denorm/FK-edge/OPTIONAL/unlabeled closed single-hop still drop the
  constraint). Filed from #980's review.

- 2026-08-03: **Correctness — denorm closed NON-optional VLP with lower bound
  >= 1 now renders (was a stale-premise false-loud)** (branch
  `fix/980-denorm-closed-nonoptional-vlp-stale-guard`, PR #984, closes #980;
  non-optional sibling of #978). The render-side `is_denorm_closed` guard
  (`filter_builder.rs`, #605/#625) rejected ALL denorm closed non-optional VLPs
  (`MATCH (a:Airport)-[:FLIGHT*..]->(a) RETURN count(*)`) on the premise the
  denorm CTE is node-unique and can't count cycles. STALE since #606/#710
  switched `DenormalizedCteStrategy` to EDGE-uniqueness for `min_hops >= 1`
  (`NOT has(vp.path_edges, edge_id)`), which counts cycles CORRECTLY — the guard
  was a false-loud. Narrowed to `effective_min_hops() == 0 && max_hops !=
  Some(0)` (mirror of the #978 optional-path fix; the sibling FK-edge guard's
  `closed_min_hops` binding is reused). Live-verified vs an independent
  edge-unique per-length oracle on rich cyclic data (2-cycle + 3-cycle +
  self-loop + parallel edges): `*1..`→21, `*2..2`→4, `*1..3`→11 all match;
  composite `edge_id` distinguishes parallel edges, self-loops counted, closed
  constraint `WHERE t.start_id = t.end_id` selects only cycles. `*0../*0..3`
  still fail loud (node-uniqueness drops cycles); `*0..0` renders (degenerate).
  Flipped the 2 frozen `test_605_denorm_closed_{exact,range}_vlp_fails_loud`
  goldens (both `*2..N`) from `.err` to rendered `.sql` (`test_980_*_renders_
  edge_unique`) + added a `*0..` loud entry. 1689 lib + 574 integration + corpus
  + ratchet + clippy green; load-bearing curated test. **Adversarial review
  APPROVE** (independent oracle verification; two NITs addressed — dialect-aware
  node-uniqueness assertion + direction-agnostic error arrow). Filed #983 (a
  pre-existing, orthogonal closed single-hop `*1..1`/`*1` drops-the-constraint
  bug, unchanged on main). **Completes the denorm-closed-VLP stale-premise
  family (#978 optional + #980 non-optional).**

- 2026-08-03: **Correctness — denorm closed OPTIONAL VLP with lower bound 0
  (traversable upper bound) now fails loud instead of silently undercounting**
  (branch `fix/978-denorm-closed-optional-vlp-loud-guard`, PR #981, closes
  #978). A closed self-ref OPTIONAL VLP on a DENORMALIZED schema with `*0..N`
  (N>=1) — `MATCH (a:Airport) OPTIONAL MATCH (a)-[:FLIGHT*0..N]->(a)` — silently
  undercounts: its zero-hop CTE uses node-uniqueness (`NOT has(vp.path_nodes,
  next)`, the zero-length base has no edge to seed edge-uniqueness), so cycles
  and self-loops are dropped and the count collapses to the zero-length self
  rows (live: a JFK self-loop that should count 2 → 1). The analyzer's
  optional-VLP join builder now returns `AnalyzerError::UnsupportedPattern`
  (fatal-by-contract) for denorm + closed (`left==right`) + `effective_min_hops
  == 0` + `max_hops != Some(0)` + non-shortestPath, via the schema-catalog
  dispatch API `graph_catalog::is_node_denormalized` (Rule #7). **Two
  live-verified exemptions:** (1) lower bound >= 1 uses EDGE-uniqueness (`NOT
  has(vp.path_edges, edge_id)`, #606/#710 — `DenormalizedCteStrategy::
  uses_edge_uniqueness` is true for min_hops>=1) and counts cycles CORRECTLY
  (`*1..` on JFK↔LAX+LAX→ORD→JFK → JFK=2/LAX=2/ORD=1, parallel-edge JFK=8), so
  it renders; (2) `*0..0` is the degenerate zero-length-only pattern (no edge
  traversable → node-uniqueness drops nothing → correct 1/node), rejecting it
  would be a false-loud with an unsatisfiable `*1..0` remedy. **Review saga:**
  the first cut rejected ALL lower bounds (mirroring the existing non-optional
  #605 guard's message); **adversarial review caught it as a CRITICAL false-loud
  and proved on live ClickHouse** that denorm closed `*1..` counts cycles
  correctly. Narrowed to `min_hops == 0`; a **re-review APPROVE'd** and flagged
  the `*0..0` MINOR (now also exempt). ROOT LESSON: the #605/#625 guards'
  "enforces node-uniqueness for ALL lower bounds" comment is stale (predates the
  #606/#710 edge-uniqueness switch) — a comment stating an invariant is not
  proof; render the CTE and live-execute against cyclic data. 1689 lib + 573
  integration + corpus + ratchet + clippy green; `*0..` corpus `.err` golden +
  load-bearing curated test. Filed #980 (the sibling non-optional #605 guard has
  the identical stale-premise false-loud). Immediate follow-up to #922 (filed
  from its review).

- 2026-08-03: **Correctness — closed OPTIONAL VLP now keeps its anchor `WHERE`
  and closed constraint** (branch `fix/922-closed-optional-vlp-anchor-where-closed-constraint`,
  PR #976, closes #922). `MATCH (a) WHERE a.name='X' OPTIONAL MATCH (a)-[:R*..]->(a)
  RETURN a.name, COUNT(*)` silently dropped **two** things → every anchor returned
  with an inflated path count instead of just the filtered anchor null-extended
  (live: Alice 9→1 acyclic, and on a cyclic graph the reviewer saw `WHERE a.name='Bob'`
  vanish entirely). Two independent silent-wrong defects (ground rule 1).
  **Defect 1 (anchor WHERE dropped):** the mandatory filter is a `LogicalPlan::Filter`
  on the anchor; `GraphJoinInference` (runs first) captures a `GraphRel` clone into
  the VLP LEFT JOIN's `graph_rel`, then `DuplicateScansRemoving` (runs after —
  the module doc's "step 3 / step 9" numbering is REVERSED vs actual invocation)
  elides the pattern's left endpoint scan to `Empty` because `a` is BOTH endpoints,
  taking the Filter with it; its `GraphJoins` arm only recurses into `.input`, not
  `joins[].graph_rel`, so the clone survives. **Fix:** the `extract_filters`
  `GraphJoins` arm recovers the anchor filter from the closed VLP join's own
  `graph_rel.left` and ANDs it into the outer WHERE (deduped by `RenderExpr`
  equality; gate mirrors the inference-side optional gate `is_optional ||
  optional_aliases.contains`). **Defect 2 (closed constraint missing):** the LEFT
  JOIN was only `ON anchor.id = vt0.start_id`, counting every path leaving the
  anchor; the non-optional `WHERE t.start_id = t.end_id` (#625) block is unreachable
  for OPTIONAL. **Fix:** append `AND anchor.id = vt0.end_id` to the JOIN ON (not a
  WHERE — a WHERE drops the NULL-extended anchor). `anchor_is_end` is always false
  for closed (its first conjunct is `left != right`) so `cte_id_col == "start_id"`,
  making the added `end_id` conjunct non-redundant. Regenerated the frozen corpus
  golden (line 819, both dialects). 1689 lib + 572 integration + corpus + ratchet +
  clippy green; both fixes proven load-bearing by neutering each. **Adversarial
  review APPROVE** (independent cyclic-graph repro; two non-blocking findings —
  two-closed-VLP double-add + gate-asymmetry NIT — both addressed). Immediate
  successor to #899 on the same closed-optional shape. Out of scope / pre-existing
  loud: denorm closed optional (fails loud, `MissingTableInfo`), composite-id
  closed optional (pre-existing single-vs-composite key mismatch). Adjacent VLP
  design-cycle work still open: ~~#643 (chained VLP endpoint alias)~~
  **[FIXED — PR #1092 `c2ecd692`, chained OPTIONAL VLP; forward/fan-out/undirected/
  denorm; reversed #840 form kept loud]**, #840 (shortestPath reverse-arm join
  drop), ~~#544 (required multi-VLP-in-one-scope)~~ **[IMPLEMENTED — PRs #1094
  `0ffc0fca` (fan-in projection) + #1095 `523811d2` (chained-forward). Required
  chained `(a)-[:R*1..2]->(b)-[:R*1..2]->(c)...` now renders N CTEs joined on the
  shared intermediate with cross-segment edge-uniqueness (`NOT hasAny(path_edges)`,
  Databricks `arrays_overlap`), verified vs acyclic+cyclic oracles both dialects.
  CONFINED to a plain single MATCH scope, directed, single-type, `*min>=1`. Still
  #544-loud (follow-up): UNION/WITH-scoped chains (need per-branch/per-WITH emit
  paths + per-scope authorization), undirected, multi-type/untyped, `*0..N`,
  path-variable-over-chain, reversed/fan-out/disjoint/cycle-back]**.

- 2026-08-03: **Feature — #629 PR2: DIRECTED multi-hop uncorrelated
  `size([x IN list WHERE (x)-[:R]->()-[:R]->()])`** (branch
  `feature/629-multihop`, references #629). PR1 shipped single-hop
  (start/target/undirected); this admits a **directed multi-hop chain led by the
  iteration variable**. **Key finding:** the render (`generate_list_comp_array_count`,
  `pattern_comprehension_sql.rs`) *already* builds a correct INNER-JOIN chain
  (`prev.to_id = curr.from_id`, direction-flipped) and position-derives the element
  column — verified empirically that leading-var directed chains render the exact
  right SQL in both dialects. So **no render change** was needed; the fix is purely
  the plan-time gate. **Gate** (`uncorrelated_list_pattern_is_render_safe`,
  `with_clause.rs`) is now **schema-aware** (takes `&GraphSchema` via
  `plan_ctx.schema()`), split into `is_single_hop_render_safe` (unchanged) +
  `is_multi_hop_render_safe`. The multi-hop arm admits only: iteration var at the
  LEADING endpoint (hop-0 start) and NOWHERE else; every hop directed
  (Outgoing/Incoming), non-var-length; every hop's rel_type resolves to EXACTLY ONE
  edge schema (anonymous `()` intermediate → ambiguous rel_type would let
  `find_edge_table_in_schema` silently pick the alphabetically-first table); adjacent
  junction node TYPES agree (hop[i] arrival == hop[i+1] departure, via schema
  from_node/to_node roles). **Empirically-confirmed silent-wrong shapes it rejects:**
  trailing var `()->()->( f)` (renders empty → literal 0), cycle `(f)->()->(f)`
  (drops the closing `=f` → over-count), middle var, type-mismatch junction
  `(f)-[:LIKED]->()-[:FOLLOWS]->()` (joins `post_id = follower_id`, unsound),
  undirected mid-chain, variable-length. **Load-bearing invariant** (unchanged): a
  render `None` becomes literal `"0"`, so the plan-time gate is the ONLY safe guard.
  Axis-dispatch: junction check uses schema-catalog node-type roles, NOT raw
  `is_denormalized`/table-name flags → ratchet net-zero. Verified full matrix both
  dialects; corpus entry `..._multihop_fails_loud` → `..._multihop_leading_renders`
  (`.sql`) + 5 new `.err` variants (trailing/cycle/middle/type_mismatch/
  undirected_mid); curated shape test extended (leading renders both dialects + 7
  loud shapes); full gate green; corpus 0-churn elsewhere. Not verifiable in-env (no
  live CH): bar = SQL shape + byte goldens.

- 2026-08-03: **Correctness — Float `reduce()` accumulator seed now casts to
  Float64 (was Code 53)** (branch `fix/971-reduce-float-seed-cast`, PR #973,
  closes #971; completes the reduce-init-cast family with #955). `reduce(n = 0.0,
  x IN [1.5,2.5] | n + x)` rendered `arrayFold(n, x -> n + x, [1.5,2.5], 0)` — the
  bare `0.0` seed renders as `0` (UInt8), can't unify with the Float64 lambda →
  TYPE_MISMATCH. The `init_cast` only wrapped Integer literal seeds (#955); extend
  the match at both render sites (to_sql_query.rs Path A, cte_extraction.rs Path
  C) to wrap a Float literal seed in `cast_float64` (CH `toFloat64`, Spark
  `double`), symmetric to the Integer arm via the FunctionMapper (Rule #7). Live:
  → 4 (was Code 53); Integer→6, string→'abc' unchanged; non-literal/Boolean seeds
  no-cast (unchanged). Zero golden churn; 1689 lib + 571 integration + ratchet
  net-neutral green. Golden (CH + Databricks + Integer-unaffected + Path-C
  VLP-WHERE), load-bearing. **Adversarial review APPROVE-0**; its Path-C-coverage
  NIT addressed by adding the VLP-WHERE assertion. Filed from the #969 review.

- 2026-08-03: **Correctness — `reduce()` string-concat body renders `concat()`
  (was Code 43)** (branch `fix/969-reduce-string-concat`, PR #970, closes #969).
  `reduce(s = '', x IN ['a','b','c'] | s + x)` rendered `arrayFold(s, x -> s + x,
  …)` → CH Code 43 (String `+` String). The #871 string-`+`→`concat` detector
  couldn't type the lambda binders (`s`/`x` render as bare vars). **Fix:** install
  a task-local `{binder → RenderType}` map (accumulator = type of initial_value,
  variable = element type of list via new `infer_list_element_type`) around the
  body render at both render paths, saved/restored for nesting; the two
  string-concat detectors (`is_string_operand` / `contains_string_literal`)
  consult it. Type-carrying analog of the `shielded` binder stack (#929/#944/#949).
  **Round-1 review caught a MAJOR:** routing the binder type through the SHARED
  `infer_render_type` violated its conservative-None invariant — #880
  (`toInteger`/`toFloat`→OrNull) fired on a string-element binder →
  `reduce(n=0, x IN ['1','2'] | n + toInteger(x))` regressed from 3 to Code 53.
  Fixed by narrowing the binder consult to ONLY the two concat detectors, leaving
  the shared classifier conservative-None (main-vs-branch byte-identical for
  #880/#854/#962). Round-2 APPROVE-0. Live-verified: string→'abc', numeric→6,
  toInteger→3; zero golden churn; 1689 lib + 570 integration + ratchet green.
  Golden (CH+Databricks+numeric-regression+toInteger-invariant-guard) + unit test,
  both mutation-verified. Filed **#971** (pre-existing orthogonal: Float accumulator
  seed `n=0.0` → Code 53, init_cast only wraps Integer literals). Found by a
  reduce/list fidelity scout.

- 2026-08-03: **Correctness — `rand()` returned a huge UInt32, not a [0,1) float**
  (branch `fix/966-rand-canonical`, PR #967, closes #966). Cypher `rand()` is a
  uniform Float64 in [0,1). The registry mapped `rand`→`rand` with an
  `arg_transform` returning `["rand() / 4294967295.0"]`, but `arg_transform`
  produces the ARGUMENTS, so the emission was `rand(rand() / 4294967295.0)` — CH
  `rand(seed)` returns a UInt32, so the normalization was buried as a seed and
  discarded → a huge integer (`2159533164`). Every `rand()` use (sampling, `ORDER
  BY rand()`, `WHERE rand() < p`) was silently wrong. **Fix:** map `rand`→ CH
  `randCanonical()` (native uniform [0,1) Float64), no arg transform;
  `databricks_name: Some("rand")` (Spark's is already [0,1)). Live-verified
  0.47/0.88/0.25 per row (was 2159533164); zero golden churn; 1688 lib + 569
  integration + ratchet green; new golden `rand_maps_to_rand_canonical_on_
  clickhouse_966`. **Adversarial review** found the fix clean + caught a stray
  10K-line scratch backup file accidentally committed at the repo root (`git add
  -A` swept it in) — removed; refreshed the stale doc snippet. Pre-existing CH
  CSE within-row collapse (multiple `rand()` in one row → one value) noted, out
  of scope. Found by a math-family fidelity scout.

- 2026-08-03: **Correctness — `size()`/`reverse()` UTF8 dispatch for proven-string
  args (completes the #960 string-fidelity family)** (branch
  `fix/962-size-reverse-utf8-dispatch`, PR #964, closes #962). `size`/`length`
  and `reverse` are OVERLOADED across strings AND arrays, so unlike #960's
  registry-level swap they need argument-type dispatch: ClickHouse's
  `lengthUTF8`/`reverseUTF8` are string-only (reject arrays); plain
  `length`/`reverse` are byte-based on strings (`size('héllo')`=6 not 5,
  `reverse('héllo')`=garbage) but correct on arrays. **Fix:** new
  `clickhouse_utf8_string_fn` (parallel to `databricks_size_name`) upgrades to the
  UTF8 variant ONLY when `infer_render_type(arg)==String`; array/unknown args keep
  the plain name (correct for arrays, byte-identical for unknowns → no regression,
  never breaks an array). Wired into BOTH render paths (`to_sql_query.rs` Path A +
  `cte_extraction.rs` Path C). ClickHouse-only (Spark already codepoint-based).
  Live-verified strings upgrade + arrays unchanged; zero golden churn; 1688 lib +
  568 integration + ratchet (net-neutral) green. Golden + unit tests,
  load-bearing. **Adversarial review APPROVE-0** — the crux array-safety audit
  PASSED: exhaustively verified `infer_render_type` never types an
  array-producing expression as `String` (list literals, `collect`/`range`/
  `split`, list-comp→`arrayFilter`, `SameAsArg0` recursion, and decisively
  `SchemaType` has NO array variant), live-confirmed `size(collect(...))`/
  `size(range(...))` keep the plain name.

- 2026-08-03: **Correctness — ClickHouse string functions were byte-based, now
  codepoint-based (UTF8) — silent-wrong on non-ASCII** (branch
  `fix/960-string-utf8-fidelity`, PR #961, closes #960). Cypher string functions
  are codepoint-based; ClickGraph lowered them to ClickHouse's BYTE-based
  `substring`/`upper`/`lower`, silently mangling any multi-byte UTF-8 char:
  `substring('héllo',0,3)` → `hé` (cut `é` mid-sequence) not `hél`;
  `toUpper('café')` → `CAFé`. **Fix:** route the string-ONLY functions through
  their `…UTF8` variants in the function registry (Rule #7 dispatch point) —
  `substring`/`left`/`right` → `substringUTF8`, `toUpper` → `upperUTF8`,
  `toLower` → `lowerUTF8` — with `databricks_name: Some("<plain>")` on each so
  Spark (already codepoint-based) keeps the plain name (a bare `clickhouse_name`
  swap would emit a nonexistent `substringUTF8` on Spark). Found by a unicode
  fidelity scout probe (`é`=2 bytes). Live-verified all correct; ASCII unchanged;
  goldens regenerated ClickHouse-only (11 files, all plain→UTF8 swaps), ZERO
  Databricks churn; 1687 lib + integration + ratchet (net-neutral) green. New
  golden `string_functions_use_utf8_variants_on_clickhouse_960`. **Adversarial
  review APPROVE-0** (arg-transform parity incl. negative offsets, Databricks
  plain on all 5, registry sole emit path, non-string args reject identically).
  Scoped to string-ONLY; **filed #962** (part 2: `size`/`length`/`reverse` are
  overloaded strings+arrays → need arg-type dispatch via `infer_render_type` /
  the `databricks_size_name` precedent; also the `FixedString`/`Enum` arg note).

- 2026-08-03: **Correctness — `reduce()` over an empty list literal returns the
  init accumulator** (branch `fix/955-empty-list-reduce-returns-init`, PR #958,
  closes #955; follow-up to #950). A fold over zero elements is the seed, but the
  renderer emitted `arrayFold(…, [], init)` (CH) / `aggregate(array(), init, …)`
  (Spark) anyway → `Code 53 TYPE_MISMATCH` (bare `[]` is `Array(Nothing)`, lambda
  return type can't unify with the accumulator). Can't synthesize a typed empty
  array (element type unknowable from `[]`, and can differ from the accumulator),
  and it isn't needed: at BOTH `RenderExpr::ReduceExpr` render sites
  (`to_sql_query.rs` Path A + `cte_extraction.rs` Path C), when `reduce.list` is
  an empty `RenderExpr::List` literal, short-circuit to the (numeric-cast-
  preserved) init. Dialect-agnostic. Deliberately INLINE-literal only — a
  runtime-typed non-literal list folds fine, left untouched. Live-verified: empty
  → 7 (was Code 53), string init → 'seed', Databricks `bigint(7)`, non-empty
  unchanged (123). No corpus churn; 1687 lib + integration + ratchet + snapshots
  green. Golden `reduce_over_empty_list_returns_init_955` covers BOTH paths
  (projection = A, VLP-WHERE = C) + Databricks + string-init, load-bearing.
  **Adversarial review APPROVE-0** (live-confirmed, both-path parity, runtime
  arrays untouched; its Path-C-coverage finding addressed by the VLP-WHERE
  assertion). Filed **#957** (a `[]` bound through WITH still fails Code 53 — an
  upstream WITH-literal-array site this fix correctly doesn't touch).

- 2026-08-03: **Correctness — `reduce()` ClickHouse `arrayFold` lambda arg order
  was SWAPPED (silent-wrong)** (branch `fix/950-arrayfold-lambda-arg-order`, PR
  #954, closes #950). ClickHouse binds `arrayFold`'s FIRST lambda param to the
  accumulator; the renderer emitted the ELEMENT first (`arrayFold(x, acc -> body,
  …)`), so CH swapped accumulator/element throughout the body. Silent-wrong for
  any non-commutative/non-associative body — `reduce(acc = 0, y IN [1,2,3] |
  acc*10 + y)` folded to 60 not 123 (Neo4j left-fold) — and `Code 43` when their
  types differ (`acc + length(y)`, the originally-reported symptom). A symmetric
  `acc + y` body masked it. Discovered by scouting the filed Code-43 symptom with
  an ASYMMETRIC-body test that defeats commutativity masking. **Fix:** swap
  `variable`/`accumulator` in the ClickHouse branch of `reduce_fold_sql` (the
  single helper both render paths route through) + correct the inverted doc. The
  Databricks branch (`aggregate(list, init, (acc, x) -> expr)`) was ALREADY
  correct → unchanged. Zero corpus churn (no arrayFold in corpus); one snapshot
  regenerated (`fn_reduce__clickhouse.sql`, Databricks untouched); 1687 lib + 565
  integration + ratchet green; new golden `reduce_renders_accumulator_first_950`.
  Live-verified on CH 26.7: 123 (was 60), string body 5 (was Code 43), `acc - y`
  4 (swapped form -8). **Adversarial review APPROVE-0** (independently confirmed
  arg order on live CH). Filed **#955** (orthogonal pre-existing empty-list
  `reduce` → Code 53 TYPE_MISMATCH from untyped `[]` `Array(Nothing)`;
  order-independent).

- 2026-08-03: **Bug-driven refactor (#946 follow-up) — analyzer reduce-binder
  shield is now precise (per-binder, not whole-body)** (branch
  `fix/949-precise-reduce-binder-shield`, PR #952, closes #949). #946 guarded the
  analyzer-side reduce-binder-shadow hazard by skipping the ENTIRE reduce body
  when a binder shadowed a node alias; that over-skipped a DIFFERENT node's prop
  in the same body (`reduce(acc='', u IN [1] | acc + p.date)` left `p.date`
  unmapped → Code 47). **Fix:** thread a `shielded: &[String]` binder-name set
  through `apply_property_mapping_internal` — the `PropertyAccessExp` arm
  short-circuits only when the base alias is shielded; the `ReduceExpr` arm maps
  `initial_value`/`list` with the inherited set and the body with `shielded +
  accumulator + variable`. Public entry points pass `&[]`; ~16 recursive call
  sites forward it; only the body extends it (fresh `Vec` copy → nested reduces
  propagate, no aliasing leak). So `binder.prop` stays unmapped while
  `otherNode.prop` maps. Mirrors the render-side `resolve_denorm_refs_in_expr_
  shielded` (#944) — both pipeline sides now at parity. corpus_sweep
  byte-identical (565); 1687 lib green; ratchet net-neutral. 1 golden test, proven
  load-bearing (revert to coarse skip → fails). **Adversarial review APPROVE-0**
  (all 7 items PASS incl. nested-reduce Vec isolation, accumulator==variable
  degenerate, outer-list mapping under name collision). Completes the
  computed-projection property-mapping cluster with PRECISE shielding on both
  sides (#906/#929/#940/#944 render + #946/#949 analyzer).

- 2026-08-03: **Bug-driven refactor (#906/#929/#940/#944 cluster, analyzer side) —
  property names inside computed RETURN wrappers now map to their columns** (branch
  `fix/946-computed-projection-property-name-mapping`, PR #948, closes #946).
  Analyzer-side sibling of #944: on a standard schema a property inside a computed
  RETURN wrapper (`[u.name][0]`, `{a: u.name}`, `reduce(...)`) leaked its raw Cypher
  name (`u.name` not `u.full_name`) → live `Code 47` (`users` has `full_name`).
  `FilterTagging::apply_property_mapping_internal` handled `List`/`ArraySlicing`/
  `Case` (Case=#906) but its `other => Ok(other)` dropped `ArraySubscript`/
  `MapLiteral`/`ReduceExpr`. **Fix:** add the three missing arms (explicit, not a
  fold — `LogicalExpr` has no `children()` API / exhaustive walker, unlike the
  render side's `descend_render_expr_mut`). The `ReduceExpr` arm carries the
  analyzer-side reduce-binder-shadow hazard: recursing into the body to close a
  silent-DROP opens a silent-MIS-REWRITE (a body `binder.prop` where the binder
  shadows a node alias gets mapped onto the shadowed node's column). No
  binder-scoped mapping context exists in the analyzer, so conservatively skip
  mapping the body when a binder resolves to a real alias (matches pre-fix for that
  case). Caught the hazard pre-review via stash-and-compare (main left the whole
  body unmapped; my change introduced the mis-map). Standard = identity mapping →
  `corpus_sweep` byte-identical (565); 1687 lib green; ratchet net-neutral.
  Live-verified on db_standard (all wrappers return correct values; #944 denorm
  composition intact — analyzer maps NAME, render maps ALIAS). 2 golden tests,
  proven load-bearing. **Adversarial review APPROVE-0.** Filed **#949** (shadow
  guard is coarse — skips the WHOLE body over a different node's prop; needs
  binder-scoped context; not a regression) and **#950** (pre-existing orthogonal
  `reduce()`→`arrayFold` Code 43 with pure literals). This completes the
  computed-projection wrapper-mapping story on BOTH sides (analyzer name + render
  alias).

- 2026-08-03: **Bug-driven refactor (#906/#929/#940 cluster, SELECT path) — denorm
  props inside computed RETURN projection wrappers now resolve** (branch
  `fix/944-computed-projection-denorm-remap`, PR #945, closes #944). A
  denormalized node's property buried in a computed RETURN wrapper (`[s.ip][1]`,
  `{a: s.ip}`, `reduce(...)`, `[s.ip]`, `[s.ip][0..1]`) leaked its raw cypher
  alias → `arrayElementOrNull([toString(s.ip)], …)` with `s` bound to no table →
  live `Code 47`. The identical expressions in WHERE/ORDER BY resolve, and a bare
  `s.ip` projection resolves via Case 4 — only the computed-projection arm was
  uncovered. **Two coordinated `select_builder.rs` edits:** (1) the computed-expr
  projection arm ("Case 6") did a raw `try_into()` with NO denorm resolution —
  unlike Case 6a (aggregate-bearing, already calls `resolve_denorm_refs_in_expr`)
  and Case 4 (bare property) — so wire Case 6 to call the resolver too; (2)
  `resolve_denorm_refs_in_expr` itself hand-rolled recursion with a `_ => {}`
  that dropped `ArraySubscript`/`ArraySlicing`/`MapLiteral`/`ReduceExpr`, so even
  when called it stopped at the wrapper — fold its recursion onto the exhaustive
  `descend_render_expr_mut` (no `_` catch-all). Because the resolver rewrites bare
  `TableAlias`/`PropertyAccessExp` keyed on the NAME, descending into `reduce()`
  bodies reintroduces the #929/#940 binder-shadow hazard → fixed with the identical
  shielding (`initial_value`/`list` outer-scope, `accumulator`/`variable` shielded
  for the body). BOTH edits load-bearing (neuter either → leak returns). Live-verified
  all five wrappers return correct denorm values; non-denorm = no-op → `corpus_sweep`
  byte-identical (563); ratchet net-neutral; 1682 lib green. 2 golden tests
  (`computed_projection_denorm_prop_resolves_944`,
  `computed_projection_reduce_binder_shielded_944`). **Adversarial review APPROVE-0**
  (every claim backed by live SQL diff + neuter-and-fail). **Process note:** nearly
  abandoned the correct fix because a stale `cg` binary (plain `cargo build` does
  NOT rebuild `clickgraph-tool`, a separate workspace member) made marker-injection
  show false "0 calls" → always `cargo build -p clickgraph-tool` before trusting
  `cg` output. Filed **#946** (analyzer-side sibling: standard-schema computed
  wrapper drops property-name→column mapping, `u.name` not `full_name`).

- 2026-08-02: **Feature — #629 extension: target-position + undirected uncorrelated
  `size([x IN list WHERE (pattern)])`** (branch `feature/629-extend-target-undirected`,
  references #629). #629 shipped the arrayCount render gated to a single directed hop
  with the iteration var at START; this extends it to **target-position**
  `()-[:R]->(f)` and **undirected** `(f)-[:R]-()` (single-hop). **Root render bug:**
  `list_element_col` was hardcoded to hop-0's from-side (`pattern_comprehension_sql.rs`),
  so a target-position var read the wrong column. **Fix:** new
  `find_iteration_var_position(pattern_hops, var)` locates where the iteration var
  sits (start/end side); the element column is derived from that via
  `find_edge_id_column` (which flips start/end for `Incoming`). Undirected adds an
  early branch emitting `SELECT <from_col> ... UNION SELECT <to_col> ...` inside the
  membership subquery (both dialects; Databricks keeps the explode form with the
  UNION in the WHERE-`IN`). Gate `uncorrelated_list_pattern_is_render_safe`
  (`with_clause.rs`) relaxed in lockstep: allow Outgoing|Incoming|Either, var at
  start OR end; **still loud**: multi-hop (deferred #629 PR2 — anonymous intermediate
  nodes → ambiguous edge-table resolution → silent wrong table), self-loop
  `(f)-[:R]->(f)` (needs a from=to predicate), variable-length. **Load-bearing
  invariant:** a render `None` becomes the literal `"0"` (silently-wrong count), so
  the plan-time gate is the ONLY safe guard — it admits only render-correct shapes.
  Verified all shapes both dialects (target→followed_id, incoming→followed_id,
  undirected→from∪to, per-element→follower_id unchanged); 4 new `.sql` corpus goldens
  + 2 `.err` (self-loop, multi-hop) + curated shape asserts + 5 `find_iteration_var_position`
  unit tests, fail-when-reverted; corpus 0-churn elsewhere; ratchet net-zero; full
  gate green. Not verifiable in-env (no live CH): bar = SQL shape + byte goldens.

- 2026-08-02: **Bug-driven refactor (#929 continuation) — the Databricks
  WHERE-alias inliner now recurses into `reduce()`/map + shields lambda binders**
  (branch `fix/940-substitute-alias-refs-reduce-shield`, PR #942, closes #940).
  `substitute_alias_refs_in_expr` (`to_sql_query.rs`) is the **Databricks-only**
  WHERE-alias inliner — it replaces a bare same-scope SELECT-alias reference with
  that alias's source expression, restoring ClickHouse/Neo4j alias-in-WHERE
  semantics (`inline_where_alias_refs_for_spark` returns early for ClickHouse, so
  the whole path is Databricks-gated). It was a hand-rolled `&mut RenderExpr`
  walker whose `_ => {}` catch-all **never descended into `ReduceExpr` or
  `MapLiteral`**, so a bare alias buried in a `reduce()` (initial value / list /
  body) or a map value was silently NOT inlined → on Databricks the bare name
  resolves against FROM tables only → unresolved column / `AMBIGUOUS_REFERENCE`
  (the same reachable silent-drop the function exists to prevent, just inside a
  wrapper it never entered). This is the third drifting `_ => {}` copy of the
  render-expr walk cluster (#906/#929). **Fix:** fold onto the exhaustive
  `visit_render_expr_mut` / `descend_render_expr_mut` walker (added in #929) — no
  `_` catch-all. Because the walker rewrites bare `ColumnAlias`/`TableAlias`/
  `Column` (exactly what a `reduce()` lambda binder renders as), descending into
  reduce bodies reintroduces the **#929 reduce-binder-shadow hazard**; fixed with
  the identical binder-shielding: `initial_value`/`list` inline in the outer
  scope, `accumulator`/`variable` are pushed onto a `shielded` stack for the body
  only, leaf arms short-circuit on a shielded name. **Databricks-only → ClickHouse
  goldens byte-identical** (`corpus_sweep`, 563); ratchet net-neutral; 1682 lib
  tests green. Two walker-level regression tests (reduce/map recurse; binder
  shielding for variable- AND accumulator-name collisions), proven load-bearing
  (neutering the reduce arm makes the recurse test catch `arrayFold(…ages…)`).
  **Adversarial review APPROVE-0** — independently verified covered-arm
  equivalence, shielding push/pop balance + short-circuit-before-lookup, no
  double-visit in the `other =>` descend path, and added a test with the
  `reduce()` nested inside a `ScalarFnCall` wrapper (reached via descend, not the
  top-level arm) with a colliding binder — passed. Retires the third copy of the
  #906/#929 walk cluster.

- 2026-08-02: **Bug-driven refactor — render-side denorm property-mapping walks
  now recurse into ALL `RenderExpr` wrappers** (branch
  `refactor/929-fold-property-mapping-walks`, PR #938, closes #929). The two
  `apply_property_mapping_to_expr` walks (`plan_builder_helpers.rs`, reached from
  GROUP BY / ORDER BY / WHERE; `cte_extraction.rs`) rewrite a denormalized node's
  cypher alias onto the edge-table alias that embeds it — a render-time-only remap
  (distinct from #906's analyzer-side property-NAME resolution). Both recursed into
  `Operator`/`ScalarFn`/`Aggregate` (copy-2 also `List`) only; a property buried in
  a `CASE` (or `ArraySubscript`/`ArraySlicing`/`MapLiteral`/`ReduceExpr`) fell
  through a `_ => {}` catch-all UN-remapped, leaking the raw cypher alias →
  `Code 47` on live ClickHouse (`WHERE CASE WHEN s.ip = … END` → `s."id.orig_h"`,
  `s` bound to no table). This is the render-side twin of #906. **Fix:** added an
  in-place `&mut` structural dual of the existing exhaustive `map_render_expr` —
  `visit_render_expr_mut` / `descend_render_expr_mut` in `render_expr.rs` (NO `_`
  catch-all → a new `RenderExpr` variant is a compile error, not a silent drop) —
  and routed both walks' recursion through it. Delicate leaf arms
  (#582/#492/#491 logic) untouched and byte-identical; only recursion changed.
  Closes #929 and every unfiled deep-nesting sibling in one structural move.
  **Adversarial review (2 rounds) caught a MAJOR self-inflicted regression:** once
  the walk descended into `reduce()` bodies, a lambda `variable`/`accumulator`
  whose name SHADOWS a denorm node alias got wrongly remapped into the node column
  (`reduce(acc=0, s IN [1,2] | acc + s)` → `acc + t1."id.orig_h"` = Code 43;
  silent-wrong on accumulator collision). Fixed by threading a `shielded`
  binder-name stack (internal `*_shielded` variants; public signatures unchanged):
  a `ReduceExpr` remaps `initial_value`/`list` in the OUTER scope (an outer denorm
  prop there still remaps — the win is preserved) but shields `accumulator`/
  `variable` inside the body. Mirrors the `shielding` mechanism `variable_scope.rs`
  already uses for the identical reduce-shadow hazard. Round-2 review APPROVE-0
  (nested-reduce push/pop discipline, sibling-after-reduce remap, degenerate
  acc==var all verified; branch is a strict improvement on arraySubscript, which
  main rendered wrong). 1244-entry corpus_sweep byte-identical; full suite (2275) +
  ratchet green. New goldens
  `denorm_alias_remap_recurses_into_case_render_side_929` +
  `reduce_lambda_name_shadowing_denorm_alias_not_remapped_929` + 2 `render_expr`
  unit tests. **Retires 2 of the drifting `_ => {}` property-mapping copies (the
  #906/#929 bug-generator cluster); the canonical exhaustive walker now has an
  `&mut` dual for future callers.**

- 2026-08-02: **Feature — uncorrelated `size([x IN list WHERE (pattern)])` now
  computes the per-element count** (branch `feature/629-uncorrelated-listcomp-pattern`,
  closes #629; follow-up to #612). `MATCH (a:User)-[:FOLLOWS]->(b:User) WITH a,
  collect(b.user_id) AS friends WITH a, size([f IN friends WHERE (f)-[:FOLLOWS]->()])
  AS c` — where the pattern references ONLY the iteration variable `f` (no outer
  correlation) — previously **failed loud** (#612 guard). #612 had made it loud
  because it was silently returning a plain per-group `count(*)`; #629 implements
  it. **Key finding:** the render layer ALREADY handled this shape — the empty-
  `correlation_vars` branch of `generate_list_comp_array_count`
  (`pattern_comprehension_sql.rs`) emits an uncorrelated
  `arrayCount(x -> x IN (SELECT follower_id FROM user_follows_test), friends)`
  (ClickHouse) / `(SELECT count(*) FROM (SELECT explode(friends) AS x) WHERE x IN
  (...))` (Databricks). It just never ran because the #612 guard rejected the shape
  in logical planning first. **Fix (one function, `with_clause.rs`
  `rewrite_with_pattern_comprehensions`):** relax the guard so the uncorrelated +
  list_constraint shape flows through (keep the historical skip only for
  uncorrelated + NO list_constraint), and change the `correlation_var.unwrap()` to
  `unwrap_or_default()` (empty sentinel — the list render path never reads the
  singular `correlation_var`; verified all `.correlation_var` reads are on the
  legacy CTE / Phase-A path). No struct/render changes. **Scope-gated to the
  render-safe shape only** (`uncorrelated_list_pattern_is_render_safe`): a SINGLE
  DIRECTED hop with the iteration variable at the START position — the exact shape
  the arrayCount render path (which hardcodes the element column as the first hop's
  facing side and emits one direction) translates correctly. Adversarial review
  caught that a broader relaxation made target-position / undirected / multi-hop
  shapes render a silently-WRONG count (reintroducing the #612 loud→silent class);
  those now KEEP failing loud with a clear message (ground rule 1). Corpus positive
  uses `collect(b.user_id)` (scalar list — a whole-node `collect(b)` would compare a
  node-tuple to a scalar id subquery); dual-dialect `.sql` goldens (renamed
  test_612_..._fails_loud → test_629_..._per_element_count) + a target-position
  `.err` golden + curated shape/negative tests, fail-when-reverted; corpus 0-churn
  elsewhere; ratchet net-zero; full gate green. **Not verifiable in-env** (no live
  CH): bar = SQL shape + byte goldens. Follow-ups: target-position/undirected/
  multi-hop support, and RETURN-position uncorrelated size([...]) (routes through
  plan_builder) — all still fail loud today.

- 2026-08-02: **Fix — mixed-access VLP projects a denormalized endpoint's non-id
  properties** (branch `fix/908-mixed-vlp-denorm-start-property`, PR #920, closes
  #908). `RETURN <denorm-endpoint>.<non-id-prop>` (e.g. `a.name` where `a` is the
  denorm start) failed Code 47 `t.start_name cannot be resolved` — the mixed
  base/recursive only projected the STANDARD endpoint. **Fix:** resolve the denorm
  node's own table + node_id from the schema and read the property via a
  DEDUPLICATED own-table join (`SELECT node_id, any(col) … GROUP BY node_id`,
  Databricks `any_value`) on the embedded id link; a unified
  `emit_mixed_property_items(recursive)` emits BOTH arms' columns in ONE fixed
  order (a recursive CTE binds UNION ALL columns positionally — a per-arm order
  difference silently swapped start/end values). **Two adversarial-review rounds:**
  round 1 caught the positional column swap; round 2 caught that a RAW start-side
  join fans out `count(*)` on a duplicated node_id (11 vs 9) → fixed with the dedup
  subquery (proven equal to main with a dup). Composite node_id bails loud. Filed
  #927 (composite-id gap) + #934 (denorm-start WHERE-filter, pre-existing). Review
  APPROVE-0. **All six 2026-08-02-filed VLP/render bugs (#914 #902 #897 #899 #906
  #908) now fixed + closed.**
- 2026-08-02: **Fix — `NOT (composite-FK pattern)` now fails LOUD instead of
  emitting malformed SQL** (branch `fix/928-not-composite-fk-guard`, closes #928;
  sibling of #921, flagged in its review). `MATCH (a:Account) WHERE NOT
  (a)-[:TRANSFERRED]->()` emitted `NOT EXISTS (... WHERE transfers.from_bank_id,
  from_account_number = (...))` — the correlation WHERE **LHS** is a bare
  comma-list (composite `rel_schema.from_id`/`to_id` stringified), invalid SQL
  (ground-rule-1). **Root cause:** `generate_not_exists_from_path_pattern`
  (`render_expr.rs`) interpolates the facing edge FK column verbatim into the
  correlated `NOT EXISTS` WHERE and had no composite guard — the same gap #921
  closed for the pattern-count paths and `generate_exists_graph_rel_sql` already
  guards. **Fix:** add a **direction-aware** composite guard — defer LOUD
  (`UnsupportedFeature`, suggesting `OPTIONAL MATCH ... WHERE <rel> IS NULL`) when
  a column actually used as a correlation predicate is composite. Shape-aware
  `from_used`/`to_used`: an anonymous-end DIRECTED pattern uses only the facing
  column (so `(c:Customer)-[:OWNS]->()` on single `from_id` still renders even
  though `to_id` is composite); named-end and undirected shapes use both. Standard
  single-column schemas byte-identical (corpus_sweep 0-churn); new regression test
  (composite out/in/undirected/named-end + single-column anon-end negative
  control), fail-when-reverted; ratchet net-zero. (NOTE: this #928 is the
  `size()`/NOT render-path composite comma-list — distinct from the
  denorm-CASE render-side twin that #906's log entry cross-references under the
  same number; the render-path leak was the one that reproduced and is fixed here.)

- 2026-08-02: **Fix — denorm property buried in a CASE is now property-mapped**
  (branch `fix/906-denorm-case-buried-grouping-key-v2`, PR #930, closes #906).
  On a denormalized UNDIRECTED match, `RETURN CASE WHEN count(r) > 5 THEN a.code
  ELSE 'x' END` leaked `a.code` as a nonexistent `r.code` column in both
  BidirectionalUnion arms and `GROUP BY r.code` → Code 47. **Root cause:**
  `FilterTagging::apply_property_mapping_internal` (the denorm resolver) had no
  `LogicalExpr::Case` arm — it recurses into operator/scalar-fn/list forms (so
  bare / `toUpper(a.code)` / `a.code + …` resolve) but a CASE fell through the
  catch-all. Undirected-only because FilterTagging runs AFTER the BidirectionalUnion
  split, and the directed path's `ProjectionTagging` Case arm covers it. **Fix:**
  add a `Case` arm that recurses into scrutinee / WHEN-THEN / ELSE; resolving
  `a.code`→`a.Origin` before the split lets the existing per-arm swap flip arm 2 to
  `Dest`. Byte-identical for standard properties (identity mapping); zero
  existing-golden churn. Also tightened `remap_denormalized_case_expr_alias_bound_495`
  (its CASE predicate now resolves the property to the physical column — the old
  assertion locked invalid SQL that fails Code 47 on live CH). Review APPROVE-0.
  Filed #928/#929 (render-side twin `apply_property_mapping_to_expr` + other
  buried-CASE-alias-binding shapes, both pre-existing/latent).

- 2026-08-02: **Fix — `size((composite-FK pattern))` now fails LOUD instead of
  emitting malformed SQL** (branch `fix/921-composite-fk-size-guard`, closes #921;
  follow-up to #613, surfaced during its review). On a composite-id schema,
  `size((a:Account)-[:TRANSFERRED]->())` (composite `from_id`) emitted
  `WHERE transfers.from_bank_id, from_account_number = (...)` — the correlation
  WHERE **LHS** is a bare comma-list (`rel_schema.from_id`/`to_id` stringified),
  invalid SQL (ground-rule-1). **Root cause:** `generate_pattern_count_sql` and
  `generate_multi_hop_pattern_count_sql` (`render_expr.rs`) interpolate the facing
  edge FK column verbatim into the WHERE/JOIN and had no composite guard — unlike
  `generate_exists_graph_rel_sql`, which already defers composite FK columns.
  **Fix:** add a **direction-aware** composite guard to both pattern-count paths —
  defer LOUD (`UnsupportedFeature`, suggesting a top-level `MATCH ... WITH
  count(*)`) when the column actually used as the correlation/JOIN predicate is
  composite. Direction-aware so a SINGLE-column facing side still renders even when
  the opposite side is composite: `(c:Customer)-[:OWNS]->()` (single `from_id`)
  keeps working; `(a:Account)<-[:OWNS]-()` (composite `to_id`) and
  `(a)-[:TRANSFERRED]->()` (composite `from_id`) now error cleanly. Standard/FK
  single-column schemas byte-identical (corpus_sweep 0-churn, #613 goldens
  unchanged); new regression test over composite out/in/after-WITH/multi-hop +
  single-column negative control, fail-when-reverted; ratchet net-zero. Option 1
  (loud guard) of #921; option 2 (real composite tuple-equality) remains open if
  composite `size()` support is wanted.

- 2026-08-02: **Fix — closed self-ref OPTIONAL VLP resolves the anchor property
  from the anchor table** (branch `fix/899-optional-closed-vlp-anchor-prop`, PR
  #923, closes #899). `MATCH (a) OPTIONAL MATCH (a)-[:R*..]->(a) RETURN a.name,
  count(*)` mapped `a.name`/GROUP BY onto the VLP CTE alias (`vt0.name`, a column
  the CTE never exposes) → Code 47. **Root cause:** `rewrite_vlp_aggregate_aliases`
  maps a VLP end alias → its CTE join alias; #647 skips this when the FROM binds
  the end alias, but the skip was gated on DISTINCT endpoints, so the closed
  self-ref shape (start==end==FROM anchor) fell through. **Fix:** drop the
  `endpoints_distinct` guard — the skip now fires whenever the CTE end alias is the
  FROM anchor. Byte-identical for anchor-at-start layouts. Review APPROVE-0. Filed
  #922 (adjacent: anchor WHERE dropped + closed constraint `end_id=start_id`
  missing on the OPTIONAL path — both pre-existing).

- 2026-08-02: **Fix — flat exact-bound polymorphic VLP filters each hop by edge
  type** (branch `fix/897-flat-poly-vlp-type-discriminator`, PR #919, closes #897).
  `(a:User)-[:FOLLOWS*2]->(b:User)` on a polymorphic edge dropped the per-hop
  `interaction_type`/`from_type`/`to_type` discriminator, counting 2-chains of ANY
  type (live 2 vs correct 1). **Fix:** `VlpContext` gains the polymorphic label
  columns + endpoint label values; the Normal/Polymorphic flat expander appends the
  discriminator equalities to each hop's JOIN `ON` via one helper
  `vlp_polymorphic_hop_conditions` (empty → byte-identical for non-poly). Ratchet:
  justified DTO-plumbing bump. Review APPROVE-0. Filed #924 (denorm-polymorphic
  flat VLP still skips the discriminator — the Denorm arm).

- 2026-08-02: **Fix — FK-edge self-ref VLP follows the FK column, not node-id
  identity** (branch `fix/902-fk-edge-selfref-vlp-degenerate-join`, PR #916, closes
  #902). A self-ref FK-edge with `from_id == node_id` (ldbc REPLY_OF:
  node_id=commentId, to_id=replyOfCommentId) emitted identity self-joins
  (`x.commentId = y.commentId`) in the recursive CTE → phantom self-loops (live 5 vs
  correct 2). **Fix:** new `fk_hop_fk_column` returns the FK as whichever of
  {from_id,to_id} is NOT the node_id (self-ref only), mirroring the single-hop path
  (#632/#646). Byte-identical for filesystem-style + all non-self-ref FK-edges.
  Review APPROVE-0.

- 2026-08-02: **Fix — `size((pattern))` in RETURN position after a WITH barrier
  now resolves its correlation column CTE-aware** (branch
  `fix/613-size-pattern-count-after-with`, closes #613; found during #599's
  adversarial review, pre-existing on main). `MATCH (a:User) WITH a RETURN
  a.user_id, size((a)-[:FOLLOWS]->()) AS c` emitted a correlated `COUNT(*)`
  subquery whose `WHERE user_follows.follower_id = a.user_id` referenced the raw
  schema column, but after the WITH the outer anchor `a` is a CTE exposing only
  `p1_a_user_id` → ClickHouse Code 47 UNKNOWN_IDENTIFIER (loud, ground-rule-1
  safe; violates the forward-through-scope rule, CLAUDE.md §2). **Root cause:**
  `generate_pattern_count_sql` (single-hop) and
  `generate_multi_hop_pattern_count_sql` (multi-hop) baked the start-node id via
  `node_schema.node_id.sql_tuple(start_alias)` — the raw form — instead of the
  CTE-aware `resolve_correlation_id_sql` that `generate_exists_graph_rel_sql`
  already uses (the #596 EXISTS template). **Fix:** route both start-id
  resolutions through `resolve_correlation_id_sql`, which returns the CTE column
  when the anchor is CTE-scoped and falls back to the raw `sql_tuple` for a fresh
  MATCH (byte-identical). Only the START node is correlated (named end nodes are
  internal to the pattern); `_end_id_sql` was already unused. Contrast:
  WHERE-position size() after WITH already worked (the predicate folds inside the
  CTE where the raw column is still in scope). Verified all directions
  (out/in/undirected) + multi-hop after WITH resolve `a.p1_a_user_id`; fresh
  MATCH stays `a.user_id` byte-identical; corpus_sweep 0-churn (no prior coverage
  of size()-after-WITH), 2 new dual-dialect corpus goldens + unit test, all
  fail-when-reverted; ratchet net-zero (shared helper, no axis predicates); full
  gate green. No live CH (SQL-shape + byte goldens). Composite-id start nodes are
  unaffected (the correlation falls back to the raw tuple when not all id columns
  resolve to CTE columns — byte-identical to main; the pre-existing composite LHS
  malformation is separate and worth a follow-up).
- 2026-08-02: **Fix — chained double-WITH rename of a scalar PROPERTY consumed by
  a NON-count aggregate no longer renders `SELECT *`** (branch
  `fix/914-chained-with-rename-non-count-aggregate`, PR #915, closes #914;
  follow-up to #910 single-hop and #886 chained-`count`).
  `MATCH (u:User) WITH u.age AS a WITH a AS b RETURN sum(b)` (and avg/min/max/
  collect) collapsed both CTE bodies to `SELECT *`; the outer `sum(b.b)`
  referenced a never-exported column → ClickHouse Code 47. **Root cause:** the
  #910 scalar-aggregate-arg rewrite (`projection_tagging.rs`) recognized a scalar
  alias only ONE level deep — its shape-(ii) check required the alias's underlying
  projection expr to be NON-`TableAlias`. On the second rename hop (`WITH a AS b`)
  `b`'s underlying IS a bare `TableAlias(a)`, so the check was false, the rewrite
  never fired, `sum(b)` kept a bare `TableAlias(b)` → `require_all(b)` → the CTE
  column was pruned → `SELECT *`. **Fix:** replace the one-level check with
  `resolves_to_scalar`, which follows the chain of `TableAlias` renames back to its
  origin (any hop `is_scalar()`, or the innermost underlying is a non-`TableAlias`
  scalar projection like `u.age`); a chain bottoming out in an unregistered alias
  is a genuine graph entity → NOT scalar (falls through to node/rel id-column
  logic). Bounded by `PlanCtx::projection_alias_count()` so a pathological
  self-referential registration can't loop. Scope: the rewrite only fires for a
  bare-`TableAlias` arg, so `sum(v.age)` (PropertyAccess) and whole-node
  `collect(v)` are untouched. Live-verified (`test_integration.users_test`, 30
  users, `sum(age)=889`): old binary → Code 47; fixed → 889 (matches oracle).
  Zero existing-golden churn (554 corpus); 2 new corpus goldens (sum/collect ×
  CH+Databricks) + unit test over sum/avg/min/max/collect, all fail-when-reverted;
  ratchet net-zero (helper-routed).
- 2026-08-02: **Fix — graph pattern in scalar-expression context returns a clean
  error instead of panicking** (branch `fix/901-pattern-in-expr-context-panic`,
  closes #901). `MATCH (u:User) RETURN CASE WHEN (u)-[:FOLLOWS]->() THEN 1 ELSE 0
  END` (and the WHERE-CASE form) panicked the tokio worker with `unimplemented!`
  at `render_expr.rs:2036` — in server mode this took down the worker on
  otherwise-valid Cypher. **Root cause:** `RenderExpr::try_from(LogicalExpr)` had
  a catch-all `_ => unimplemented!(...)` (plus a nested `unimplemented!` for a
  name/label-less `PathPattern::Node`); a relationship pattern in expression
  context (`PathPattern::ConnectedPattern`) reached it — only the bare
  `PathPattern::Node` label-check form was lowered. **Fix:** replace both
  `unimplemented!` calls with a clean `RenderBuildError::UnsupportedFeature` Err
  (the fn already returns `Result<_, RenderBuildError>`), naming the offending
  variant and suggesting a top-level MATCH / `EXISTS { … }` workaround. Ground-
  rule-1 safe: a panic becomes a loud error, never wrong SQL. The full lowering
  (relationship pattern → correlated EXISTS subquery, the #574/#587 neighborhood)
  is out of scope. Supported paths unchanged: `(u:User)` node-label pattern in a
  CASE still lowers to `u.__label__ = 'User'`; normal `EXISTS { … }` unaffected.
  2 fail-when-reverted panic-guard tests (RETURN + WHERE CASE forms) at the render
  level; corpus_sweep 0-churn; ratchet net-zero; full gate green (lib 1676,
  integration 549). Discovered while fixing #866.
- 2026-08-02: **Fix — count() of a scalar property through a WITH barrier no
  longer collapses to count(\*)** (branch `fix/903-count-scalar-property-with`,
  closes #903). `MATCH (u:User) WITH u.age AS a RETURN count(a)` rendered the CTE
  body as `SELECT *` and the outer aggregate as `count(*)` — a **silent-wrong**
  result (`count(a)` must exclude NULL ages; `count(*)` counts them). **Root cause:**
  in `projection_tagging.rs`, the count-arg handler's projection-alias branch had a
  `_ =>` arm that rewrote `count(<alias>)` → `count(*)` whenever the alias's
  underlying expression was not a bare `TableAlias` — a scalar property projection
  (`u.age AS a`) is a `PropertyAccess`, so it hit that arm. That rewrite runs in
  the analyzer BEFORE property-requirement collection, so the reference to `a`
  (hence `u.age`) was gone → the requirement was never registered → the CTE-column
  pruner stripped `age` → empty select → `SELECT *`. **Fix:** rewrite the arg to
  `ColumnAlias(alias)` (honoring DISTINCT) instead of `Star` — identical to the
  existing scalar-variable branch just above (#865). The alias renders to its CTE
  column (`count(a.a)`), keeps the column required, and honors NULL semantics.
  `sum(a)` and non-agg `RETURN a` were already correct (never entered the count
  block) → the CTE forward-resolution architecture is intact, so this is a bounded
  requirement/rewrite bug, NOT the reverse-mapping P-4 class. Verified narrow: the
  aggregate-underlying alias case (`WITH count(f) AS c RETURN count(c)`) already
  rendered `count(c.c)` on main (its alias types as scalar) → byte-identical; only
  the property-projection shape changes. 6 dual-dialect goldens (count, count
  DISTINCT, sum-control × CH/Databricks), count ones fail-when-reverted, sum
  byte-identical. corpus_sweep 0-churn (no corpus query hit the buggy shape — it
  was pure silent-wrong); ratchet net-zero; #865 `count_scalar_and_node` goldens
  byte-unchanged; full gate green. Shared analyzer path — no Path-C duplicate
  (dialect-independent, both emitters corrected at once). SQL-shape-verified both
  dialects (no live CH). **Follow-up filed — #910:** the sibling aggregates
  (`sum`/`avg`/`min`/`max`/`collect`) of a scalar property through a WITH barrier
  share the same root-cause family but a DIFFERENT path — they render `SELECT *` +
  `<agg>(a.a)` = invalid SQL (Code 47), byte-identical on main (pre-existing, not
  touched by this count-only fix); a `sum_scalar_property_through_with_903` golden
  intentionally locks that broken output (with an honest comment) to prove the
  count fix is scoped. Out-of-scope note: the deeper Node-vs-Scalar
  misclassification of a property WITH-projection (`plan_builder.rs` treats
  `u.age AS a` as a node rename inheriting u's label) is left as the root fix
  (higher blast radius across group-by/filter/denorm typing, would likely fix the
  #910 family at once); the local count-arm fix is sufficient and lower-risk.
- 2026-08-02: **Fix — expression-WRAPPED buried grouping key now flips per arm
  on a denorm undirected union** (branch `fix/876-wrapped-buried-groupby-key`,
  closes #876; #844 residual). #844 restored the per-arm origin/dest flip for a
  grouping key buried in an aggregate-bearing RETURN item
  (`a.code + toString(count(r))`) on a bidirectional-union denorm match, but
  gated the per-arm override on the key being a bare `PropertyAccessExp`/`Column`.
  A key WRAPPED in a scalar fn (`toUpper(a.code) + toString(count(r))`,
  `coalesce(a.code,'x') + …`) is a `ScalarFnCall`, so it skipped the override and
  both arms baked the origin column → the identical **silent under-count** #844
  fixed. **Fix:** in `build_branch_inner_select_with_own_items`
  (`to_sql_query.rs`), instead of gating on the whole key being a bare column,
  walk the key with `collect_property_access_sql` for the denorm COMPONENT columns
  it references and record a per-COMPONENT override — the inner SELECT already
  exports those component columns and the emission side already looks them up by
  component SQL, so the map just needed component-level keys. For a bare key the
  component IS the key → #844 path byte-identical. Both wrapped arms now correctly
  read `r.origin_code`/`r.dest_code AS "r.origin_code"`. 4 dual-dialect goldens
  (upper, coalesce × CH/Databricks), all fail-when-reverted; #844 bare+buried
  goldens byte-unchanged. corpus_sweep 0-churn; ratchet net-zero; full gate green.
  SQL-shape-verified both dialects (no live CH). **Out of scope / filed separately:
  #906** — the CASE-buried form (`CASE WHEN count(r)>5 THEN a.code ELSE 'x' END`)
  has an upstream property-mapping defect (the denorm column leaks unmapped as a
  phantom `r.code`, so no real column reaches the flip); byte-identical on main
  and here (not a regression), rooted in grouping-key extraction
  (`groupby-three-split-sites` class), not the union override.
- 2026-08-02: **Fix — chained double-WITH rename of a scalar no longer drops
  the alias** (branch `fix/886-chained-with-rename`, closes #886; follow-up to
  #864). `UNWIND [1,2,3] AS x WITH x AS y WITH y AS z RETURN count(z)` (and the
  literal/property scalar analogues `WITH 1 AS one WITH one AS two`,
  `WITH u.age AS a WITH a AS b`) rendered a CTE body that degenerated to
  `SELECT *` while the outer aggregate referenced a never-emitted renamed column
  → ClickHouse Code 47. **Root cause (two compounding defects):**
  (a) `is_simple_passthrough` in `try_collapse_passthrough_with`
  (`with_to_cte/mod.rs`) matched only `TableAlias(_)` on the item expression and
  ignored `col_alias`, so a RENAME (`WITH y AS z`, `col_alias: Some(z)`) was
  indistinguishable from a genuine passthrough (`WITH y`, `col_alias: None`) —
  the second hop was collapsed away and the CTE-column pruner then stripped the
  now-unreferenced source column → `SELECT *`. (b) Even when the collapse is
  suppressed (e.g. a trailing WHERE), the non-UNWIND `TableAlias` projection
  branch in `build_with_projection_select_items` called
  `expand_table_alias_to_select_items` (which names the output after the SOURCE
  alias) and never honored the caller's `col_alias`, so the emitted column stayed
  named `y` and was pruned. **Fix:** (a) require the item's `col_alias` to be
  absent or equal the source alias for a passthrough (real renames fall through
  to normal per-CTE rendering); (b) when the expansion yields a single column and
  `col_alias` differs from the source, override the output name to the rename
  target — mirroring the #864 UNWIND-alias branch's `out_name`, restricted to the
  single-column case so multi-property node expansions are untouched. Both fixes
  independently verified load-bearing (each alone leaves the headline case
  failing). **Conservative:** rename-then-passthrough (`WITH x AS y WITH y`),
  single-rename #864, and passthrough-passthrough all stay byte-identical
  (regression-guarded). 6 new dual-dialect corpus goldens (3 shapes: UNWIND
  chained, literal chained, chained+WHERE) + 3 focused assertion tests
  (`sql_golden_tests.rs`, incl. the collapse-must-still-fire guard). corpus_sweep
  0-churn on existing goldens; ratchet net-zero (no dialect/axis predicates); full
  gate green. SQL-shape-verified both dialects (no live CH). Single renderer path
  — no Path-C duplicate (`is_simple_passthrough` is the only WITH-passthrough
  collapse predicate; grep-confirmed). Entirely outside the VLP files bronco owns
  (#887). **Pre-existing out-of-scope gap filed separately:** the single-hop
  property rename `MATCH (u) WITH u.age AS a RETURN count(a)` renders `SELECT *` +
  `count(*)` identically on main (a scalar-property-into-CTE-column projection
  bug, not a chained-rename defect) → **#903**.
- 2026-08-02: **Feature — list comprehension in RETURN/WITH projection now
  supported** (branch `feature/866-list-comprehension-lowering`, closes #866).
  A plain `[x IN list WHERE p | e]` in projection position failed loud
  (`ListComprehensionNotRewritten`) — no rewrite pass lowered it. Fix, mirroring
  how `reduce(...)` lowers to `arrayFold`: a pure `ast_conversion.rs` lowering
  (Option A — NO new `LogicalExpr`/`RenderExpr` variant) builds nested
  CH-native `ScalarFnCall`s carrying `Lambda` args —
  `[x IN l WHERE p | e]` → `arrayMap(x -> e, arrayFilter(x -> p, l))`; WHERE-only
  → `arrayFilter`; `|`-only → `arrayMap`; identity → the bare list. Reuses the
  existing `ScalarFnCall`+`Lambda` render paths (Path A and the WITH→CTE path),
  so ZERO new CH render code. **Conservative guard:** a WHERE holding a graph
  pattern (`[p IN posts WHERE (p)-[:R]->()]`) has no scalar lowering — it keeps
  returning `ListComprehensionNotRewritten` (routed elsewhere inside
  `size()`/`length()`, so #612/#629 are byte-unchanged). **The guard is
  exhaustive** — it recurses through every pattern-bearing `Expression` variant
  (CASE, function args, EXISTS, nested comprehensions) in BOTH the WHERE and the
  projection, because a pattern hidden in e.g. a CASE would otherwise lower into
  a lambda body that renders a pattern in expression context — a pre-existing
  `unimplemented!` PANIC at `render_expr.rs` (a clean error on main → a crash;
  now kept a clean error). Two supporting fixes:
  (1) **Databricks/Spark mapping** — registered `arrayFilter`→`filter`,
  `arrayMap`→`transform` in `function_registry.rs` with a dialect-gated arg swap
  (Spark HOFs take `(collection, lambda)`, CH takes `(lambda, collection)`;
  swap Databricks-only, like `split`), routed through `FunctionMapper`/`Dialect`
  (Rule #7); CH byte-identical. **Applied to BOTH renderers** — Path A
  (`to_sql_query.rs`, final SELECT / WITH→CTE) AND Path C
  (`cte_extraction.rs::render_expr_to_sql_string`, reached by a `size([…])`
  comprehension inside a VLP WHERE filter) via a shared `list_higher_order_fn_sql`
  helper in `common.rs`; `dialect_function_name` skips `arg_transform` entries, so
  without the Path-C fix a VLP-embedded comprehension leaked raw
  `arrayFilter`/`arrayMap` + CH arg order on Spark (the recurring Path-A-only bug
  class caught on #871/#880 — caught here by adversarial review too).
  (2) **Latent lambda-param bug fixed** — the
  `projection_tagging.rs` `Lambda` arm documented "params are local variables
  (don't resolve them)" but tagged the whole body, so a bound param `x` (a
  `TableAlias`) errored `No table context for alias 'x'` — which broke even
  explicit `ch.arrayFilter(x -> …, …)` today. Now the arm registers each param
  as a projection alias for the duration of body tagging (save/restore to honor
  shadowing), so the param stays a local. 12 new dual-dialect goldens (6 shapes ×
  CH/Databricks: WHERE-only, map-only, both, WITH-bound list, nested, +VLP-WHERE
  Path-C) + 8 `ast_conversion` unit tests (4 lowering shapes + 4 pattern-loud-fail
  controls incl. CASE-nested + projection-side) + a full-planner panic-guard
  integration test; updated the #612 "errors-not-panics" regression to
  "lowers-not-panics". corpus_sweep 0-churn; sql_golden +12; ratchet net-zero;
  full gate green (lib 1671, integration 543). SQL-shape-verified both dialects
  (no live CH). Adversarial review verdict fix-then-ship (2 HIGH: exhaustive
  guard, Path-C Databricks leak); both fixed pre-merge. Entirely outside the VLP
  files bronco owns (#887). Pre-existing out-of-scope gaps noted: a graph pattern
  in a CASE/expression context still `unimplemented!`-panics on main independent
  of comprehensions (filed separately); property access on a lambda-bound scalar
  param (`p.foo`) errors cleanly on both main and here (not a #866 target).
- 2026-08-02: **P-6 — closed VLP `*0..N` cycle counting (#628, #887 Phase 4)**
  (branch `fix/628-closed-vlp-zero-hop-cycles`). A closed `*0..N` pattern
  (`(a)-[*0..N]->(a)`) previously FAILED LOUD (`UnsupportedFeature`, #625): the
  recursive CTE enforced NODE-uniqueness for `min_hops == 0`, which structurally
  cannot return to the start, so every real cycle would have been dropped. Fix:
  (1) `uses_edge_uniqueness()` now also true when `effective_min_hops() == 0 &&
  is_closed_pattern()` (new helper `start_cypher_alias == end_cypher_alias`),
  scoped to the closed case so OPEN `*0..N` is byte-unchanged; (2) the zero-hop
  base seeds an empty `path_edges` array (bare `[]` = ClickHouse `Array(Nothing)`,
  which unifies with the recursive arm's concrete tuple type on `arrayConcat` — a
  guessed CAST would risk NO_COMMON_TYPE); (3) `filter_builder.rs` drops the loud
  `*0..N` error for STANDARD and emits the outer `start_id = end_id` closed
  constraint; DENORMALIZED (all bounds) and FK-EDGE (`min_hops == 0` only, via the
  new canonical dispatch helper `vlp_relationship_is_foreign_key_edge`) stay loud
  — the FK-edge VLP recursive join has a pre-existing degenerate-join defect
  (#902) that would silently over-count. Live: directed `*0..2` closed → 9 (5
  zero-hop + 4 cycles), undirected → 13, `*0..3` → 12, all = trail oracle; `*1..N`
  closed unchanged (4 / 8); OPEN `*0..N` byte-identical. Golden churn:
  `test_625_..._fails_loud` corpus entry became a working SQL golden (renamed
  `test_628_..._counts_cycles`) + one OPTIONAL closed-`*0..` entry now renders;
  stale `.err` pair removed. Unit regressions
  `closed_zero_hop_vlp_uses_edge_uniqueness_628` +
  `closed_fk_edge_zero_hop_vlp_stays_loud_628_902`. Ratchet `is_fk_edge`
  cte_extraction 13→14 (justified — centralized dispatch helper). Adversarial
  review APPROVE-1 → resolved (FK-edge loud guard). Pre-existing bugs surfaced +
  filed separately (not in scope): #899 (OPTIONAL projection), #902 (FK-edge VLP
  degenerate join).
- 2026-08-02: **P-6 — flat VLP composite edge-identity (#806, #887 Phase 3)**
  (branch `fix/806-flat-vlp-composite-edge-id`). The flat exact-bound pairwise
  relationship-uniqueness guard spelled "the same edge" as the `(from, to)` node
  pair only, so two PARALLEL edges (same node pair, distinct `edge_id` column such
  as a timestamp) collapsed into one relationship and every trail through them was
  dropped (silent under-count). The recursive-CTE path was already correct via
  `build_edge_tuple_recursive`. Fix threads the schema `edge_id` into
  `generate_cycle_prevention_filters_composite` (new `edge_id_cols: Option<&[&str]>`
  param); the caller (`filter_builder.rs`) resolves `rel_schema.edge_id` and
  applies the #617 doubled-edge orientation correction (from/to →
  `__cg_orig_from/to`; other identity columns pass through). No `edge_id` declared
  → falls back to `(from, to)` (byte-identical for edge_id-less schemas). 26
  goldens regenerated (single guard line each, all on `edge_id`-declaring schemas).
  Live-verified: old vs new guard IDENTICAL on non-parallel data (standard 35=35,
  composite_id 8=8, #617 undirected 122=122 — no regression); parallel-edge fixture
  `FOLLOWS*2` now 2 (was 0), undirected 8 = oracle. Ratchet green. Unit regression
  `flat_cycle_prevention_uses_composite_edge_id_806`. Adjacent bug filed separately
  (NOT folded in): flat exact-bound polymorphic VLP drops the `interaction_type`
  discriminator.
- 2026-08-02: **P-1 — temporal component access / duration arithmetic on a native
  Date column threw CH Code 43** (branch `fix/854-temporal-date-epoch-wrap`,
  closes #854). PR3 (final) of the operand-typing design cycle. `year(x)`/`month(x)`
  /… have registry `arg_transform: wrap_epoch_millis_arg`, which assumes every
  temporal arg is an epoch-millis BIGINT and wraps it in `fromUnixTimestamp64Milli`
  — which CH rejects (Code 43) on a real `Date`/`DateTime` (`date('…')`,
  `datetime` works only because it renders `parseDateTime64BestEffort`, already
  sniffed as datetime). Fix, in three parts: (1) a structured `ScalarFnCall`
  fast-path (`to_sql_query.rs`) — when the classifier proves the arg is
  Date/DateTime (a `date(…)`/`datetime(…)` constructor OR a declared Date/DateTime
  column), emit `{toYear|…}({arg})` with NO wrap; (2) `render_interval_arithmetic`
  — when the non-interval operand is Date/DateTime, emit `{date} +/- {interval}`
  directly (CH/Spark add an interval to a date → date; no epoch round-trip), else
  keep the round-trip; (3) belt-and-suspenders: extend `wrap_epoch_millis_arg`'s
  `already_datetime` sniff to skip `toDate(` so the `date('…')` LITERAL works even
  off the structured path. Epoch-millis BIGINT and unknown args → wrap kept
  (conservative-None; LDBC-style epoch schemas unchanged). The COLUMN case
  additionally required declaring `property_types:` on the benchmark temporal
  columns (`registration_date: date`, `Post.date: datetime` — matching the real
  physical column types) — the classifier's first render-time consumer of
  `property_types` (previously DDL/loader-only, so inert for translation goldens). Classifier's `infer_property_type` reverse-maps the
  name through `property_mappings` (the mapped DB column arrives here, e.g.
  `p.date`→`post_date`, not the Cypher name), trying direct then reverse lookup.
  6 existing interval goldens improved (were the Code-43 epoch-wrap-on-Date shape,
  now direct date arithmetic — the #854 bug surfacing in the corpus); 7 new
  fail-when-reverted #854 goldens (Date column/reverse-mapped/date-literal
  component access, datetime baseline, datetime+duration, + epoch-column negative
  controls that KEEP the wrap on both component access AND interval arithmetic).
  corpus_sweep 0-churn; ratchet net-zero; full gate green. DDL note: the declared
  types match the real physical benchmark columns (`create_writable_tables` in
  clickgraph-embedded IS a live `property_types` consumer, so the declaration must
  be accurate); the translation goldens are unaffected regardless (only the
  classifier reads `property_types` at render). Adversarial review verdict
  fix-then-ship (Post.date accuracy: date→datetime); applied. SQL-shape-verified
  (no live CH). **Completes the #871→#880→#854 arc** — one shared render-site type
  classifier (`type_inference.rs`) now backs string-concat, OrNull-cast, and
  temporal-wrap decisions, consumed by both the projection (`to_sql_query.rs`) and
  VLP-filter (`cte_extraction.rs`) renderers.
- 2026-08-02: **#887 Phase 1 slice 1 — merge duplicate edge-tuple builders**
  (branch `refactor/vlp-phase1-edge-tuple-dedup`, #893 / `3dee12a6`). Next slice
  of the VLP unification after Phase 0 (#890). `build_edge_tuple_base` was
  token-identical to `build_edge_tuple_recursive(&self.relationship_alias)` (the
  base hard-coded the alias both recursive callers already pass), so merging them
  is byte-identical by substitution — verified arm-by-arm (Single/Composite/None
  incl. #617 doubled-edge) and against 374 `path_edges` goldens. Deleted the base
  builder, redirected its sole caller. 6 edge-identity spellings → 5.
  `corpus_sweep` byte-identical (0 golden churn), single-file −48 lines, review
  APPROVE-0.
- 2026-08-02: **P-1 — `toInteger`/`toFloat` on an unparseable string threw CH
  Code 6 instead of returning null** (branch `fix/880-tointeger-tofloat-ornull`,
  closes #880). PR2 of the operand-typing design cycle (built on PR1's #889
  classifier). Neo4j `toInteger('abc')`/`toFloat('xyz')` return NULL; ClickGraph
  mapped them to CH `toInt64`/`toFloat64`, which THROW (Code 6) on a bad string.
  The OrNull variants (`toInt64OrNull`/`toFloat64OrNull`) fix it but accept ONLY a
  String argument, so a correct fix must dispatch on the arg's static type. Fix:
  in the `ScalarFnCall` render arm, special-case `tointeger`/`tofloat` BEFORE the
  generic registry mapping — when `infer_render_type(arg0) == String` (string
  literal, `toString(...)`, or a declared string column), emit the dialect's
  parse-or-null cast via two new `FunctionMapper` methods (Rule #7):
  `cast_int64_or_null`/`cast_float64_or_null` — CH `toInt64OrNull`/
  `toFloat64OrNull`; Databricks keeps `bigint`/`double` (Spark's cast is already
  null-on-failure, so byte-identical to today). Numeric/unknown arg → falls
  through to the plain cast (unchanged): `toInteger(3.9)`=3 truncation preserved,
  a numeric or unknown-typed column never mis-parsed (conservative-None). Applied
  on BOTH renderers: the projection/main path (`to_sql_query.rs`) AND the
  VLP-filter/pattern-comprehension path (`cte_extraction.rs` "Path C", a
  review-caught second-renderer gap). Only CH string-arg calls change. corpus_sweep 0-churn; 2 pre-existing #871
  negative-control goldens updated (`toFloat('1')+toFloat('2')` now
  `toFloat64OrNull('1') + toFloat64OrNull('2')` — the string-literal args are
  genuinely string-typed; the #871 assertion that the OPERATOR stays `+` (not
  concat) still holds); 5 new fail-when-reverted #880 goldens (string-literal →
  OrNull ×2, toString-arg → OrNull, numeric-literal → plain, unknown-column →
  plain, + 1 VLP-filter OrNull). ratchet net-zero; full gate green. Adversarial
  review verdict fix-then-ship (Path-C gap); applied. Known residual (documented
  in #880, NOT a regression — throw→NULL is strictly better): a DECIMAL string
  `toInteger('3.9')` yields NULL on CH vs Neo4j's `3` (Neo4j parses as float then
  truncates); CH `toInt64OrNull` doesn't parse a float string. SQL-shape-verified
  (no live CH).
- 2026-08-02: **P-1 — string `+` concat missed when both operands are
  string-returning function calls → CH Code 43** (branch
  `fix/operand-typing-classifier-871`, closes #871). PR1 of a 3-PR operand-typing
  design cycle (#871 → #880 → #854, all blocked on the same missing primitive:
  no expression-type info at render time). Introduces a conservative render-site
  type classifier `infer_render_type(&RenderExpr) -> Option<RenderType>`
  (`src/sql_generator/emitters/clickhouse/type_inference.rs`) plus a
  Cypher-semantic `FnReturnKind` classifier `function_return_kind()` in
  `function_registry.rs` (single source of truth for function return types; keyed
  by lowercased Neo4j name, unlisted → `Unknown` → `None`). `RenderType` is a
  render-layer superset of `SchemaType` (adds `Number` = int/float-unresolved and
  `List`), deliberately kept out of `SchemaType` so the schema/DDL/serde surface
  is untouched. **Conservative-None invariant:** unknown → `None`, and `None` must
  route to the identical legacy branch — loud errors may only become correct SQL,
  never silent-wrong. #871 fix: widen BOTH concat gates (`is_string_operand` in
  `to_sql_query.rs`, `contains_string_literal` in `render_plan/expression_utils.rs`
  — the latter backs the VLP bound-node WHERE-filter path, a review-caught gap) to
  treat an operand the classifier proves is `String` (a string-returning fn call,
  or a declared string column) as a string operand — so `toString(1)+toString(2)`
  and `toUpper(a)+toUpper(b)` render `concat(...)` instead of the previously-invalid
  `String + String`, on projection, WITH, WHERE, AND VLP-filter paths. Negative
  controls hold: `toFloat('1')+toFloat('2')` / `toInteger('5')+toInteger('10')`
  stay numeric `+` (Float/Integer, not String); `reverse([list])+reverse([list])`
  stays `+` (polymorphic-arg0 classifier → List, not String). `FnReturnKind`
  encodes the CYPHER return semantic NOT the CH mapping (contains/startsWith →
  Bool despite CH `position`/`startsWith`; size/id/timestamp → Int). One existing
  corpus golden improved (#844's `a.code + toString(count(r))` now correctly
  `concat`, its per-arm GROUP BY key unchanged); otherwise corpus_sweep +
  sql_golden 0-churn, ratchet net-zero (schema-agnostic classifier, no axis-flag
  predicates); 13 new classifier unit tests + 5 fail-when-reverted goldens
  (2 concat fixes, 2 numeric negative controls, 1 VLP-filter concat). Adversarial
  review verdict fix-then-ship (widen the 2nd gate); applied. SQL-shape-verified
  against the CH forms the issue cites as accepted (no live CH). Shared infra
  consumed by the pending #880 (OrNull dispatch) and #854 (temporal Date
  epoch-wrap skip) slices.
- 2026-08-02: **#887 Phase 0 — delete test-only `CteStrategy` dispatch cluster**
  (branch `refactor/vlp-phase0-dead-strategies`, #890 / `1c3bce85`). First slice
  of the VLP edge-identity/uniqueness unification
  (`docs/design/VLP_EDGE_IDENTITY_UNIFICATION.md`). Pure dead-code deletion:
  `CteManager::analyze_pattern` (sole builder of the `Traditional / FkEdge /
  MixedAccess / EdgeToEdge / Coupled` `CteStrategy` variants + `::Denormalized`)
  had exactly one caller, inside `#[cfg(test)]` — the live VLP path builds
  `VariableLengthCteStrategy` / `DenormalizedCteStrategy` directly, never through
  the enum. Deleted the enum + dispatch, `analyze_pattern`, the 5 dead strategy
  structs+impls+tests, `get_fk_edge_node_id_column`, `build_where_clause_from_filters`,
  the test-only `CteGenerationContext::with_schema`, and the dead re-export.
  Deadness compiler-verified (construction confined to the test-only factory).
  **−2290 lines**; `corpus_sweep` byte-identical (0 golden churn); ratchet
  `is_denormalized` in cte_manager 13→12 (baseline locked); adversarial review
  APPROVE-0. KEPT: `generate_mixed_*` VLC arms (corpus-empty but reachable, per
  #808/#860). Phases 1–4 (the actual `EdgeUniquenessPolicy` unification + #806/#628
  fixes) remain a design-cycle commitment.
- 2026-08-02: **P-1 — WITH-rename of an UNWIND scalar dropped the `AS` alias in
  the CTE body → `count(y.y)` Code 47** (branch `fix/864-with-rename-unwind-scalar`,
  closes #864). `UNWIND [1,2,3] AS x WITH x AS y RETURN count(y)` rendered an
  invalid `count(y.y)` (spurious property access → ClickHouse Code 47). The issue's
  two stated premises were BOTH wrong (verified by instrumented tracing): the
  analyzer correctly classifies `y` as scalar (`register_cte_entity_types` →
  `define_scalar`) AND the `count(<scalar>)` guard correctly fires
  (`projection_tagging.rs:1341`, rewrites the arg to `ColumnAlias`). The real bug
  is downstream in `build_with_projection_select_items`
  (`with_to_cte/mod.rs:7238`): the UNWIND-alias branch hard-coded `alias.0` (the
  SOURCE name `x`) for BOTH the expression AND the `col_alias`, ignoring
  `item.col_alias` (the exported rename `y`). So the CTE body emitted `SELECT x AS
  x` (then a downstream identity-mismatch check fell back to `SELECT *`), while the
  outer query aliased the CTE `AS y` and referenced `y.y` — which does not exist.
  The `count(y.y)` shape itself is the renderer's normal scalar-CTE-var
  requalification (valid IF the column were named `y`). Fix: honor
  `item.col_alias` for the output column name (`SELECT x AS "y"`), keeping the
  expression as the physical ARRAY JOIN column `x`. One-line change. Passthrough
  (`WITH x` — col_alias == alias.0) is unchanged; only UNWIND-scalar RENAMES
  (all currently broken) are affected → can only fix, not regress. NOT in the
  #592 reverse-mapping/forward-resolution policy-blocked class (doesn't touch
  `define_scalar` property_mapping; the column is a bare ARRAY JOIN column) — a
  plain projection-construction bug, §1.6-rule-6 always-in-scope. corpus_sweep +
  sql_golden 0-churn; ratchet net-zero; new fail-when-reverted corpus golden
  (`test_864__with_rename_of_unwind_scalar_count`, both dialects). Root-cause
  scoping done by an investigation agent (corrected the filed premises);
  SQL-shape-verified (no live CH).
- 2026-08-02: **P-1 — projection pattern-comprehension inner WHERE now applies
  function / IN-list / CASE predicates** (branch `fix/882-inner-where-comprehensive-renderer`,
  closes #882). Follow-up to #878, unblocked by #863's infrastructure. #878 fixed
  the projection-path inner WHERE but used the LIMITED `render_logical_expr_to_sql`
  (no `ScalarFnCall` / `List` / `Case` arm), so `WHERE toLower(v.name)='bob'`,
  `WHERE v.age IN [1,2,3]`, `WHERE CASE …`, and any renderable predicate AND-ed
  with such a term were silently DROPPED (unfiltered set returned — ground-rule-1).
  Fix: `render_target_where_predicate` now delegates to the shared
  `render_target_expr` (generalized from #863's `render_target_projection`), which
  converts LogicalExpr → RenderExpr, remaps the target var → `__tgt`, resolves
  properties via the target node schema, and renders through the EXHAUSTIVE
  dialect-aware `render_expr_to_sql_string` (Path-C renderer, with full IN /
  string-op / CASE / function coverage) — the same renderer #863 proved out for
  projections. WHERE and computed-projection paths are now UNIFIED on one helper +
  one allowlist gate (`is_target_safe_projection`); the limited
  `render_logical_expr_to_sql` (and `is_renderable_target_predicate`) are retained
  ONLY for the count/size correlated path (`render_pc_where_clause`, which has
  multi-hop join semantics). Verified the emitted predicate SQL matches the
  main-query-path renderer (`lower(__tgt.full_name)='bob'`, `__tgt.age IN (1,2,3)`,
  `abs(__tgt.age)>3`). Non-target-alias / bare-variable predicates still safely
  drop (no-filter, never invalid SQL). corpus_sweep 0-churn; the 3 `_dropped_878`
  safe-drop goldens were renamed to `_applied_882` and regenerated to lock the now-
  applied predicates; ratchet net-zero; fail-when-reverted confirmed. SQL-shape-
  verified (no live CH). Removed the now-dead `inner_where_gate_tests` (its gate is
  superseded by the shared `is_target_safe_projection` + `target_projection_gate_tests`).
- 2026-08-02: **P-1 — computed pattern-comprehension projection collapsed to
  `groupArray(1)`** (branch `fix/863-pattern-comp-computed-projection`, closes
  #863). A projection pattern comprehension whose projection was NOT a bare
  property access — e.g. `[(n)-[:FOLLOWS]->(m:User) | m.id * 2]` or
  `[... | toString(m.id)]` — silently collapsed to `groupArray(1)`, dropping BOTH
  the projection expression AND the target-node INNER JOIN (returned an array of
  1s of the right length — ground-rule-1 wrong answer). Root cause:
  `extract_target_info` (`return_clause.rs`) set `target_property` only for a bare
  `PropertyAccessExp`; any computed projection → `target_property = None` →
  `target_join_info = None` in `build_pattern_comprehension_sql` → the `else` arm
  emitted no JOIN and the `GroupArray` arm emitted `groupArray(1)`. Fix: carry the
  full projection as a `LogicalExpr` on a new `PatternComprehensionMeta.target_projection`
  field; a new `render_target_projection` helper converts it to a `RenderExpr`
  (comprehensive `RenderExpr::try_from`), remaps the target var → `__tgt` and
  resolves each property to its db column via the target node schema
  (`m.name` → `__tgt.full_name`) using `map_render_expr`, then renders via the
  EXHAUSTIVE dialect-aware `render_expr_to_sql_string` (Path-C renderer) — NOT the
  limited `render_logical_expr_to_sql` the #878 WHERE path uses (which is why
  scalar functions / CASE now render faithfully here). `target_join_info`'s 3rd
  element became the full `target_prop` SELECT expression (`__tgt.<col>` for the
  bare fast path, or the rendered computed expression), emitted in both JOIN arms.
  **Correctness gate (allowlist, corrected after adversarial review)**: a computed
  projection renders ONLY if every leaf is target-safe — a target-var
  `PropertyAccessExp` / `Literal` / `Parameter` composed through operators /
  functions / CASE / lists (`is_target_safe_projection`). A whole-entity/bare
  variable (`| m`), the correlation var, or any un-joined reference makes it
  unsafe → `render_target_projection` returns `None`, and because a computed
  projection has no `target_property`, `target_join_info` resolves to `None` and
  the builder emits the `groupArray(1)` cardinality form — BYTE-IDENTICAL to the
  pre-#863 behavior, never an out-of-scope identifier. (The first cut used a
  rejection-only gate + a `return None` bail; review found both emitted INVALID
  SQL — bare vars rendered `m AS target_prop`, and the bail diverted to a caller
  path that inlined `groupArray(u.x + v.y)` with un-joined aliases. Corrected to
  the allowlist + no-bail fallthrough above.) Bare property projections keep the
  byte-stable fast path (0 golden churn). corpus_sweep + sql_golden 0-churn;
  ratchet net-zero; 3 fail-when-reverted goldens (arithmetic / scalar-function /
  mapped-property, each locking JOIN + rendered expr) + 2 safe-fallback goldens
  (whole-entity / correlation-var → `groupArray(1)`) + 8 gate unit tests.
  SQL-shape-verified across outgoing / incoming / Either / CASE (no live CH).
  **Follow-ups**: WITH-position computed PC projections use a
  different renderer (separate parity issue); whole-entity / correlation-var PC
  projections still return the pre-existing `groupArray(1)` wrong-shape (unchanged
  from origin, a separate enhancement); #882 (migrate the #878 WHERE path to
  this comprehensive renderer) is now unblocked by the same infrastructure.
- 2026-08-02: **P-1 — projection pattern comprehension silently drops its inner
  WHERE** (branch `fix/878-pattern-comp-inner-where`, closes #878). A PROJECTION
  pattern comprehension with an inner filter — e.g.
  `RETURN [(u)-[:FOLLOWS]->(v:User) WHERE v.age > 3 | v.name]` — returned the
  *unfiltered* set (ground-rule-1 wrong answer): the `WHERE v.age > 3` never
  appeared in the generated SQL. Two root causes, both fixed: (1) the
  RETURN-position rewrite in `return_clause.rs` hardcoded `where_clause: None` in
  the `PatternComprehensionMeta`, discarding the AST WHERE before it could reach
  the renderer; (2) the projection builder `build_pattern_comprehension_sql`
  (`pattern_comprehension_sql.rs`) had no WHERE parameter at all — its
  `branch_where` was populated only from the polymorphic `type_column` / `$any`
  label discriminators. Fix: convert the inner WHERE to a `LogicalExpr` and thread
  it (plus the target variable name, captured via a widened `extract_target_info`)
  through the meta into the builder; render it via a new
  `render_target_where_predicate` that maps the target var → the `__tgt` join
  alias (already joined in each property-projection branch, empty hops → no extra
  JOIN) and resolves properties through the target node schema. A renderability
  gate (`is_renderable_target_predicate`) drops the predicate to `None`
  (preserving pre-#878 behavior — the whole inner WHERE was always absent on this
  path — and never emitting invalid SQL) UNLESS the predicate is BOTH fully
  renderable by `render_logical_expr_to_sql` (comparisons, boolean/arithmetic
  operators, string-op predicates, `IS [NOT] NULL`, `NOT`, property accesses,
  literals, parameters) AND references only the target var. The gate is
  deliberately in lockstep with the renderer's actual capability: the renderer
  has a catch-all that yields an empty fragment for unsupported variants
  (`ScalarFnCall`, `List`/`IN`, `Case`, …), so naively rendering `WHERE v.age > 3
  AND toLower(v.name)='x'` would emit dangling SQL — the gate rejects the whole
  predicate instead. The `size([...WHERE...|proj])` form routes through the same
  builder and is fixed by the same change; the count/correlated path
  (`render_pc_where_clause`) was already correct and is untouched. corpus_sweep +
  sql_golden 0-churn (fix is purely additive — a WHERE appears only when a
  fully-renderable inner predicate exists); ratchet net-zero; new
  fail-when-reverted golden (`pattern_comp_projection_inner_where_878` locks
  `WHERE __tgt.age > 3`) + a base-no-WHERE byte-lock guard + 3 safe-drop goldens
  (function / IN-list / partial-function-conjunct, each byte-identical to base) +
  7 gate unit tests. SQL-shape-verified (no live CH). Adversarial review caught a
  first-cut regression (an alias-only guard that diverged from the renderer,
  emitting dangling SQL for function/IN/CASE predicates) — refixed to the
  renderability gate above. **Follow-up #882**: actually APPLY function / IN-list
  / CASE inner filters (currently dropped) by completing the shared
  `render_logical_expr_to_sql` variant coverage.
- 2026-08-02: **P-1 — IN / NOT IN with a null list element lost three-valued
  logic** (PR #877, branch `fix/855-in-null-3valued`, closes #855). Silent-wrong:
  `3 IN [1,2,null]` returned `false` and `3 NOT IN [1,null]` returned `true`,
  but openCypher's `IN` is three-valued — an unmatched probe against a list that
  contains an unknown (null) is itself `null`. ClickHouse `x IN (…)` / `x IN
  [array]` treats a null element as a plain non-match (→ 0), dropping that.
  **Root cause**: the element-wise OR/AND expansion the render paths already use
  for *non-constant* lists (`x = a OR x = b OR x = NULL`) is three-valued-correct
  on both dialects (a `x = null` / `x <> null` term propagates the unknown,
  verified live on CH), but a *constant* list containing a null was routed to the
  plain infix `IN` instead. Fix: a shared `in_list_has_null_literal` predicate
  detects a `Literal::Null` element and routes the predicate through that same
  expansion — 3 near-identical Path-A sites in `to_sql_query.rs` (extend the
  expansion gate) + Path-C `render_in_list_rhs` in `cte_extraction.rs` (expand
  before the `FunctionMapper::in_list_predicate` value-list). Null-free lists keep
  the byte-stable `IN` form → **0 golden churn** (no corpus golden had an
  `IN (...NULL...)` list predicate); full suite 2226 passing, ratchet green. Rule
  #7 clean (structural match on `RenderExpr`, dialect-neutral `=`/`<>`
  expansion). Live-verified full truth table incl `3 IN [null]`→null and
  nullable-property lists; the issue's `#581` coordination note is obsolete (#581
  closed). Rust unit tests (both paths) + Python `TestInListThreeValuedLogic`
  server-path class (6 tests, pass live). Adversarial review APPROVE-0 (every cell
  re-executed on live CH). **Follow-up #878**: projection pattern comprehension
  `[(a)-[:R]->(b) WHERE <pred> | b.prop]` silently drops the inner WHERE —
  `build_pattern_comprehension_sql` has no param for `pc_meta.where_clause`
  (distinct code path from the size()/count forms that do thread it). — DONE (see
  #878 entry above).
- 2026-08-02: **P-1 — exponentiation `^` verified fixed, #861 closed.** #861
  (filed pre-#862 as a Path-A infix-`^` residual) was already fully resolved by
  #862: all three Path-A `op_str` sites are guarded by `render_exponentiation` →
  `FunctionMapper::power` → `POWER(...)`, matching Path C; live CH exec of
  `POWER(POWER(2,3),2)` = 64 is clean (no Code 62). The issue's secondary
  associativity concern is spec-compliant, not a bug: the upstream openCypher BNF
  defines `<arithmetic factor> ::= <arithmetic unary> | <arithmetic factor>
  <circumflex> <arithmetic unary>` (left-recursive → left-associative), so
  `2^3^2` = `(2^3)^2` = 64 is correct-by-spec. Verify-and-close only (no code
  change); PRIORITIES already logged #862.

- 2026-08-02: **P-1 — #844 undirected-union buried grouping key loses per-arm
  origin/dest flip** (branch `fix/844-buried-union-groupby-key`, closes #844).
  Follow-up to #637. A grouping key BURIED inside an aggregate-bearing RETURN
  item on an undirected (bidirectional-union) denorm match — e.g.
  `RETURN a.code + toString(count(r))` — silently under-counted: both UNION arms
  baked the origin column instead of arm0=origin / arm1=dest, so destination
  appearances were never grouped. **Root cause was NOT the filed location**
  (`return_clause.rs build_union_with_aggregation`, which this shape never
  reaches). The key is globally property-mapped to one physical column
  (`r.origin_code`) at `group_by_builder.rs:169` BEFORE the union split; the
  bare-key path recovers the flip via its standalone non-agg SELECT item, but the
  buried key is filtered out of per-branch projection (`to_sql_query.rs:3744`) and
  re-emitted identically in both arms. Fix: `build_branch_inner_select_with_own_items`
  computes a per-arm key-column override by structural correspondence
  (`corresponding_branch_subexpr`) between the outer/global item tree and the
  branch's own item tree, applied as a value-only substitution in
  `build_union_inner_select`'s grouping-key emission. Gated by 5 stacked
  conditions → empty (no-op) for the bare-key path, directed/non-union,
  non-denorm schemas, and arm0. corpus_sweep + sql_golden 0-churn; ratchet
  net-zero; new fail-when-reverted golden (buried + bare-key byte-lock guard) +
  unit test for the correspondence helper. SQL-shape-verified (no live CH).
  **Follow-up #876**: expression-WRAPPED buried keys (`toUpper(a.code)`,
  `coalesce(a.code,'x')`, CASE) still drop the flip (gate excludes non-bare keys)
  — pre-existing, filed separately.
- 2026-08-02: **P-1 — literal `?` in a string broke remote execution** (PR #874,
  branch `fix/872-question-mark-escape`, closes #872). Any Cypher query whose
  rendered SQL contained a literal `?` — a string literal like `'why?'`, a regex
  `=~ 'a?c'`, or a `(?i)` inline flag — failed at execution with
  `invalid SQL: unbound query argument`. The translation was correct; the
  clickhouse-rs `Client::query(sql)` treats `?` in the SQL template as a
  bind-parameter placeholder (and `?fields` specially), erroring if no `.bind()`
  supplies a value. ClickGraph never parameterizes — it inlines all literals — so
  every `?` should reach ClickHouse verbatim, yet the crate consumed it. The
  crate path is the DEFAULT (`ch_summary == false`), so server, Bolt, `cg query`,
  and embedded-remote were all affected. Fix: escape `?` → `??` (the crate's own
  literal-`?` escape, collapsed back to a single `?` by its template scanner)
  immediately before `Client::query`, on both crate-path sites (`execute_json`,
  `execute_text`) in `src/executor/remote.rs`. The doubling is an exact,
  reversible transform (a `?`-run of any parity round-trips; `?fields` →
  `??fields` → literal). The direct-HTTP path (`execute_json_via_http`, gated on
  `CLICKGRAPH_METRICS_CH_SUMMARY`) sends the raw body and is deliberately left
  untouched. Scope verified: chdb (`session.execute`, C FFI) and Databricks (SQL
  in a JSON REST body) do not parse `?` placeholders — unaffected; the other
  `client.query()` sites render only schema-controlled identifiers/DDL, no user
  `?`. Verified end-to-end on a live ClickGraph server (`'why?'`→`why?`,
  `replace('a?b','?','!')`→`a!b`, multi-`?`, regex `=~`, graph queries
  unregressed; pre-fix binary still fails). Rust unit tests prove the escape
  doubles every `?` AND that a raw `?` trips the crate's real
  `SqlBuilder::finish()` while the escaped form does not; Python integration adds
  a `TestQuestionMarkInStringLiterals` server-path regression class. Adversarial
  review APPROVE-0 (escape correctness proven from crate source for odd runs +
  `?fields`; no missed user-SQL path). Ratchet/clippy/fmt clean; full suite green.
- 2026-08-02: **P-1 — `range()` with a negative step dropped the final element
  (silent)** (PR #869, branch `fix/range-negative-step`). Cypher
  `range(start, end, step)` is inclusive of `end` in BOTH directions; CH
  `range()` is exclusive, so the `range` `arg_transform` bumps the end bound to
  re-include it — but the bump was a hardcoded `+ 1`, correct only for ascending
  ranges. With a negative step the sequence descends and the inclusive bump must
  be `- 1`; the `+ 1` pushed the end past the last element and CH's exclusive
  bound dropped it. Silent wrong data: `range(5,1,-1)` → `[5,4,3]` (Neo4j
  `[5,4,3,2,1]`), `range(10,1,-2)` → `[10,8,6,4]` (`[10,8,6,4,2]`). Fix: choose
  the bump direction at SQL-eval time — `end + if(step < 0, -1, 1)` — for the
  3-arg form; the step may be a negative literal or a runtime expression. The
  2-arg form (default step +1) keeps its own `+ 1` arm, so its SQL and the
  existing `fn_range` golden stay byte-identical. Direction-mismatch cases
  (`range(1,5,-1)`, `range(5,1,1)`) still yield `[]` — CH `range()` returns empty
  when the step sign disagrees with start/end, preserved by the ±1 bump.
  Databricks `sequence()` is inclusive both directions, left untouched.
  Adversarial review APPROVE-0 — stress-tested the reachability edge (ranges
  where `end` is not an exact step multiple, e.g. `range(1,9,3)`=`[1,4,7]`,
  `range(1,10,3)`=`[1,4,7,10]`, descending mirrors): the ±1 bump can never
  over/under-shoot because on an integer grid there is no other grid point in the
  half-open `[end, end±1)` interval. New `fn_range_step` golden (both dialects) +
  registry unit test; ratchet passes; full suite green; 0 existing-golden churn.
- 2026-08-02: **P-1 — negative-index list slicing returned wrong elements
  (silent)** (PR #867, branch `fix/list-slice-negative-index`). Cypher list
  ranges allow negative bounds counting from the end (`list[-2..]` = last two)
  and clamp out-of-range bounds; both SQL-emission paths (Path A
  `RenderExpr::to_sql`, Path C `render_expr_to_sql_string`) applied the
  0→1-based `from + 1` offset shift blindly to every bound, so a negative offset
  landed at the wrong place on CH `arraySlice` / Spark `slice`. Silent wrong
  data, not an error: `[1,2,3,4,5][-2..]`→`[5]` (Neo4j `[4,5]`),
  `[-1..]`→`[]` (`[5]`), `[1..-1]`→`[]` (`[2,3,4]`), `[..-1]`→length `-1`
  (`[1,2,3,4]`). The array-**index** path (`list[-1]`) already normalized
  negatives; the **slice** path never did. Fix: normalize each non-literal /
  negative bound to `i >= 0 ? i : greatest(len + i, 0)`, where `len` is the
  dialect's array-length call. That length spelling is the only dialect-specific
  piece — CH `length` is overloaded for arrays+strings, Spark reserves `length`
  for strings and needs `size` for arrays — so it routes through a new
  `FunctionMapper::array_length` (Rule #7), not inline branching. Statically
  non-negative integer literals bypass normalization → every positive-slice
  golden byte-identical (0 churn). Shared helpers `normalize_slice_bound` /
  `is_nonneg_int_literal` live in `to_sql_query.rs`, reused by Path C so both
  stay in lockstep. Live-verified against CH: 24-case matrix (positive, negative
  from/to, both-negative, over-negative, from>=to, single-bound `[from..]` /
  `[..to]`, empty, column-valued arrays, nested slices, expression bounds,
  slice-in-expr) all match Neo4j; Path C confirmed live via WITH-barrier CTE.
  Adversarial review APPROVE-0 (float bounds `[1.5..]` loud Code 43 = matches
  Neo4j integer-only, not a regression; array re-eval in the guard is cosmetic
  only). +1 golden (both dialects), +2 mapper unit tests; ratchet passes; full
  suite green.
- 2026-08-02: **P-1 — `count(<scalar>)` crash fixed** (PR #865, branch
  `fix/count-scalar-missing-label`). `count(x)` where `x` is a scalar variable
  (UNWIND element, WITH-scalar passthrough, or parameter) crashed loudly in
  ProjectionTagging with `Missing label for node \`x\`` — the count-arg tagging
  path unconditionally rewrites `count(n)` → `count(n.<id_column>)` (correct
  OPTIONAL-MATCH NULL semantics) and called `get_label_str()` on the scalar,
  which has no label. `sum`/`collect`/`min`/`count(*)` were all fine — only the
  count-node-id rewrite has this assumption. Fix: in the count-tagging branch,
  detect a scalar arg via `plan_ctx.lookup_variable(x).is_scalar()` and rewrite
  the arg `TableAlias(x)` → `ColumnAlias(x)` (preserving DISTINCT) — renders to
  the identical bare `x` but dodges the render-phase `AggregateFnCall::try_from`
  fail-fast that (correctly) rejects a bare `count(TableAlias)` node var. Review
  found a BONUS: on main the mixed case silently emitted a WRONG `count(*)` for
  the scalar (not just the loud crash) — so this also closes a silent-wrong.
  Live-verified: `count(x)`=3 (null-skipping), `count(DISTINCT)` dedup=2, mixed
  `count(one),count(u)`=5,5 (scalar→`count(one)`, node→`count(u.user_id)` in one
  query — guard fires only for scalars), OPTIONAL `count(p)`=0 for unmatched
  (node counts unregressed), `count(id(u))` #539 path intact. Adversarial review
  APPROVE-0 (is_scalar precise enum match — no node/rel misfire; column-name
  collision tested clean). +1 golden (both dialects), 0 existing-golden churn.
  Out-of-scope sibling filed → **#864** (scalar RENAMED across a WITH barrier →
  spurious `count(y.y)`, post-WITH resolution family). Also filed during the hunt:
  **#863** (pattern-comprehension COMPUTED projection collapses to `groupArray(1)`,
  dropping the expr + target JOIN — pre-existing, silent-wrong).
- 2026-08-02: **P-1 — exponentiation operator `^` supported end-to-end** (PR
  #862, branch `fix/861-exponentiation-power`, closes #861). Corrects the
  original #861 filing: `^` did not render wrong on Path A — it **never parsed
  at all**. `parse_multiplicative_expression` handled only `*`/`/`/`%`, so any
  query with `^` failed with `Unparsed input`; the operator enum, precedence
  table, and all render sites were unreachable dead code, and a
  `#[cfg(test)]`-only helper (`parse_operator_symbols`) gave false confidence.
  Fix: new `parse_exponent_expression` tier between multiplicative and unary,
  faithful to the checked-in openCypher grammar (`<arithmetic factor> ::=
  <arithmetic unary> | <arithmetic factor> <circumflex> <arithmetic unary>`) —
  `^` binds tighter than `*`/`/`/`%`, looser than unary sign, LEFT-associative
  (`2^3^2` = `(2^3)^2` = 64, per the repo grammar; not the right-assoc math
  convention). Render: neither CH (Code 62 on bare `^`) nor Spark has infix `^`;
  both accept ANSI `POWER(base, exp)`. New `FunctionMapper::power()` (shared
  default — Rule #7) routes the 3 `to_sql_query.rs` infix sites + the
  `pattern_comprehension_sql.rs` site; Path C already emitted POWER. Live-
  verified against CH: `2^3, 1+2^3, 2^3*4, 2^3^2, -2^2` = 8, 9, 32, 64, 4.
  Zero golden churn (`^` was unparseable, so no existing golden used it); +1
  golden (both dialects), +4 parser tests, +2 mapper tests; ratchet passes.
  Adversarial review APPROVE-0 (all 5 render paths audited, no reachable infix
  fallback for `^`, existing-operator precedence unregressed). NOTE surfaced,
  not fixed: `groupArray(1)` drops the projection for *computed* pattern-
  comprehension expressions (`[(n)-[]->(m) | m.id * 2]`) — pre-existing on main,
  file separately.
- 2026-08-02: **P-6 hygiene — #808 deleted the structurally-dead VLP recursive
  generators (mixed arms kept)** (branch `fix/808-dead-vlp-recursive-generators`).
  Follow-up to #606/#807. Adversarial review split the node-unique generators:
  the fully-`denormalized` arms (intercepted upstream by `DenormalizedCteStrategy`,
  `cte_manager/mod.rs:3261`) and the `heterogeneous-polymorphic` recursive arm
  (superseded by the retained `generate_heterogeneous_polymorphic_sql` early-return)
  are structurally unreachable → DELETED, along with the 2 helpers they orphaned
  (`generate_polymorphic_edge_filter_intermediate`, `map_denormalized_property`).
  The `mixed` arms are reachable by construction (`new_mixed`, `mod.rs:3288`) and
  only corpus-empty → KEPT, deferred to option-(b) coverage-first per #808 (deleting
  them would silently reroute a mixed VLP onto the standard arm, unverifiable without
  live CH). Empirically re-confirmed (dispatcher fired 410× in corpus_sweep, the
  deleted arms 0×). Zero behavior change: corpus_sweep + sql_golden 0-churn; ratchet
  baseline improved (−2 in-file axis-flag counts). #808 stays open for the mixed
  slice.
- 2026-08-02: **P-1 — preserve parens on a lower-precedence LEFT operand** (PR
  #859, branch `fix/858-left-parens`, closes #858). Silent-wrong arithmetic on
  main: `(1+2)*3` rendered `1+2*3` = 7 (Neo4j 9), `(5-3)/2` → `5-3/2`, etc. —
  `render_expr.rs` had `needs_right_parens` but no left equivalent, so a
  parenthesized lower-precedence left operand lost its grouping. Fix: new
  `needs_left_parens` (parens iff left-operand arithmetic precedence STRICTLY <
  outer; equal precedence stays bare by left-associativity). Applied at the 3
  Path A binary-render sites + Path C (`cte_extraction.rs`), whose arithmetic
  arms had NO parenthesization at all (both sides missing) — now routed through
  `needs_left_parens`/`needs_right_parens`. Live-verified all sign/precedence
  combos incl. modulo (`%` is same-prec as `*`/`/` and left-assoc on CH, so
  equal-prec-no-parens is safe — checked independently + by review), mul/div
  chains, intDiv interaction (`(7/2)*4`→`intDiv(7,2)*4`=12), deep nesting, column
  arithmetic. 0 corpus/golden churn (latent hardening). New `arith_left_parens`
  golden (both dialects) + 5 `needs_left_parens` unit tests. Adversarial review
  APPROVE-0 (every associativity claim live-verified). Gate: fmt · clippy · 1632
  lib · 250 golden · corpus + ratchet net-zero. **Follow-up filed #861**
  (exponentiation `^` renders infix on Path A → CH Code 62; Path C already emits
  `POWER`; pre-existing, + right-assoc-left-parens caveat if fixed).

- 2026-08-02: **P-1 — integer-constant division truncates toward zero** (PR
  #857, branch `fix/847-intdiv-literal`, closes the bounded half of #847).
  Cypher `int / int` truncates toward zero (`7/2 = 3`, `-7/2 = -3`); CH/Spark
  `/` is always float, so `7/2` returned `3.5`. Fix (Rule #7): when BOTH
  operands are integer CONSTANTS (integer literal or the parser's `-n` negation
  form `Subtraction(0, n)`), emit `intDiv(a, b)` (CH) / `div(a, b)` (Spark) via
  new `FunctionMapper::integer_division`. New `is_integer_constant` (pub(crate),
  conservative — literals + `0-n` only, never misclassifies `5-3`/`8/(4-2)`) +
  `render_integer_division` at the 3 Path A operator sites (alongside
  `render_interval_arithmetic`); Path C (`cte_extraction.rs`) mirrors via the
  shared helper. Bounded: column operands aren't typeable at render time (schema
  carries no column types) so `u.a/u.b` stays `/` — residual kept on #847. Float
  operands correctly stay `/`. Live-verified all 8 sign combos + float
  non-regression + Path A/C. 0 corpus/golden churn (latent hardening). New
  `int_division_literals` golden (both dialects). Adversarial review APPROVE-0
  (float non-regression + false-positive boundary both independently
  live-verified; Databricks `div(a,b)` call-form confirmed valid via Spark
  `IntegralDivide` source). Gate: fmt · clippy · 1626 lib · 249 golden · corpus
  + ratchet net-zero. **Two bugs filed from the same hunt:** #854 (temporal
  component/arithmetic on native Date columns → Code 43, wrap_epoch_millis_arg
  assumes epoch-millis BIGINT; design-cycle, arithmetic half in `to_sql_query.rs`),
  #855 (three-valued IN/NOT IN with a null list element returns false/true not
  null), and **#858 (HIGH-IMPACT silent-wrong: parens dropped on a
  lower-precedence LEFT operand — `(1+2)*3` → 7 not 9; root = missing
  `needs_left_parens` in `render_expr.rs`; clean fix, strong next pick)**.

- 2026-08-02: **P-1 / SQL-IR — Path C (CTE-body) list literal + subscript
  rendering** (PR #853, branch `fix/path-c-list-subscript`). Loud bug (CH Code
  43) in `render_expr_to_sql_string` (`cte_extraction.rs`), the CTE-build-stage
  renderer for per-arm WHERE predicates in multi-type / undirected UNION CTEs —
  the last of the #850-audit siblings. Two defects vs canonical Path A: (1) the
  `List` arm emitted a TUPLE `(a, b, c)` — CH `arrayElement`/`length`/`has`
  reject tuples (Code 43), so `[1,2,3][i]`/`size([1,2,3])` in a multi-type CTE
  WHERE crashed; (2) the `ArraySubscript` arm emitted raw `arr[index]` with no +1
  offset (off-by-one) and no null-safety. Fix mirrors Path A: `List`→array
  literal via `array_literal`; `ArraySubscript`→1-based offset +
  `array_element_or_null` (#850). **New `FunctionMapper::in_list_predicate`
  (Rule #7, ratchet net-zero, shared trait default)** renders the IN operator's
  list RHS as a paren VALUE-LIST `x IN (a, b)` on BOTH dialects — NOT an array:
  a heterogeneous CH array literal (id column `toString`-wrapped) fails
  NO_COMMON_TYPE (Code 386), while SQL `IN (...)` coerces per-element; Spark
  needs a value-list too. **Adversarial review caught a real regression in the
  first cut** (routing IN through the array form → Code 386, working→broken,
  live-proven); the redesign to always-value-list both fixes it AND matches main
  byte-for-byte → **ZERO corpus churn vs main**. Reviewer also confirmed the
  value-list beats an OR-expansion (which ALSO fails Code 386 on
  `UInt64col = toString(col)` — only IN's per-element coercion tolerates the
  heterogeneous mix). Live-verified: subscript in-bounds/OOB→NULL/negative, IN,
  NOT IN, empty IN (→FALSE), size(list) all execute + agree with Path A.
  2 new sql_ir goldens (`multi_type_where_list_subscript`/`_in_list`, both
  dialects) + 2 mapper unit tests. Re-review APPROVE-0. Gate: fmt · clippy · 1626
  lib · 250 golden · corpus + ratchet net-zero. **The `cte_extraction.rs:1904`
  sibling from the #850 audit is now CLOSED** — the empty-list-default + Path C
  loud-crash families are both fully resolved.

- 2026-08-02: **P-1 — `head([])`/`last([])` on empty list return `null` (was
  ClickHouse type default)** (PR #851, branch `fix/head-last-empty-null`).
  Direct sibling of #850, same openCypher fidelity class. `head`/`last` on an
  EMPTY list must return `null` (Neo4j) but lowered to CH `arrayElement(list, 1)`
  / `arrayElement(list, -1)`, which return the element type DEFAULT (`0`/`''`)
  on an empty array. Fix: the `head`/`last` CH function-registry mappings now use
  `arrayElementOrNull` (the accessor #850 added) instead of `arrayElement`;
  Databricks unchanged (`element_at` already NULL-on-OOB, byte-identical).
  Completeness (self + adversarial review, live-verified): the empty-list
  wrong-default family is now CLOSED — `head`/`last` (this PR) + subscript `[i]`
  (#850); `tail([])` correctly returns `[]` not null (arraySlice, left); the two
  internal `array_element()` uses (`select_builder.rs:3297` path_relationships[1],
  `plan_builder_utils.rs:4033/4061` groupArray-head flattening) are
  always-non-empty machinery, correctly left. Live-verified (empty→NULL,
  non-empty→first/last, literal lists, null propagation + coalesce, nested
  head(tail([]))→NULL). 1 CH golden churn (`fn_head_last`), 0 Databricks; new
  `fn_head_last_empty` golden. Adversarial review APPROVE-0. Gate: fmt · clippy ·
  1624 lib · 248 golden · corpus + ratchet net-zero.

- 2026-08-02: **P-1 — out-of-bounds list index returns `null` (was ClickHouse
  type default)** (PR #850, branch `fix/oob-list-index-null`). Silent-wrong
  openCypher fidelity bug from the same function/operator-fidelity vein as
  #848/#847: Cypher `list[i]` with an out-of-range index returned CH's element
  type DEFAULT (`0`/`''`) instead of `null` — and `[0,1,2][10]`→`0` is
  indistinguishable from a real `0` element. Fix (Rule #7 dispatch): new
  `FunctionMapper::array_element_or_null(arr, idx)` — CH `arrayElementOrNull`
  (NULL on OOB), Databricks `element_at` (already NULL on OOB, byte-identical to
  the prior accessor). The `RenderExpr::ArraySubscript` numeric-index arm
  (`to_sql_query.rs`) routes through it; the hardcoded `get_current_dialect()`
  branch collapses into the mapper (ratchet NET-NEGATIVE — one axis token
  removed). Untouched: in-bounds/negative indices, string-literal map-key access
  (`arr['key']`), and the internal `arrayElement(groupArray(...), 1)`
  head-extraction (always non-empty). Reachability audit (self + adversarial
  review, live-verified): the only reachable user-facing subscript is Path A;
  Path C (`cte_extraction.rs:1904` raw `{}[{}]`) is a LOUD Code-43 crash on
  array columns (list-literal-as-tuple + off-by-one), a DIFFERENT pre-existing
  bug — not the silent-type-default family, correctly left. Golden churn is
  behavior-identical: `type(r)` over a VLP path lowers to `path_relationships[1]`
  (always in-bounds index-1), so 13 corpus + 4 sql_ir CH goldens shift
  `arr[1]`→`arrayElementOrNull(arr,1)`; **0 Databricks churn**. New
  `list_index_out_of_bounds` golden + mapper unit tests. Adversarial review
  APPROVE (every claim live-verified: OOB both ends/empty→NULL, in-bounds +
  negatives identical, nullable cascade safe through arithmetic/cmp/IN/GROUP
  BY/ORDER BY/DISTINCT-tuple/nested-subscript, scope-leak clean). Gate: fmt ·
  clippy · 1612 lib · 244 golden · corpus + ratchet net-zero. **Two sibling
  fidelity bugs noted for a follow-up (same class, not filed yet):** `head([])`/
  `last([])` on an empty list → `0`/`''` (should be `null`); the
  `cte_extraction.rs:1904` multi-type-branch subscript (loud Code 43 today).

- 2026-08-01: **#637 — implicit GROUP BY drops grouping keys buried inside
  aggregate-containing items (RETURN + WITH barriers)** (`fix/637-buried-grouping-keys`).
  A grouping key buried inside a RETURN/WITH item that ALSO contains an aggregate
  (`RETURN a.user_id + count(b)`, `RETURN a.city + ':' + toString(count(b))`,
  `WITH a.user_id + count(b) AS x`) was dropped → no GROUP BY emitted → ClickHouse
  Code 215 NOT_AN_AGGREGATE (silent wrong buckets on lenient backends). Root cause
  was **independent aggregate/non-aggregate split sites across phases**, each
  keying GROUP BY on whole aggregate-FREE items only: analyzer
  `group_by_building.rs` (RETURN barrier) and render `with_to_cte/mod.rs:~7852`
  (WITH barrier). Fix: one shared exhaustive `collect_grouping_keys` in
  `logical_expr/visitors.rs` (built on `HasAggregateCheck`/`walk_expression`)
  returning the **maximal aggregate-free sub-expression(s)** that reference a
  column/alias; routed through both barriers; the RETURN-barrier's incomplete
  local `contains_aggregate` (missed the legacy `Operator` variant + array/map
  containers) retired in favor of `HasAggregateCheck`. Maximal-subtree (not
  leaf-fragment) semantics keeps the existing `CASE…END`/`u1.name` corpus grouping
  keys byte-identical AND renders valid CH (`GROUP BY concat(a.city, ':')` matches
  the SELECT's non-aggregate operand). Behavior-preserving split: aggregate-free
  whole items pushed as before (incl. constant keys, `RETURN 'all_users', count(n)`
  → `GROUP BY 'all_users'`), buried keys added; deduped structurally. **0 corpus
  churn** (1,229 queries × 2 dialects — verified independently + by Explore agent;
  no corpus query mixed a column ref with an aggregate in one item). Gate: fmt ·
  clippy clean · full lib+integration+doctests · corpus_sweep + sql_golden (+3 new
  #637 goldens, fail-when-reverted) 0 churn · ratchet net-zero. No live CH in env —
  correctness bar is SQL shape + byte goldens + full gate (the required
  `GROUP BY a.id` with `a.id + count(...)` in SELECT is standard SQL).
  **THIRD SITE DEFERRED:** the UNION-return builder `return_clause.rs`
  `build_union_with_aggregation` (~741) has the same buried-key gap, but a correct
  fix there needs additional inner-UNION projection plumbing (the collected
  grouping expr must reference a column the inner `__union` actually projects) — an
  isolated `collect_grouping_keys` swap is **inert** (byte-identical to main;
  verified via branch-vs-main diff on the `#503` denorm shape). Filed as
  **follow-up #844**; NOT fixed here to keep the change honest and byte-locked.
  Adversarial review (general-purpose subagent): SUBSTANTIVE COUNT 1 (the missing
  site-3 lock), which on follow-through revealed the site-3 change was inert — hence
  the deferral. **Closes #637 (RETURN+WITH); also closes #600** (sub-defects 2
  `name`→`full_name` inline-map WHERE + 3 stDev-post-WITH were already fixed on main
  via #638/#551; sub-defect 1 == #637, now fixed for RETURN+WITH).

- 2026-08-01: **P-1 — `round()` matches Neo4j semantics (was ClickHouse banker's
  rounding)** (PR #848, branch `fix/round-neo4j-half-up-fidelity`). Silent-wrong
  openCypher fidelity bug from the same live hunt: `round`→CH `round` = HALF_EVEN
  (`round(2.5)=2`, `round(0.5)=0`). Verified against Neo4j 5.25
  `CypherFunctions.java`: Neo4j `round()` is TWO branches — 1-arg + 2-arg-`0` use
  `Math.round`=`floor(x+0.5)` (ties toward +∞), 2-arg d≠0 uses
  `BigDecimal.setScale(d, HALF_UP)` (away-from-zero on the shortest decimal
  string). New dialect helper `round_half_up_sql` (common.rs), routed Path A + C
  per Rule #7: CH 1-arg/prec-0 = `floor(x+0.5)`; CH 2-arg = decimal-domain HALF_UP
  via `toDecimal128(toString(x),18)` with a decimal `+0.5` (a Float64 0.5 promotes
  the product back to float → ties collapse down) and a `1e15` lazy-`if` guard
  against Decimal(38,18) overflow (exact — Float64 has no fractional bits past
  2^52 so round(x,d)==x there, as Neo4j returns); 3-arg explicit-mode falls
  through to CH native → LOUD Code 42 (not silent). Databricks byte-identical
  (Spark round already matches Neo4j). TWO rounds of adversarial review vs the
  Neo4j reference corrected the initial away-from-zero formula (wrong on negative
  ties) then a float-0.5 promotion bug (wrong at magnitude/precision). Live sweep
  (negatives/ties/prec-0/decimal/overflow/NULL/columns/WHERE-CTE) all match Neo4j;
  5 unit + 1 golden test assert correct values. Gate: fmt · clippy · 1611 lib · 244
  golden · corpus byte-identical (0 churn) · ratchet net-zero.


- 2026-08-01: **P-1 — OPTIONAL MATCH over FK-edge-to-node table drops unmatched
  anchor rows** (PR #845, branch `fix/optional-fk-edge-anchor-inversion`). Silent
  DATA LOSS found via a live silent-wrong bug hunt: `MATCH (u:User) OPTIONAL MATCH
  (u)-[:AUTHORED]->(p:Post)` returned 5 rows not 6 — post-less users vanished. The
  FROM anchor inverted to `FROM posts LEFT JOIN users` (mandatory `u` on the
  nullable side). Trigger: `AUTHORED` is an FK-edge whose edge table IS the to-node
  table (`table: posts`, `to_node: Post`) → `FkEdgeJoin{join_side:Left}`, whose
  natural FROM node is the RIGHT (optional) node, so `select_anchor` rooted FROM at
  the optional side; latent under non-optional (INNER symmetric), data loss under
  OPTIONAL/LEFT JOIN. Fix (3 files, schema-catalog dispatch per Rule #7, ratchet
  net-zero): new `JoinStrategy::natural_from_node_position()` (pattern_schema.rs);
  "signal 2" in inference.rs re-roots FROM at the required node when
  `natural_from == Some(Right)` && right-optional && left-required (only
  `FkEdgeJoin{join_side:Left}`); generalized the join_builder.rs FK-edge
  phantom-join dedup (skip an input rel join duplicating an edge already under a
  NODE-connection alias, guarded to keep two-hop self-chains + `pre_filter` named
  rels). Live-verified (6 rows w/ Eve NULL; LIKED/non-optional/reverse/self-ref/
  polymorphic all correct); `test_nested_optional_matches` golden had DROPPED the
  mandatory users table (real data loss) — now preserved. 8 goldens, +1 regression
  test. Adversarial review APPROVE-0 (both guards stress-tested live incl. an
  over-fire probe). **Two secondary silent-wrong findings from the same hunt
  (Cypher function-semantics fidelity):** (1) `round()` HALF_EVEN-vs-Neo4j —
  **FIXED #848** (see entry above); (2) integer division `7/2`→3.5 (Cypher int/int
  should be 3 via intDiv) — **FILED #847** (design-cycle: needs operand type
  inference in `Operator::Division`, column operands untypeable without schema
  column types).


- 2026-08-01: **SQL-IR Phase 2 — route Path C `ReduceExpr` through `reduce_fold_sql`**
  (PR #842, branch `refactor/sql-ir-path-c-reduce-fold-dialect`). Another of the
  independent Path-C drift slices the §3.5 investigation flagged as shippable
  without the full (design-cycle) C→A collapse — and the one genuine renderer leaf
  an empirical re-scan of all 1,119 Databricks goldens turned up after the "clean
  leaf pool exhausted" call (the multiIf/toFloat64/splitByChar/JSONExtract golden
  hits are all schema-config raw SQL, already dispositioned; `arrayFold` is real
  renderer output). Path C (`cte_extraction.rs::render_expr_to_sql_string`,
  CTE-build stage) hardcoded CH `arrayFold((acc, x) -> expr, list, init)` for
  `RenderExpr::ReduceExpr`, while Path A (`RenderExpr::to_sql`) already routes the
  identical strings through `common::reduce_fold_sql` (→ Spark `aggregate(list,
  init, (acc, x) -> expr)` on Databricks). Fix: added the one missing sibling
  re-export (`reduce_fold_sql` to `emitters/clickhouse/mod.rs`) + routed Path C's
  arm through it; `init_cast` Int64-wrapping preserved ahead of the call. CH
  byte-identical (helper default arm = same spelling, arg order 1:1); **0 golden
  churn** — no corpus query reaches ReduceExpr via the CTE-build path (the only
  corpus `reduce()` goes through Path A), so latent correctness hardening, same
  profile as #815. New `reduce_fold_sql_tests` module locks both dialect spellings.
  Gate: fmt · clippy · 1606 lib (+2) · corpus_sweep + sql_golden byte-identical ·
  ratchet net-zero. Adversarial review APPROVE-0 (byte-identity, arg order,
  init_cast, re-export reachability, churn honesty all independently verified).
  **Remaining Path-C hardcoded arm:** `POWER` (Exponentiation) at
  `cte_extraction.rs:1750` — parser-unreachable dead code (§6/P-6), zero urgency.


- 2026-07-30: **#689 bug 1 — heterogeneous from-side-polymorphic VLP recursive
  CTE joins the right end table** (#828, `c013c07a`). A directed VLP over a
  from-side-polymorphic edge (MEMBER_OF: `member_type ∈ {User, Group}`, target
  fixed = Group) emitted a malformed `WITH RECURSIVE`: the recursive arm joined
  the START table (`ds_users`, no `group_id` → CH 500) via the #142
  `recursive_end_table` heuristic, and reused the base `member_type='User'`
  filter (Group→Group hops never traversed). Fix gates both on a new narrow
  `is_from_side_polymorphic_cross_type` (cross-table + from-side label present +
  to-side label absent) → recursive arm uses `end_node_table` (ds_groups) + END
  label (`member_type='Group'`); base arm unchanged. Reviewer confirmed the gate
  is STRUCTURALLY safe (fixed target ⇒ end-type intermediates ⇒ END→END
  recursion, so no such shape ever needs start-table recursion) — #142 REPLY_OF
  (no from_label_column), complex-12 (multi_type_vlp_joins.rs), and the
  heterogeneous generator (`to_label_column.is_some()`) are all excluded by
  construction. Consolidated base+recursive filters onto one
  `generate_polymorphic_edge_filter_with_from_label(override)` (net −1
  `from_label_column` read). Golden churn: 14 data_security files, each a 2-line
  delta (`ds_users`→`ds_groups`; recursive `member_type` `'User'`→`'Group'`), 0
  outside `corpus/data_security/`. Unit test fails-when-reverted (both edits);
  live oracle via Group→Group fixture chain (User_5 → Group_5/10/15). Ratchet +1
  `to_label_column` (justified narrow gate). Review APPROVE-0. **Bug 2 (fixed hop
  to polymorphic target → triplicated identical UNION arms) split to #827** —
  design-cycle (type-inference `$any` candidate over-fan-out ignoring
  `to_label_values` + render table→label reverse-lookup picks alphabetically-first).

- 2026-07-30: **SQL-IR Phase 2 step-4 slice — `quote_identifier` routed through
  the dialect layer** (branch `refactor/sql-ir-path-c-quote-identifier-dialect`).
  First of the independent Path-C drift slices the §3.5 investigation flagged as
  shippable without the full (design-cycle) C→A collapse. Path C
  (`cte_extraction.rs`, CTE-build stage) quoted special-char identifiers via
  `common.rs::quote_identifier`, which hard-coded backticks for BOTH dialects;
  Path A (final SELECT) uses `FunctionMapper::quote_alias` (CH `"x"`, Spark
  `` `x` ``). On ClickHouse a single query therefore emitted BOTH `` t2.`id.orig_h` ``
  (CTE body) and `t1."id.orig_h"` (SELECT) for the same column — valid CH, no
  runtime bug, but exactly the dialect-routing drift the SQL-IR track targets (and
  wrong SQL for a future Postgres/DuckDB dialect). Made `quote_identifier`
  dialect-aware (route special-char names through `quote_alias`, plain names stay
  bare); `json_builder.rs::quote_column_name` (parallel column-*ref* quoter)
  delegates to it. `quote_json_key` untouched — its backticks are a load-bearing
  JSON key (verified live on Databricks). The one empirically-reachable C drift
  item (23 backtick special-cols in committed CH goldens); the hardcoded-arm
  (`POWER`/`arrayFold`/CASE) + InSubquery-placeholder items stay latent (0 corpus
  leak / join-planner-consumed before C renders). Churn: 2 CH goldens
  (col-ref backtick→double-quote), 0 Databricks. Updated the
  `pattern_union_quotes_dotted_physical_columns` regression guard +
  `quote_identifier`/`qualified_column` doctests to the CH-default double-quote
  spelling (invariant — dotted cols quoted, plain cols bare — unchanged). Gate:
  fmt · clippy clean · 1601 lib · 531 integration (0 unexpected churn) · ratchet
  net-zero · doctests. **Pre-existing follow-up surfaced:** `multi_type_vlp_joins.rs`
  emits `toString(n2.id.orig_h)` — an UNquoted dotted column (CH parse error),
  present on main, untouched here.

- 2026-07-29: **SQL-IR Phase 2 step 1 — retire Path B; route write payloads
  through canonical Path A** (#822, `683fb10c`). Completes the shippable Phase-2
  path-collapse (steps 1+2+3 done; only step-4 Path C, a separate design cycle,
  remains). NOT the "small warm-up" the plan assumed — investigation (traced +
  probed through the real write harness) overturned the static survey: Path B's
  sole caller (`render_expr_inline`'s `_ =>` fallback for write payloads) is
  GENUINELY LIVE (`SET a.age = a.age+1` → OperatorApplicationExp, `SET a.x = a.y`
  → PropertyAccessExp, both fall through it), and B-vs-A are byte-identical for
  every reachable write shape EXCEPT one: `SET x = a.id` on a RENAMED-node_id
  schema (`user_id`, no literal `id` property) leaks an unresolved `id` column —
  B emitted a broken literal `a.id` (non-existent column → runtime error); A,
  under the executor's task-local schema context (connection.rs:1301), resolves
  it to the real `user_id`. So B→A is strictly a latent-bug **fix** (open #411
  family). Deleted Path B (−95 lines) + unused import; shared
  `has_string_operand`/`flatten_addition_operands` kept (Path C uses them).
  **Adversarial review caught 1 real defect** the "byte-identical" claim missed:
  a single quote embedded in a string literal NESTED inside a concat reaches A's
  `Literal::String` arm (`to_sql_query.rs:6473`) via operand recursion, which did
  NO escaping → broken/injectable SQL. Root-caused DEEPER than the review scoped:
  a PRE-EXISTING latent bug in the canonical renderer (verified via `cg sql` that
  read-side `WHERE u.name = "O'Brien"` already emitted broken `'O'Brien'` on main).
  Fixed at root (`s.replace('\'', "''")`), fixing both the write regression AND
  the read-side injection bug; 0 golden churn (all `''` in corpus are empty
  strings, not escaped quotes); re-review APPROVE-0 (empirically refuted
  double-escape: `"a''b"` → `'a''''b'`, CREATE/params bypass the arm). Gate:
  fmt/clippy · 1601 lib · 238 golden (0 churn) · ratchet net-zero · corpus.
  **Phase-2 architectural payoff fully banked — all three drift sources (dual
  Operator enum, dead Path D, near-dead Path B) gone.** Remaining: step 4
  (Path C full-collapse, separate design cycle — CTE-build-stage timing).

- 2026-07-29: **SQL-IR Phase 2 step 3 — retire dead Path D (`LogicalExpr::to_sql`)**
  (#820, `45651b9d`). The design doc framed this as "collapse D→A via
  `TryFrom<LogicalExpr>`", but a reachability audit (2-agent corroborated) found
  Path D is **entirely dead in production** — there are two different `ToSql`
  traits, and prod uses Path A's (`render_plan::ToSql`→`String`); Path D's
  (`to_sql.rs::ToSql`→`Result`, `#[allow(dead_code)]`) is a closed self-referential
  cluster (`to_sql.rs` ↔ `translate_scalar_function` ↔ `view_query.rs`) reachable
  only from tests. So step 3 became a **deletion**, not a collapse: removed
  `to_sql.rs` + `view_query.rs` + `view_scan.rs` + `translate_scalar_function`/
  `translate_duration_function` + 16 unit tests + the re-export, **−1170 lines**.
  Kept the live `interval_expr_for_unit` (Path A duration handling) + `ch.`/`chagg.`
  machinery. Coverage preserved: **ported** the FINAL dialect-gating test to the
  live `FromTableItem::to_sql` path; the deleted passthrough tests are redundant
  (12 dedicated `passthrough/` tests) and duration is covered by `interval_*`
  goldens; **closed the one genuine gap** with a new `fn_datetime_epoch_millis`
  golden (`datetime({epochMillis:x})`→identity, the removed test's only prior
  coverage). Refreshed 2 stale comments. Review APPROVE-0 (deleted code verified
  dead workspace-wide; no lost coverage; clippy no `dead_code`). CH+DBX
  byte-identical, 0 churn beyond the 2 intended new goldens. Isolated
  `CARGO_TARGET_DIR` (shared target lock-contended). **Net of steps 2+3: the
  operator-render duplication AND the entire dead LogicalExpr-render path are
  gone — the drift source the SQL-IR track targets.** Remaining Phase-2: step 1
  (retire near-dead Path B, smaller) + step 4 (Path C, separate design cycle).

- 2026-07-29: **SQL-IR Phase 2 step 2 — unify the dual `Operator` enums** (#818,
  `188e4507`). `render_expr::Operator` and `query_planner::logical_expr::Operator`
  were byte-identical 24-variant copies (same variants/order/comments/derives).
  Made render's a `pub use` re-export of the planner enum (correct layering —
  render is the leaf that already depends on logical_expr), deleted the duplicate
  definition + the now-reflexive `TryFrom<LogicalOperator> for Operator` + its one
  caller (a plain move). Pure type unification, no output-path change: CH **and**
  Databricks byte-identical, **0 golden churn**; net −52 lines. Review APPROVE-0
  (derive-list identity, `Copy`/serde/name-resolution all verified). Refreshed the
  two now-stale `to_sql.rs`/`to_sql_query.rs` operator-consolidation TODOs (they
  cited the just-removed "two Operator types" blocker) to point at the real
  remaining step-3 work (bake LogicalExpr→RenderExpr, retire Path D). Ran in an
  isolated `CARGO_TARGET_DIR` (shared `/data/cargo-target-shared` was lock-contended
  by another project's build fleet). **Next SQL-IR: Phase-2 step 3** — collapse
  Path D→A via the existing `TryFrom<LogicalExpr>` (`render_expr.rs:1825`);
  re-plumb `function_translator` to bake scalar-fn args first, retire the dead
  ViewScan renderer. Or step 1 (retire near-dead Path B) as a smaller warm-up.

- 2026-07-29: **SQL-IR Phase 1 — RegexMatch routed through dialect helper**
  (#815, `1a57e817`). The last two hardcoded `match({}, {})` RegexMatch emission
  sites (`cte_extraction.rs` Path C, `pattern_comprehension_sql.rs`) now route
  through the pre-existing `common::regex_match_predicate` (CH `match(...)`,
  Databricks `rlike(...)`), matching the already-routed Path A/D sites and their
  own `StartsWith`/`EndsWith`/`Contains` siblings. Added `regex_match_predicate`
  to the `clickhouse` module re-export so `render_plan/` reaches it via the
  `clickhouse_query_generator` alias. CH byte-identical (helper default arm is
  the same `match(...)`), **0 golden churn** (no committed Databricks golden
  reached these sites — latent hardening, not a locked-bad leak). Full gate green
  (1612 lib + corpus_sweep + sql_golden + ratchet net-zero); adversarial review
  APPROVE-0. **This closes the clean mechanical operator/function-name leaf pool
  for Phase 1** — see the P-6 SQL-IR bullet (§2) for why the remaining Databricks
  golden leaks (Exponentiation = parser-unreachable dead code; JSONExtractString/
  toFloat64/splitByChar = schema-config raw-SQL, a design question) are NOT leaf
  slices.

- 2026-07-29: **SQL-IR Phase 1 — STARTS WITH / ENDS WITH routed through dialect
  helpers** (#813, `904924e5`). Cypher `STARTS WITH` / `ENDS WITH` were hardcoded
  to CH `startsWith(...)` / `endsWith(...)` camelCase at **6 emission sites across
  all four render paths** (3× `to_sql_query.rs`, `cte_extraction.rs`, `to_sql.rs`
  LogicalExpr arm, `pattern_comprehension_sql.rs`); Spark spells them lowercase
  (`startswith`/`endswith`, DBR 11.3 LTS+, same arg order). Added
  `common::starts_with_predicate`/`ends_with_predicate`, siblings of the existing
  `contains_predicate`/`regex_match_predicate` that already sit beside these sites.
  CH byte-identical (0 `.clickhouse.sql` churn); 1 `.databricks.sql` golden
  regenerated. **Adversarial review caught a 6th site** (Path D `to_sql.rs`, whose
  `Contains` sibling was already routed via #364) that the initial pass counted as
  5 — fixed + confirming re-review APPROVE-0. Spark resolves builtin names
  case-insensitively so the leak wasn't a hard break, but it closes the
  consistency gap. Gate: fmt/clippy, 1612 lib + 531 integration, ratchet net-zero.
  **Next SQL-IR leaf:** RegexMatch `match(...)` still hardcoded in `cte_extraction.rs`
  (~:1790) + `pattern_comprehension_sql.rs` (~:1747) — a `regex_match_predicate`
  helper already exists and Paths A/D use it, so it's a mechanical 2-site routing
  (Spark needs `rlike`); 0 current golden leak (latent, correctness-hardening).
  `POWER`/`Exponentiation` in `cte_extraction.rs:1750` is a possible bundled
  sibling.

- 2026-07-29: **SQL-IR Phase 1 — simple-CASE routed through a dialect-aware
  helper** (#811, `b2352d00`; P-6 SQL-IR track resumed). `RenderExpr::Case` with
  a subject expr (Cypher *simple* CASE) was hardcoded to ClickHouse's
  `caseWithExpression(expr, v1, r1, …, default)` at its sole emission site
  (`to_sql_query.rs`) — a function that does not exist in Spark, so it leaked
  into **7 committed `.databricks.sql` goldens** (a latent Spark bug of the same
  class as the 2026-06-28 sweep: a CH-only function inlined instead of routed
  through the dialect layer). Added `common::simple_case_sql()`, mirroring the
  existing `reduce_fold_sql`/`contains_predicate`/`regex_match_predicate`
  dialect helpers: CH keeps `caseWithExpression(...)` (byte-identical, 0
  `.clickhouse.sql` churn); Databricks emits standard `CASE expr WHEN v THEN r …
  ELSE d END`. Nested-CASE + empty-ELSE (`ELSE NULL`) + List-fallback preserved.
  New unit tests lock both spellings. Gate: fmt/clippy, 1610 lib + 531
  integration, ratchet net-zero; adversarial review APPROVE-0 (1 non-blocking
  NIT: no golden exercises a Spark simple-CASE returning an array — behavior
  carried over from main, no regression). **State of the track** (verified live,
  not doc-claimed): `FunctionMapper` has already grown into a de-facto `Dialect`
  trait (26 methods), dialect is plumbed via task-local `get_current_dialect()`
  and read at emission time, Databricks output is reachable, 218-case dual-dialect
  `sql_ir/` golden net + 1,119-case corpus both locked. **Next SQL-IR leaf:**
  `startsWith`/`endsWith` (CH camelCase → Spark `startswith`/`endswith`; 5
  emission sites across Paths A + C + pattern_comprehension), then
  `JSON_VALUE`/`splitByChar` single-golden leaks, then the operator-symbol table
  is deliberately SKIPPED (`=`/`<>`/`AND` are dialect-neutral — pure churn).

- 2026-07-29: **#802 — FK-edge exact-bound VLP duplicate endpoint alias (Code
  179)** (composite-id follow-up). `(a)-[:PARENT*2..2]->(b)` on a self-ref
  FK-edge table emitted `FROM t AS b JOIN t AS b` (endpoint alias twice) + start
  alias `a` undefined → Code 179. **Root:** `extract_joins` roots the expander
  chain at the START node, but `select_anchor`'s alphabetical tie-break picks the
  END node as `anchor_table` for a self-ref table (both endpoints = same table),
  and `extract_from` used it — FROM disagreed with the joins. **Fix**
  (`from_builder.rs`): a flat exact VLP (N≥2) derives FROM from the same
  `expand_fixed_length_joins_with_context` that builds its joins, so they agree
  by construction. Normal/Polymorphic already root at start → byte-identical
  (zero corpus churn). **Un-masked** a composite-key defect in the FK-edge/
  multi-type legacy `start != end` guard (`filter_builder.rs`): `start_id`/
  `end_id` came from the single-`String` `ViewScan.id_column`, truncating
  composite keys to `a.region <> b.region` — live-verified to drop a valid
  grandparent path (0 rows vs 1). Made composite-aware via `node_id.columns()`;
  single-col yields one-element vectors → byte-identical. **Known residual**
  (documented): the legacy start!=end guard is stricter than Cypher trail
  semantics on CYCLIC self-ref data — pre-existing, shared single/composite,
  tracked with the #598-followup rel-uniqueness rewrite. Live-verified on
  ClickHouse (single + composite fixtures); adversarial review before merge.
  Goldens: regenerated `composite_self_ref_fk` exact-two-hop (was locking the
  buggy form); added single-col `fk_edge_self_ref` exact two/three-hop.
- 2026-07-28: **#606 VLP relationship-uniqueness — remaining live arms** (USER:
  "finish bug-driven refactoring if more exist"). After #598/#709/#712, three
  Explore passes mapped the residual arms. **Only one was a live bug:**
  - **#807** — multi-type VLP (`multi_type_vlp_joins.rs`) was OVER-counting (flat
    JOIN+UNION with no uniqueness predicate → permitted edge reuse). Fixed with a
    same-rel-type pairwise edge-inequality guard; shortestPath excluded
    (node-unique suffices). Live-verified against a cyclic oracle (9→8, 15→10);
    review APPROVE-0. Follow-up **#806** (flat-path edge identity uses `(from,to)`
    only → parallel-edge collapse; pre-existing, matches single-type flat).
  - **#808 (PARTIALLY SHIPPED — deleted the structurally-dead arms; mixed
    deferred)** — the node-unique VLP recursive generators split into two classes
    under adversarial review:
    - **Structurally dead → DELETED:** `generate_denormalized_{base,recursive}_case`
      and `generate_heterogeneous_polymorphic_recursive_case`, plus the 2 helpers
      they orphaned (`generate_polymorphic_edge_filter_intermediate`,
      `map_denormalized_property`). Fully-denormalized VLP is intercepted by
      `cte_manager`'s `DenormalizedCteStrategy` (`mod.rs:3261`) BEFORE the generator
      is even constructed, so its arm can never fire; heterogeneous-polymorphic
      paths return early via `generate_heterogeneous_polymorphic_sql()` (a separate
      two-CTE builder, RETAINED) before the recursive dispatcher runs. Re-verified
      empirically: instrumented dispatcher fired 410× in corpus_sweep, these arms
      0×, no dispatch ever had `is_denormalized`/`is_heterogeneous_polymorphic_path()`
      true. Zero behavior change (corpus_sweep + sql_golden 0-churn).
    - **Reachable-but-corpus-empty → KEPT:** the `mixed` arms
      (`generate_mixed_{base,recursive}_case`). Correcting the earlier claim that
      "mixed VLP never routes through this struct" — it DOES: when
      `start_is_denormalized != end_is_denormalized`, `cte_manager` builds the
      generator via `new_mixed` (`mod.rs:3288-3313`) and calls `generate_cte()`.
      The arms are dead only because no corpus/test schema exercises a mixed-access
      VLP, NOT structurally. Per #808's own disposition, a reachable shape is
      option-(b) "add coverage first, verify the under-count live, then apply the
      edge-uniqueness recipe" — NOT option-(a) delete. Deleting them would silently
      swap a mixed query onto the standard 3-way-join arm (unverifiable without live
      CH). Deferred until a mixed-VLP fixture exists.
    shortestPath/weighted/zero-hop(#628) legitimately node-unique.
- 2026-07-28: **Composite-id emission threading — abstracted 4 "bug-driven"
  issues into one bounded refactor** (USER: "abstract the bug-driven refactors,
  or SQL-IR"). Root: a composite `Identifier` was stringified (`Display`/
  `to_string` → one bogus `"c1, c2"` column) or truncated (`first_column`) at
  SQL emission instead of threaded as a column vector through the canonical
  helpers (`to_sql_equality`/`emit_id_expr`/`from_comma_separated`, already used
  by #646/#672). Five PRs, each byte-guarded + adversarially reviewed:
  - **#800** (Slice 0) — characterization: composite FK-edge schemas into the
    corpus (they had zero goldens); locks malformed output so each fix's diff is
    the malformed→correct transition.
  - **#801** (Slice 1, closes #713) — FK-edge VLP generators composite-aware
    (`variable_length_cte.rs`); live-verified Code 62 → correct ancestor pairs.
  - **#803** (Slice 2) — flat exact-bound VLP JOIN-ON composite-aware
    (`cte_extraction.rs`: `vlp_join_eq_conditions` + `extract_node_info` sources
    composite `node_id` instead of lossy `ViewScan.id_column`, avoiding a
    loud→silent-wrong regression).
  - **#804** (Slice 3, closes #604) — relationship-uniqueness WHERE guard
    composite-aware (`filter_builder.rs`); live-verified `*2..2` returns exactly
    the correct 2-hop chain.
  - Byte-safety linchpin: `quote_identifier` is a no-op on plain names, so
    single-column ids degrade byte-identically — zero single-col golden churn
    across all slices. Surfaced + filed **#802** (FK-edge exact-bound duplicate
    endpoint alias, Code 179, pre-existing on single-col too). Out of scope
    (separate design cycles): #627 (composed/adjacent composite VLP — CTE must
    expose per-column ids), #672 part-1 (wrong-order silent zip — needs
    undeclared FK↔PK semantics).
- 2026-07-28: **Phase-3 §6.3 — `pattern_schema.rs` `#![allow(dead_code)]`
  audit** (P-3 lane; PR #799). Lifted the blanket module allow; it surfaced
  exactly 5 genuinely-dead private/test items (the superseded
  `node_strategy_for_position` helper — `build_node_strategies` uses an inline
  `match edge_pattern` instead — plus 4 unused `make_*` test-fixture builders).
  The module's public API is `pub`-reachable and lint-exempt, so the allow
  masked nothing there. Deleted the 5 items + 3 now-unused test imports, fixed
  the stale comment that named the deleted helper, removed the blanket allow;
  module now builds warning-free. Net −191 lines, no production behavior change,
  ratchet net-zero (`src/graph_catalog/` is excluded from axis counting).
  **This closes Phase 3** — no §6.2/§6.3 items remain.
- 2026-07-28: **corpus_sweep golden normalize() — anonymize
  `pattern_union_t<n>` counter** (PR #798). The golden normalizer's `\bt\d+\b`
  remap could not reach the render counter inside a `pattern_union_t<n>` CTE
  name (the `t` sits after `_`, no word boundary), so that global counter leaked
  into 2 goldens and made them render-order-dependent — a flaky `corpus_sweep`
  failure (`denorm_selfloop_multitype/path_multitype_expand`, added #795) that
  passed alone but failed mid-suite and on main. Added an explicit
  `pattern_union_t\d+` remap and regenerated the 2 goldens; keeps byte-lock
  coverage instead of excluding the entry.
- 2026-07-28: **Phase-3 §6.2 slice-2 — rename `is_fk_edge` proxy →
  `rel_table_is_end_node`; ratchet 4→1** (P-3 lane; PR #796). The multi-type VLP
  JOIN emitter's local `let is_fk_edge = rel_table == end_table`
  (`multi_type_vlp_joins.rs:~764/~1471`) was misleadingly named — it invited a
  migration to canonical `RelationshipSchema.is_fk_edge` that would emit WRONG
  SQL. A transition-assert over the corpus (13,632 hits) found **14 real
  divergences in BOTH directions**: denorm coupled self-loops (proxy fuses,
  canon says not-FK) and reversed FK hops (proxy two-joins the separate target,
  canon says FK). The proxy is a LOCAL per-hop direction-aware shape test, not a
  schema-level classification — correct-and-different, so NOT migrated. Instead:
  renamed both sites + documented the divergence inline (byte-identical) and
  ratcheted the file's `is_fk_edge` count 4→1 (one intentional comment pointer
  kept). Adversarial review APPROVE-0 (specifically confirmed the divergence is
  real in both directions). Gate: 1608 lib, corpus_sweep + sql_golden
  byte-identical, ratchet down 4→1, clippy/fmt clean.
- 2026-07-28: **Phase-3 §6.2 slice-4 — denorm self-loop multi-type fixture,
  divergence-coverage** (P-3 lane; PR #795). Closed the coverage gap the earlier
  slice-4 transition-assert left (148 vacuous `false/false` hits — the corpus
  never reached the multi-label `pattern_combinations` UNION path with a denorm
  endpoint). Built `schemas/test/denorm_selfloop_multitype.yaml` (reachable
  denorm self-loop, both direction maps, two edge types → multi-type expansion);
  an in-process transition-assert over it shows **inline == canonical on every
  hit**, because the only divergent input (a partial-map self-loop) is
  validator-rejected (`config.rs:2058`). Converts slice-4 from *argued* to
  *positively-covered* non-migration: new lib test + 4 corpus entries / 8
  byte-locked goldens (zero churn to existing goldens). Adversarial review
  APPROVE-0. Test/docs only, no production `src/` change.
- 2026-07-28: **Phase-3 §6.2 slice-3 — `first_col` → `Identifier::first_column`**
  (P-3 lane; PR #793). Deleted a duplicated column-resolution helper, routed 14
  sites through the canonical API. Byte-identical.

- 2026-07-28: **Phase-4 §7.2 F6-partial — delete dead `set_property_mapping` +
  correct stale forward-resolution docs** (P-4 lane; PR #791). Byte-identical
  code deletion: the setter had **zero callers** (since F0 the `property_mapping`
  is threaded at `define_*` construction time, so no post-hoc patch-in is
  needed). Also corrected `FORWARD_RESOLUTION_PLAN.md`, whose §1.1/§1.2 still
  described the **pre-F0** state and mis-scoped F2b: M1 is no longer starved
  (#592 fixed by F0), M3 has 4+2 call sites (not "one path"), and the F0 M1-vs-M3
  transition-assert already exists and passes — so **F2b's assert-half is done
  and its fold-half is a design cycle, not a byte-identical slice**. A scout +
  adversarial reviewer both verified the deletion and every corrected doc claim
  against source (APPROVE, 0 defects). Gate: 1607 lib + 531 integration
  (corpus_sweep + sql_golden byte-identical), ratchet net-zero, clippy clean from
  a wiped incremental cache, fmt clean. **This is the last bounded byte-identical
  slice in the whole refactoring mission** — Phases 0–2, §7.1, and every
  shippable §7.2 slice (F0–F4, F6-partial) are now done; what remains in §7.2 is
  design-cycle/blocked/deferred, bug-driven. See `FORWARD_RESOLUTION_PLAN.md`
  §1.1/F2b/F6 and `REFACTORING_SAFETY_PLAN.md` §7.1/§7.2.
- 2026-07-28: **Phase-4 §7.1 — FORMALLY CLOSED** (P-3 lane; docs-only). The
  entangled-core decomposition is declared complete: across 43 byte-identical/
  behavior-preserving PRs (#740–#785) `replace_v2` went 1070 → 212 ln and
  `build_chained_with_match_cte_plan` went 5478 → 850 ln, with every *extractable*
  helper at/under the ~500-ln target (next-largest 459/445/440). The lone survivor
  — `build_chained` at 850 ln — is its irreducible mutable-state frame (~10 `let mut`
  accumulators + the `while`/`'alias_loop` glue between already-extracted STEP
  helpers + tracing), not an un-decomposed body; the readability half of the exit
  criterion (STEP pipeline readable top-to-bottom) is met. The only path under 500
  is lifting the whole `'alias_loop` into one ~19-param signal-return helper, which
  trades param-plumbing for line count with no readability gain — **explicitly
  declined**. The remaining substantial refactor work is now **Phase-4 §7.2**
  (forward resolution / delete `reverse_mapping`), tracked as the **P-4 lane**
  (`FORWARD_RESOLUTION_PLAN.md`). See `REFACTORING_SAFETY_PLAN.md` §7.1.
- 2026-07-28: **Phase-4 §7.1 — over-budget extracted helpers brought under ~500
  ln** (P-3 lane; PRs #782–#785). The inner-loop decomposition (#770–#780) left
  several of the helpers it produced still over the module-wide exit target; each
  is now sub-decomposed one byte-identical slice per PR (scout-verified seam +
  adversarial review, both agent-driven in parallel). `resolve_cross_table_with_cte_joins`
  775 → **355** (extracted `generate_vlp_with_cte_join_conditions` #782 + the
  two-`return Err` `restructure_post_with_optional_or_insert_cte_join` #783);
  `apply_with_items_projection` 660 → **459** (extracted the pure
  `build_with_projection_select_items` flat_map builder, #784);
  `restructure_post_with_optional_match` 529 → **71** (extracted the 445-ln
  `restructure_optional_cte_bridge` via a borrow-clean pre-clone-`from_name` seam,
  #785). **`build_chained_with_match_cte_plan` (850 ln) is now the SOLE function
  in `with_to_cte/mod.rs` over ~500 ln** — the deliberately-parked accumulator
  frame; every §7.1-extracted helper is at/under target. Module-wide exit
  criterion met except that one frame. Method note banked: whitespace-free
  char-multiset identity is a reliable proof that fmt-reflow-heavy dedents added
  no semantic token. See `REFACTORING_SAFETY_PLAN.md` §7.1.
- 2026-07-28: **Phase-4 §7.1 — `build_chained` inner render-loop FULLY
  DECOMPOSED** (P-3 lane; PRs #770–#780, 11 more since the earlier 2026-07-28
  entry). The last hard core — the `for with_plan in with_plans` render-loop —
  is now a linear pipeline of 14 module-level STEP `fn`s (P1–P14), called
  top-to-bottom. The anticipated `WithCteBuildState`/`ControlFlow` machinery was
  **not needed**: only the passthrough-collapse phase owned the labeled
  `break 'alias_loop`, extracted via a **signal-return** (`try_collapse_passthrough_with
  → RenderPlanBuilderResult<bool>`; `Ok(true)` → caller `if …? { break 'alias_loop; }`,
  label binding stays at the call site). The other phases used the standard
  `&mut`-param + `-> RenderPlanBuilderResult<T>` technique. Notable slices:
  `apply_with_items_projection` (P9, ~660 ln, 16 params — the largest),
  `apply_with_order_by_skip_limit_where` (P10+P11), `extract_with_plan_parts`
  (P2, pure 8-tuple with a borrowed first element). Every slice verified
  byte-identical-modulo-mechanical by corpus_sweep + sql_golden (no golden
  regen) and adversarially subagent-reviewed clean. `build_chained` **5478 →
  850 lines** (84% reduction); the readability half of the exit criterion is met.
  Remaining to reach ~500: the accumulator-heavy pre-loop setup + `'alias_loop`
  glue, most of which is the loop's irreducible mutable-state frame. See
  `REFACTORING_SAFETY_PLAN.md` §7.1.
- 2026-07-28: **Phase-4 §7.1 — `replace_with_clause_with_cte_reference_v2` DONE
  + `build_chained` clean regions all extracted** (P-3 lane; PRs #749–#768, 20
  more since the 2026-07-27 entry). `replace_v2` (the second §7.1 giant) is fully
  decomposed **~1070 → 212 lines** (under the ~500-ln exit criterion): 4 nested
  `fn`s hoisted to module level (#763, one renamed `extract_node_label_from_arc_plan`
  to dodge a `cte_extraction.rs` same-name/different-sig collision) + its 5 large
  `match`-arms (Projection/GraphJoins/GraphRel/Union/WithClause) extracted into
  `replace_v2_<variant>_arm` handlers (#764–#768) — each arm reads only the 4 fn
  params + its binding (pure recursive rewriter, no shared accumulator). SHADOW
  LESSON (#767): the fn's `use logical_plan::*` shadows module-level type imports
  (`logical_plan::Union` ≠ `render_plan::Union`), so hoisted handlers must
  re-import the exact `logical_plan::` types. Meanwhile `build_chained` is 5478 →
  **~2646 lines**: every control-flow-clean main-loop sub-region is now extracted
  (#749–#762, incl. `apply_pattern_comprehensions` ~446 ln and the RefCell-slice
  `build_with_cte_property_mapping` — no `WithCteBuildState` struct needed, pass
  `&refcell.borrow()`). **Remaining:** only `build_chained`'s ~1970-ln inner
  `for with_plan in with_plans` render-loop — its phases mutate shared locals +
  contain `break 'alias_loop`/`?` that escape the loop, needing a
  ControlFlow/action-enum or context-struct (step-change; deferred pending
  go-ahead). See `REFACTORING_SAFETY_PLAN.md` §7.1.
- 2026-07-27: **Phase-4 §7.1 — `build_chained_with_match_cte_plan` decomposition
  IN PROGRESS** (P-3 lane, follows P2.10). 11 PRs merged (#740–#750), each one
  self-contained region → named `fn` sibling, all gate-green (1607 lib + 529
  integration byte-identical, no `UPDATE_GOLDEN`, + ratchet net-zero) and
  adversarial-reviewed clean. `build_chained` **5478 → ~4270 lines**.
  Structural correction: the giant has no nested `fn`s / `RefCell`-capturing
  closures (the protocol's anticipated shape) — it's a linear setup → `while`
  loop → finalization-tail body, so each self-contained region is hoisted
  instead. **Finalization tail: fully decomposed** (9 PRs #740–#748;
  `reconcile_stale_cte_name_references` … `prune_joins_covered_by_last_cte`;
  slices #746/#748 behavior-preserving-not-byte-identical via `return Err`→
  `RenderPlanBuilderResult<()>`+call-site-`?`, goldens still byte-identical).
  **Main loop: teardown started** (2 PRs #749 `build_iteration_worklist`, #750
  `prepare_with_plans_and_pre_aliases`); the `'alias_loop` interior (~3894 ln,
  dense control flow) proceeds one control-flow-clean sub-region per PR.
  Remaining: rest of the `'alias_loop`, then `replace_with_clause_with_cte_
  reference_v2`. See `REFACTORING_SAFETY_PLAN.md` §7.1.
- 2026-07-27: **P2.10 dead_code tail — `cte_extraction` (§5.3 bullet COMPLETE)**
  (P-3 refactor lane) — final slice. Despite being the largest tail file (~8.5K
  lines), `cte_extraction.rs` carried only **4 dead private free fns**:
  `extract_node_alias` (recursive — its self-calls fool naive grep, dead by
  reachability closure), `table_to_id_column_for_label`,
  `get_relationship_columns_from_schema`, `get_node_info_from_schema`. The live
  sibling `get_relationship_columns_by_table` sat *between* the last three and was
  preserved. Removed them + the blanket `#![allow(dead_code)]`; no orphaned imports
  (the deleted fns called only live shared helpers). Verified from a WIPED
  incremental cache (#736 lesson). **No module-level `#![allow(dead_code)]` remains
  anywhere under `src/render_plan/` — the §5.3 dead_code bullet is closed.**
  Behavior-identical: `corpus_sweep` + `sql_golden` byte-identical, 1607 lib + 529
  integration + ratchet net-zero (deleted fns carried no axis tokens), fmt/clippy
  clean, warning-free lib + `--tests`.

- 2026-07-27: **P2.10 dead_code tail — `cte_generation`** (P-3 refactor lane) —
  third slice of the §5.3 tail. Removed the blanket `#![allow(dead_code)]` and
  deleted two fully-dead sub-features on `CteGenerationContext`: the
  `variable_length_properties` field + `get_properties`/`with_properties`, and the
  `start_cypher_alias`/`end_cypher_alias` fields + getters + test-only setters
  (whose only callers were 7 `.with_*_cypher_alias(…)` builder chains in
  `cte_manager` tests — removed with them, as the values were set-but-never-read).
  Also deleted 7 genuinely-dead free fns (`extract_node_label_from_plan`,
  `analyze_property_requirements`, `extract_var_len_properties`,
  `extract_alias_from_plan`, `get_variable_length_info`,
  `map_property_to_column_with_schema_context`, `get_node_schema_by_table` — some
  formed an internal *mutually-dead* cluster reachable only from each other, which
  the reachability closure catches but grep does not). **Scope decision (user):**
  the two half-dead getters `get_filter` / `get_fixed_length_joins` were KEPT
  behind a scoped `#[allow(dead_code)]` with an explanatory comment — their sibling
  setters (`with_filter`, `set_fixed_length_joins`) are live-called from
  `cte_extraction`, so deleting the getters would make the fields write-only and
  cascade a dead-code warning onto production code; that write-path pruning is a
  separate, deferred decision. `with_schema` was gated `#[cfg(test)]`
  (test-only-live — flagged dead by the clean lib compile since its callers are all
  `#[cfg(test)]`). −302 lines. Verified from a WIPED incremental cache (#736
  lesson). Behavior-identical: `corpus_sweep` + `sql_golden` byte-identical, 1607
  lib + 529 integration + ratchet net-zero, fmt/clippy clean, warning-free
  lib + `--tests`. Remaining tail: `cte_extraction.rs` (large central file).

- 2026-07-27: **P2.10 dead_code tail — delete `expression_utils` + `filter_pipeline`
  dead cluster** (P-3 refactor lane) — second slice of the §5.3 tail. The two
  files were a single cross-referencing dead cluster: `filter_pipeline`'s 5 unused
  VLP rewrite fns (`clean_last_node_filters`, `rewrite_expr_for_var_len_cte`,
  `rewrite_vlp_internal_to_cypher_alias`, `rewrite_expr_for_mixed_denormalized_cte`,
  `rewrite_labels_subscript_for_multi_type_vlp`) were the SOLE callers of
  `expression_utils`'s dead `VLPExprRewriter` / `AliasRewriter` /
  `property_access_expr`, so the dead surface only became visible with both blanket
  `#![allow(dead_code)]` removed at once. Deleted those + `CTERewriteContext`,
  `MutablePropertyColumnRewriter`, `create_property_access` (the analyzer-local
  `create_property_access` test helper is a DISTINCT fn — returns `LogicalExpr`,
  untouched), the orphaned imports, and 3 stale comments naming the deleted
  `VLPExprRewriter` (plan_ctx / query_context / cte_extraction). LIVE kept:
  `categorize_filters`, `CategorizedFilters`, `ExprVisitor`, `references_alias`,
  `rewrite_aliases`, `contains_string_literal`, `has_string_operand`,
  `flatten_addition_operands`. −458 lines. **Applied the #736 lesson**: verified
  from a WIPED incremental cache so no newly-orphaned type slips past. Ratchet:
  −10 `is_denormalized` schema-axis tokens (genuine reduction; baseline
  regenerated to lock it). Behavior-identical: `corpus_sweep` + `sql_golden`
  byte-identical, 1607 lib (kept `test_references_alias` for the still-live fn;
  dropped only the 2 dead-fn tests that rode in the deleted block) + 529
  integration + ratchet green, fmt/clippy clean,
  warning-free lib + `--tests`.

- 2026-07-27: **P2.10 hotfix — orphaned `PathFunctionRewriter`** (#736, `8aae2459`)
  — the #734 sweep deleted the path-function rewriter fns but left their sole
  consumer, the `PathFunctionRewriter` visitor struct + its `ExprVisitor` impl,
  orphaned. A never-constructed struct is not an `E0425` name-resolution error, so
  it never surfaced in the list the sweep was driven from, and local *incremental*
  clippy masked it — CI's from-clean `cargo clippy --all-targets -- -D warnings`
  correctly flagged it, turning **main red at `2641ae61`**. Fix: delete the
  orphaned struct + impl + its 2 now-unused imports (`Column`, `ExprVisitor`).
  **Method fix banked**: after any dead-code deletion, also hunt orphaned
  types/impls the deleted code exclusively used, and always re-run the gate under a
  wiped incremental cache before merging. Verified from-clean: clippy clean, 1612
  lib + 529 integration byte-identical, ratchet net-zero.

- 2026-07-27: **P2.10 dead_code tail — delete `feature_flags.rs`** (P-3 refactor
  lane) — first slice of the §5.3 dead_code tail after `plan_builder_helpers`.
  `render_plan/feature_flags.rs` was completed-refactoring rollback scaffolding
  (`PlanBuilderFeatureFlags` + `PLAN_BUILDER_FEATURE_FLAGS` env parser) whose
  blanket `#![allow(dead_code)]` masked a module with **zero production
  references** — `mod feature_flags;` in `render_plan/mod.rs` was its only mention
  outside its own unit tests, and every extraction the flags gated is now a
  permanent module move (so the flags gate nothing and the "rollback" is
  illusory). Deleted the file + its `mod` line wholesale (−141 lines). Behavior-
  identical: `corpus_sweep` + `sql_golden` byte-identical, 1609 lib (−3 = the
  module's own self-tests) + 529 integration + ratchet net-zero, fmt/clippy clean,
  warning-free lib + `--tests`. Remaining tail: `filter_pipeline` +
  `cte_generation` + `expression_utils` (a single cross-referencing dead cluster,
  swept together next) and `cte_extraction` (large central file, its own pass).

- 2026-07-27: **P2.10 dead_code sweep — `plan_builder_helpers.rs`** (P-3 refactor
  lane) — removed the module-level `#![allow(dead_code)]`, which had masked 31
  functions. Triaged rigorously by **call-graph reachability closure** (roots =
  every compiler-live fn ∪ every test fn; a fn is dead iff no path reaches it):
  **29 deleted** (genuinely dead — all `pub(super)`/private, zero qualified-path
  callers, unreachable from any live/test root; notably several were dead
  *duplicates* whose live twins live in `cte_extraction.rs` / `to_sql_query.rs`,
  e.g. `get_node_info_from_schema`, `get_relationship_columns_by_table`,
  `rewrite_fixed_path_functions`), **2 gated `#[cfg(test)]`**
  (`rewrite_with_aliases_to_cte`, `generate_polymorphic_edge_filters` — test-only-live,
  exercised solely by unit tests). **Method note**: first attempts at line-span
  deletion clipped a block comment / left orphaned `}` (brace-counter drifted on
  char literals); the robust cut used the file's column-0 `}` close-brace invariant
  + verified no target span contained another top-level `fn`. File 7,311 → 6,348
  lines. Behavior-identical: `corpus_sweep` + `sql_golden` byte-identical, 1612 lib
  + 529 integration + ratchet net-zero (deleted fns carried no tracked axis tokens,
  so no baseline change), fmt/clippy clean, warning-free lib + `--tests`. Remaining
  §5.3 dead_code tail: blanket allows in `filter_pipeline`, `cte_generation`,
  `expression_utils`, `cte_extraction`, `feature_flags`.

- 2026-07-27: **P2.10 import hygiene — slice 3 (final globs; §5.3 glob bullet
  CLOSED)** (P-3 refactor lane) — replaced the last three `plan_builder_helpers::*`
  / `alias_utils::*` globs (`filter_builder.rs` ×1, `plan_builder.rs` ×2) with named
  imports: filter_builder gets 7 from `plan_builder_helpers`
  (`apply_property_mapping_to_expr`, `collect_graphrel_predicates`,
  `collect_schema_filters`, `collect_schema_filters_with_alias`, `extract_id_column`,
  `extract_table_name`, `is_node_denormalized`); plan_builder gets 5 from
  `plan_builder_helpers` (`apply_property_mapping_to_expr`,
  `combine_predicates_with_and_logical`, `extract_end_node_id_column`,
  `references_only_alias_logical`, `split_and_predicates_logical`) +
  `strip_database_prefix` from `alias_utils`. Also dropped a stale
  `#[allow(unused_imports)]` on plan_builder's old glob. **No
  `plan_builder_helpers::*` / `alias_utils::*` glob remains anywhere in `src/`** —
  §5.3's glob-import bullet is fully closed. Same compiler-as-enumerator method;
  both files have no test module so all names are production. Behavior-identical:
  `corpus_sweep` + `sql_golden` byte-identical, 1612 lib + 529 integration + ratchet
  net-zero, fmt/clippy clean, warning-free lib + `--tests`. Remaining §5.3 items:
  the utils↔plan_builder cycle note (already mechanical/mostly-satisfied) + stale
  header docstrings; the `dead_code` allow sweep is P2.10's remaining tail.

- 2026-07-27: **P2.10 import hygiene — slice 2 (`plan_builder_utils` globs → named)**
  (P-3 refactor lane) — replaced the two `*` globs in
  `render_plan/plan_builder_utils.rs` with the 6 names the file uses:
  `denorm_scan_cte_anchor_id_property`, `denorm_scan_cte_anchor_properties`,
  `extract_parameterized_table_ref`, `extract_table_name`,
  `get_graph_rel_from_plan` (from `plan_builder_helpers`) + `find_label_for_alias`
  (from `alias_utils`), plus `get_anchor_alias_from_plan`/`strip_database_prefix`
  gated `#[cfg(test)]`. **This slice caught the exact shadowing hazard §5.3 warns
  about**: those last two names *looked* glob-provided but are used only by the
  file's test module — the glob masked that they weren't part of the production
  surface. Same compiler-as-enumerator method as slice 1 (grep under-counts the
  `pub(super) fn` surface). Behavior-identical: `corpus_sweep` + `sql_golden`
  byte-identical, 1612 lib + 529 integration + ratchet net-zero, fmt/clippy clean,
  warning-free lib AND `--tests` builds. Remaining target globs live in
  `filter_builder.rs` + `plan_builder.rs` (3 total) — next slice.

- 2026-07-27: **P2.10 import hygiene — slice 1 (`with_to_cte` globs → named)**
  (P-3 refactor lane) — replaced the two `*` glob imports in
  `render_plan/with_to_cte/mod.rs` (`plan_builder_helpers::*`,
  `utils::alias_utils::*`) with the exact 6-name set the moved bodies actually use
  (`combine_optional_filters_with_and`, `extract_predicates_for_alias_logical`,
  `has_with_clause_in_graph_rel`, `rewrite_logical_path_functions`;
  `collect_aliases_from_plan`, `find_cte_reference_alias`), per
  REFACTORING_SAFETY_PLAN §5.3 ("named imports so shadowing becomes visible").
  **Method note**: grep under-counted the glob surface (4 vs the real 6) because
  `plan_builder_helpers` exports many `pub(super) fn` that a `pub fn` grep misses —
  disabled the globs and let the compiler enumerate the unresolved names (the
  E0282 "type annotations needed" cascade was fallout from the unresolved calls and
  vanished once resolved). Pure hygiene, behavior-identical: `corpus_sweep` +
  `sql_golden` byte-identical, 1612 lib + 529 integration + ratchet net-zero,
  fmt/clippy clean, warning-free `--tests`. Scoped to `with_to_cte` only (no
  drive-by); `plan_builder_utils.rs`'s twin globs are the next slice. **Also
  verified D6/D8 are already resolved by attrition** (documented in §9): D6's inline
  `expand_table_alias_to_select_items` twin and D8's three named nested twins were
  already collapsed by prior P2.x moves + dead-code sweeps; remaining same-named
  fns are legitimately distinct (different modules/signatures/semantics, e.g. the
  #596 `Union`-boundary divergence). Nothing left to dedup there.

- 2026-07-27: **P2.7 D1 — `with_clause_key` dedup** (P-3 refactor lane) — the three
  near-duplicate WITH-key helpers that P2.6 co-located in
  `render_plan/with_to_cte/mod.rs` (`generate_with_key_from_with_clause`,
  `get_with_key`, `get_with_clause_key`) collapsed to one canonical
  `with_clause_key()` in `src/utils/with_clause_key.rs` (next to `cte_naming`, per
  §5.2). **Correction to the D1 premise**: the kill-list called this a "verbatim
  triplicate", but it was not — `get_with_key`/`get_with_clause_key` were
  byte-identical *simple* copies (`exported_aliases` → sorted-join, else
  `"with_var"`), whereas `generate_with_key_from_with_clause` had an extra
  item-extraction fallback and was the variant the authoritative
  `find_all_with_clauses_grouped` relied on. Unified on the **rich** variant so
  grouping and barrier-matching can never disagree on a WITH's identity. The corpus
  is the oracle: `corpus_sweep` + `sql_golden` (529 tests) **byte-identical**,
  proving the two simple copies never actually reached their divergent branch on any
  corpus query. Also deleted the now-orphaned nested `extract_with_alias` (its logic
  moved into the util) and its two dead imports. Gates: 1612 lib + 529 integration +
  1 ratchet, 0 failures; goldens/corpus byte-identical; ratchet net-zero (no axis
  tokens moved); fmt/clippy clean; warning-free `--tests`. `with_to_cte/mod.rs` shed
  148 lines. Next: P2.8 (D6) / P2.9 (D8) or Phase-4 §7.1 decomposition.

- 2026-07-27: **P2.6 — with_to_cte move (the entangled core)** (P-3 refactor lane,
  4 stacked PRs) — the WITH→CTE "entangled core" extracted verbatim from the
  ~13.3K-line `plan_builder_utils.rs` into a new `render_plan/with_to_cte/mod.rs`,
  one byte-identical MOVE per sub-slice: **(1)** the #529 shape-1 loud-guard
  property helpers (`table_role_dependent_property_names`,
  `collect_property_accesses` + tests); **(2)**
  `replace_with_clause_with_cte_reference_v2` (~1,080 ln, exactly byte-identical,
  no widening); **(3)** the WITH-discovery/pruning cluster
  (`find_all_with_clauses_grouped`, `collapse_passthrough_with`,
  `node_is_concrete_labeled`, `alias_has_pattern_correlation`,
  `prune_joins_covered_by_cte`; one widening —
  `alias_has_pattern_correlation`); **(4)** the giant
  `build_chained_with_match_cte_plan` (~5,478 ln) + its orbit structs
  `WithBarrierScope`/`CteNameAllocator`, plus widening the **24** private
  `plan_builder_utils` helpers it calls back into (`fn` → `pub(crate) fn`) so the
  moved function can back-import them. **Key mechanic**: everything lands in ONE
  `mod.rs` (kept at `render_plan` depth), so the moved bodies' `super::…` /
  `super::super::…` path-expressions resolve byte-identically — a sub-file split
  would force non-verbatim path edits (that's Phase-4 §7.1 decomposition, out of
  scope). `build_chained` + both structs verified **exactly byte-identical** (diff
  clean vs their pre-move text); the smaller slices byte-identical modulo the
  documented widenings. Re-exports left in `plan_builder_utils` during the
  transition (`build_chained` for `plan_builder.rs`'s 4 sites; the test-only
  `find_all_with_clauses_grouped` / `plan_contains_with_clause` gated `#[cfg(test)]`);
  now-dead re-exports and header imports pruned (each move flips their last
  producer/consumer). Ratchet: slice 2's regeneration relocated the moved
  schema-axis tokens (`is_denormalized` ×4, `from/to_node_properties`,
  `from/to_label_column`, `type_column`) from `plan_builder_utils.rs` to
  `with_to_cte/mod.rs` — a **pure net-zero relocation** (totals conserved, no new
  axis branching, §2.1); slices 1/3/4 net-zero with no baseline change.
  `plan_builder_utils.rs` **13,339 → 4,874 lines**. Gates each slice: 1612 lib +
  529 integration (incl `corpus_sweep` + `sql_golden`) + 1 ratchet + 7 unit, 0
  failures; goldens + corpus byte-identical (no churn); fmt/clippy clean;
  warning-free `--tests` build. **This completes Phase-2 §5.1 module moves.** Next:
  P2.7 (D1 `with_clause_key` dedup) or Phase-4 decomposition of the moved giants.

- 2026-07-27: **P2.5 D2 dedup — CTE property-rewriter family** (P-3 refactor lane)
  — the four near-identical CTE property-rewriters (two operator wrappers
  `rewrite_operator_application_for_cte`/`_join` + two `RenderExpr` helpers
  `_simple`/`_operand`, all colocated in `cte_rewrite.rs` after sub-slices A–C)
  collapsed into: the two public wrappers (unchanged signatures) → one shared
  `rewrite_operator_application` core → one `rewrite_render_expr_for_cte` core,
  parameterized by a `Copy` `CteAliasPolicy` enum (`Keep` = keep the property's
  alias + unconditional encode; `Rewrite(cte_alias)` = rewrite alias + the
  double-encode `is_cte_column` guard + the info log). **Byte-identical**: this is
  a behavior-preserving dedup — each policy reproduces exactly one former
  function's behavior, so corpus + goldens are unchanged (the equivalence proof,
  since source structure changed and byte-diff-vs-main does not apply to a dedup).
  The plan's §5.2 idea of applying the double-encode guard *universally* (under
  `Keep` too) is the still-open transition-assert question — deliberately NOT
  folded in, since it would change `Keep` semantics (ground rule: no semantic
  change in a consolidation). Left as a separate follow-up. Net: −2 functions,
  −~35 lines. **This completes P2.5.** Gates: 1612 lib + 529 integration (incl.
  `corpus_sweep` + sql_golden) + 1 ratchet + 7 unit, 0 failures; no golden churn;
  ratchet net-zero; fmt/clippy clean; warning-free `--tests` build. Next: P2.6
  with_to_cte.
- 2026-07-27: **P2.5 sub-slice D — cte_graph_joins_rewrite (LogicalPlan-level CTE
  rewriters)** (P-3 refactor lane) — the contiguous LogicalPlan-level CTE-ref
  rewrite block (`rewrite_logical_expr_cte_refs`, the 3 alias walkers deferred
  from P2.4 — `find_fresh_table_scan_aliases_in_plan`/`collect_fresh_scan_aliases`/
  `with_exported_aliases_in_branch` — and the ~400-line `update_graph_joins_cte_refs`,
  old lines 3547–4120, ~574 lines) extracted verbatim to a NEW
  `render_plan/cte_graph_joins_rewrite.rs`. Kept as a separate module from
  `cte_rewrite.rs` because it operates on `query_planner::logical_expr`/`logical_plan`
  types, not render types (the LogicalPlan companion). Only
  `update_graph_joins_cte_refs` has in-module callers (2 sites, already `pub(crate)`)
  so it alone is re-exported; the other 4 are called solely within the new module
  and stay private. **Fully byte-identical — zero visibility changes needed**
  (unlike sub-slices A/C). Ruled out a false-positive external caller
  (`Self::collect_fresh_scan_aliases` in analyzer/graph_join/inference.rs is an
  unrelated same-named method). This completes the P2.5 function moves; only the D2
  dedup remains. Gates: 1612 lib + 529 integration (incl. `corpus_sweep` +
  sql_golden) + 1 ratchet + 7 unit, 0 failures; **byte-identical** (moved block
  diff-clean vs main, no golden churn, ratchet net-zero); fmt/clippy clean;
  warning-free `--tests` build. `plan_builder_utils.rs` 13908 → ~13335. Next: P2.5
  D2 dedup or P2.6 with_to_cte.
- 2026-07-27: **P2.5 sub-slice C — cte_rewrite (join-condition rewrite group)**
  (P-3 refactor lane) — the contiguous join-condition CTE-rewrite group
  (`collect_with_cte_table_aliases`, `strip_table_alias_from_resolved`,
  `rewrite_join_conditions_for_cte_aliases`, old lines 1430–1627) extracted
  verbatim into the existing `render_plan/cte_rewrite.rs`. All three had zero
  external callers (earlier grep "hits" in join_builder were comments), so the
  `pub(crate) use` re-export serves only this module's internal call sites (3
  distinct + the one recursive self-call that moved with its fn). The only
  non-verbatim change is widening all three `fn`→`pub(crate) fn` so the re-export
  reaches them (documented at each site). `super::`-qualified deps (`CteSchemas`,
  `render_expr::*`, `UnionItems`, `FromTableItem`, `map_render_expr`) resolve from
  the new sibling module unchanged. Zero logic edits. Gates: 1612 lib + 529
  integration (incl. `corpus_sweep` + sql_golden) + 1 ratchet + 7 unit, 0
  failures; **byte-identical** (moved block diff-clean vs main modulo the 3
  visibility lines, no golden churn, ratchet net-zero); fmt/clippy clean;
  warning-free `--tests` build. Next: P2.5 sub-slice D.
- 2026-07-27: **P2.5 sub-slice B — cte_rewrite (CTE-name remap pair)** (P-3
  refactor lane) — the tightly-coupled CTE-name remap pair
  (`remap_cte_names_in_expr` + `remap_cte_names_in_render_plan`, old lines
  1385–1469 and 1513–1567) extracted verbatim into the existing
  `render_plan/cte_rewrite.rs`. Two non-contiguous deletions (they were separated
  by the unrelated `rewrite_count_to_conditional` / `quote_qualified_col` helpers,
  which stay put). `pub(crate) use` re-export for `remap_cte_names_in_render_plan`
  (2 internal callers); `remap_cte_names_in_expr` has no caller left in
  plan_builder_utils (it was only invoked by the two moved fns) so it is not
  re-exported — it lives on as a `pub fn` used internally by `_in_render_plan`.
  Zero logic edits. Gates: 1612 lib + 529 integration (incl. `corpus_sweep` +
  sql_golden) + 1 ratchet + 7 unit, 0 failures; **byte-identical** (both fn bodies
  diff-clean vs main, no golden churn, ratchet net-zero); fmt/clippy clean;
  warning-free `--tests` build. Next: P2.5 sub-slice C.
- 2026-07-27: **P2.5 sub-slice A — cte_rewrite (expression-rewriting cluster)**
  (P-3 refactor lane) — the self-contained CTE-expression-rewriting cluster
  (`rewrite_operator_application_for_cte`, `rewrite_operator_application_for_cte_join`,
  `rewrite_render_expr_for_cte_simple`, `rewrite_render_expr_for_cte_operand`, old
  lines 342–453) extracted to a new `render_plan/cte_rewrite.rs`. `pub(crate) use`
  re-exports for the externally-called `..._for_cte` (join_builder) and the
  internally-called `..._for_cte_join` (2 sites in plan_builder_utils). The only
  non-verbatim change is widening `rewrite_operator_application_for_cte_join` from
  `fn` to `pub(crate) fn` so the re-export can reach it (documented at the site) —
  same transition-visibility pattern as P2.1/P2.2. **P2.5 is being sub-sliced**
  because its §5.1 home is ~13 fns across 3 scattered bands (much larger/entangled
  than P2.1–P2.4, and some listed fns actually belong to P2.6's giant builders);
  remaining P2.5: `remap_cte_names_*`, `rewrite_logical_expr_cte_refs`,
  `update_graph_joins_cte_refs`, the P2.4-deferred alias walkers, D2 dedup. Gates:
  1612 lib + 529 integration (incl. `corpus_sweep` + sql_golden) + 1 ratchet + 7
  unit, 0 failures; **byte-identical** (moved-fn bodies diff-clean vs main modulo
  the one visibility line, no golden churn, ratchet net-zero); fmt/clippy clean;
  warning-free `--tests` build. Next: P2.5 sub-slice B.
- 2026-07-27: **P2.4 — plan_predicates module move** (P-3 refactor lane) — the
  WITH-detection predicate group (`has_with_clause_in_tree`,
  `has_with_clause_in_graph_rel`, `plan_contains_with_clause`, old lines
  2008–2098) extracted verbatim to a new `render_plan/plan_predicates.rs`.
  `pub(crate) use` re-exports for the two production-called names left in
  `plan_builder_utils`; `has_with_clause_in_tree` has no production caller (only
  the P1.2 characterization tests use it) so it is imported directly by the test
  module instead of re-exported (keeps the lib build warning-free). Zero logic
  edits. **Scoped down from §5.1's premise**: the band also listed the private
  fresh-scan / with-exported alias walkers, but those are coupled to P2.5's
  cte_rewrite fns (`update_graph_joins_cte_refs`/`rewrite_logical_expr_cte_refs`),
  so they ride with P2.5 rather than churn visibility ahead of their callers
  (§8.3 no-drive-by); the `plan_builder_helpers` second copy of
  `has_with_clause_in_graph_rel` (`pub(super)`, different semantics) is the
  flagged D-cluster duplicate and is left untouched (separate dedup). §5.1 table
  + §9 checklist + P-3 updated. Gates: 1612 lib + 529 integration (incl.
  `corpus_sweep` + sql_golden) + 1 ratchet + 7 unit, 0 failures; **byte-identical**
  (moved-fn bodies diff-clean vs main, no golden churn, ratchet net-zero);
  fmt/clippy clean. Next refactor slice: P2.5 cte_rewrite.
- 2026-07-27: **P2.3 — clause_extractors module move** (P-3 refactor lane) — the
  pure clause extractors remaining in `plan_builder_utils.rs`
  (`extract_having`/`extract_order_by`/`extract_limit`/`extract_skip` +
  `extract_sorted_properties`, old lines 1467–1560) extracted verbatim to a new
  `render_plan/clause_extractors.rs`, `pub(crate) use` re-exports left in
  `plan_builder_utils` so all `super::plan_builder_utils::extract_*` call sites
  and `properties_builder`'s direct import keep resolving. Zero logic edits.
  **Stale-premise correction**: §5.1 named an 8-function group
  (`filters/from/group_by/having/order_by/limit/skip/distinct`) but
  `extract_filters/from/group_by/distinct` had already migrated to
  `filter_builder.rs`/`group_by_builder.rs` via incremental work, so P2.3's real
  scope was the 5-function remainder (§5.1 table + §9 checklist updated to match).
  Gates: 1612 lib + 529 integration (incl. `corpus_sweep` + sql_golden) + 1
  ratchet + 7 unit, 0 failures; **byte-identical** (no golden churn, corpus
  snapshot unchanged, ratchet net-zero); fmt/clippy clean. Next refactor slice:
  P2.4 plan_predicates.
- 2026-07-27: **Doc reconcile + branch prune** (housekeeping, no code) — §2 queue
  status lines brought current after the 07-19..27 batch: P-1 marked
  clean-pool-exhausted with the full shipped list (~20 fixes) + the next picks
  (live-DB-oracle #606 variants / #504, ClickHouse now up); P-3 P2.2 marked MERGED
  (#660, `3776d0a9`); P-4 header + Next updated (F3/F4 merged, #602 follow-up #662
  merged as #663, #595 closed). Pruned all merged branches: 5 dead local
  (`fix/662`, `refactor/f2c`, `review-641/659/683` — all already on main via
  squash) + 9 merged remote `fix/*` families (#465/#484/#504/#524/#536/#543/#544/
  #546/#549); `git fetch --prune` cleared the rest. Only `main` + the two
  `release/v0.6.{4,5}-dev` branches remain.
- 2026-07-27: **#580 — multi-type VLP endpoint id-property crash / silent-empty**
  (P-1 bug lane, #715, `c2789908`) — a multi-type VLP (`[:R1|R2*..]`, or untyped
  `[r]`) endpoint's id property (`u.user_id`) was projected as
  `JSONExtractString(t.{start,end}_properties,'user_id')`. Two failures: (1) Code
  215 NOT_AN_AGGREGATE — the GROUP BY builder resolves the same id to native
  `t.start_id` (#538), so SELECT and GROUP BY were different expressions; (2)
  silent-empty non-aggregate — the JSON blob key is qualified `"u_1.user_id"`
  when the column name is ambiguous across the branch's JOINed tables, so
  `JSONExtractString(blob,'user_id')` returns `''`. Fix: when the property is the
  endpoint node's single-column `node_id` AND the endpoint is genuinely
  single-type, project the native `start_id`/`end_id` (matching the working
  single-type path); `build_aliased_group_by` then unifies both sides. The
  single-vs-multi discriminator reads the resolved `TYPE::FROM::TO` composite keys
  in `gr.labels` (orientation-correct side) — the planner collapses a
  genuinely-multi-type endpoint to one inferred GraphNode label, so `TableCtx`/
  `extract_node_labels` can't be trusted. LIVE-VERIFIED: typed agg → Post 1 5 /
  User 1 7; end `u:User` → 2 6; untyped-`[r]` agg → 1/AUTHORED/2, 1/FOLLOWS/3,
  1/LIKED/1 (bonus crash fix); multi-type far endpoint `x.post_id` stays JSON (no
  over-fire); single-type unchanged. Adversarially reviewed (first cut over-fired
  onto the collapsed-label far endpoint; refined to composite-key discriminator +
  boundary test). Net golden diff = the untyped-`[r]` case only, both dialects.
  Pre-existing broader non-id ambiguous-JSON-key silent-empty (e.g. `u.city`
  grouping) + composite-id multi-type mismatch → follow-up #716.

- 2026-07-26: **#606 — self-ref FK-edge VLP relationship-uniqueness** (P-1 bug
  lane, #712, `07268010`) — `generate_fk_edge_base_case` + `_recursive_append` /
  `_recursive_prepend` enforced node-uniqueness and carried no `path_edges` at
  all. Added `build_fk_edge_tuple`; `path_edges` seeds `(from_id,to_id)` in the
  base and extends the per-hop `(child,parent)` tuple in both arms, cycle check on
  the tuple. Same `uses_edge_uniqueness()` gate (shortestPath + zero-hop stay
  node-unique). LIVE-VERIFIED against a cyclic FK fixture: 12 edge-unique trails
  vs old 9 over `*1..3` (recovers 3 cycle-closing paths). Adversarially reviewed
  (0 blocker; rendered every arm, confirmed all tuples canonically (child,parent);
  multi-hop base stub is dead code; wrapper carries path_edges via SELECT *).
  MINOR pre-existing (composite-id FK-edge not composite-aware, identical on main)
  → follow-up #713. Second #606 variant done; weighted/mixed/hetero-poly/
  undirected/multi-type stay open.

- 2026-07-26: **#606 — denormalized VLP relationship-uniqueness** (P-1 bug lane,
  #709, `1b4feba2`) — `DenormalizedCteStrategy` range VLP enforced node-uniqueness
  (`NOT has(vp.path_nodes, next.to)`), silently dropping valid node-revisiting
  paths. Mirrored #598 into the denorm strategy: `path_edges` seeds/extends the
  `(from,to)` edge tuple, cycle check on that tuple. Gated
  `shortest_path_mode.is_none() && effective_min_hops()>=1` (zero-hop + shortestPath
  stay node-unique — verified base/recursive shape-safe). LIVE-VERIFIED against a
  cyclic fixture: 14 edge-unique trails vs the old bug's 7 over `*1..3`. Golden
  corpus regenerated (denorm only). Adversarially reviewed (0 blocker/major; MINOR
  parallel-edge under-count is a pre-existing denorm limitation this PR strictly
  improves → follow-up filed). Denorm variant of #606 done; fk-edge/mixed/
  edge-to-edge/heterogeneous-polymorphic recursive generators stay open.

- 2026-07-26: **#705 — shared exhaustive EXISTS predicate rewriter** (P-1 bug lane,
  #707, `1fe800ca`) — both #587/#640-s3 predicate mappers hand-rolled a partial
  recursion, leaking a CASE/InSubquery-nested property ref as a raw column (Code
  47). Extracted one exhaustive `map_exists_predicate_props`; both delegate.
  Byte-identical for covered shapes. Adversarially reviewed (0 defects; None-vs-
  unwrap equivalence + Operator-merge both confirmed safe). #705 closed.
  bug lane, #704, `90d5697b`) — `MATCH (a),(c) WHERE EXISTS { (a)-[:R]->(c) WHERE
  <pred> }` was loud; now emits the both-outer correlated subquery (no inner JOIN)
  with `map_exists_outer_predicate` mapping refs by each endpoint's schema.
  Direction-aware; VLP/composite/undirected/single-outer guards preserved. I caught
  a function-nested-predicate leak myself before review (added ScalarFnCall/List
  recursion). Adversarially reviewed (0 blockers; 2 pre-existing loud MINORs shared
  with #587 → follow-up #705). Shapes 2/4/5 remain open on #640.
  #702, `e82a5a5a`, test-only) — verified the 3-arm UNION repro renders correctly
  on main (middle post-WITH arm correlates on the CTE column `a_c.p1_a_user_id`,
  fresh-MATCH arm on base-table `a.user_id`, `WHERE c > 0` → HAVING), fixed as
  collateral of #587 `resolve_correlation_id_sql` + carry-id-across-barrier. Added
  a regression test. #595 closed.
  #700, `42e87215`, test-only) — verified all residual shapes (OPTIONAL
  anchor-filter, WITH id-property, WITH+aggregate grain, bound RETURN r,
  DISTINCT, shortestPath+name) now render correctly on main, resolved as
  collateral by #630/#659/#677/#678; the `__order_col` alias-mangling path is
  gone. Added a dedicated regression test locking shapes A/B/D/E. #620 closed.
  `e34cead8`) — a multi-sub-CTE VLP (shortestPath/min-hops: `{name}_inner` +
  `{name}` wrapper in one RawSql blob) in both UNION arms emitted Code 179 on the
  derived `vlp_a_b_inner` (#618 renamed only the outer). Fix discovers the derived
  family (`{base}_{suffix} AS (` headers, string-literal-aware) and renames it with
  the base via the #618 structural rewriter. Two-layer safety (loose discovery +
  strict structural rewrite). Byte-identical #618 single-CTE + single-arm.
  Adversarially reviewed with isolated-build differential (0 defects). #642 closed.
  bug lane, #696, `03d61403`) — a non-self-ref FK-edge with a composite FK emitted
  `f.region = c."forum_region, forum_id"` (comma-joined FK wrapped as one bogus
  identifier → Code 47). The `FkEdgeJoin` non-self-ref Right/Left branches used
  `Identifier::Single(resolve_column(…))`; fixed to `from_comma_separated` +
  `resolve_identifier` (mirrors the #646 self-ref path), zipping into per-column
  equalities. Byte-identical single-column; self-ref untouched; new fixture +
  golden. Adversarially reviewed (0 defects). Part 1 (loud order/arity guard)
  still open on #672.
  #694, `2fdf98f8`) — `EXISTS { (a)-[:R]-(b) WHERE b.p }` failed loud; #587 covered
  only directed. `generate_exists_filtered_graph_rel_sql` now handles
  `Direction::Either` via the OR-of-both-orientations correlation (fused into the
  JOIN ON), mirroring `join_builder.rs`. Homogeneous edges render; heterogeneous
  undirected + composite/denorm/polymorphic stay loud (role-ambiguity + #587
  guards); directed byte-identical. Adversarially reviewed (0 defects). Shapes 2–5
  remain open on #640.
  `3e6d6078`) — `WITH a.code AS x, b.code AS y` over a denorm VLP rendered
  `t.start_code`/`t.end_code` (Code 47); the denorm CTE projects `start_id`/`end_id`.
  `DenormalizedCteStrategy` was the sole VLP strategy hardcoding the id column's
  `cypher_property` to `"id"` (vs the shared `build_vlp_column_metadata`'s real
  logical name), so the #620/#677 WITH-item id pre-pass never matched. Fix resolves
  the logical node_id property name; composite + multi-label-table (zeek `dns_log`)
  guards keep the pre-existing loud behavior (byte-identical to main). FK-edge
  self-ref + closed-VLP variants already render correctly on main (#677). #678 closed.
  Adversarially reviewed (0 blockers; both MINORs — loud→silent edge + comment —
  addressed).
  (head `f60be99f`) = `success`. Closes the red streak open since ~07-13. Final
  layer cleared by **#690** (`f60be99f`): `test_unwind_with_match` generator
  String-vs-Int fix, `test_external_users_with_access` xfail restored (+#689 filed),
  `test_vlp_with_and_aggregation` xpass marker removed. P-0 now folds into standing
  nightly-triage duty (§3).
- 2026-07-26: **#683 residual 1 — denorm anchor count(a)** (P-1 bug lane, #685,
  `f8a69ad7`) — `count(a)` on a denorm OPTIONAL-VLP anchor rendered `count(a.code)`
  (logical node_id) but the `__denorm_scan_a` CTE exposes physical `origin_code` →
  Code 47. The ANCHOR sibling of #659 (which fixed the VLP-endpoint variant); the
  earlier investigation was blocked because the WITH-path anchor-id helper's
  traversal excludes VLP. Fix: extend #644's `rewrite_denorm_optional_vlp_anchor_scan`
  (which already computes the anchor physical id `from_id_col` + rewrites the VLP
  JOIN key) to mirror the `(anchor_alias, logical_id) → physical_id` rewrite across
  SELECT/GROUP BY/HAVING/ORDER BY, via the exhaustive `map_render_expr` (§5 walker
  discipline). ALL #644 guards reused → end-anchored/reversed, composite,
  anchor-gate, chained-VLP stay loud unchanged. Adversarial review 0 blockers
  (guard chain airtight + no over-fire, main-vs-PR differential). +1 curated + 2
  corpus goldens; no existing golden flipped. Residual 2 (composite-VLP malformed
  SQL, #604/#605/#627 family) stays open under #683.

- 2026-07-26: **#659 VLP count(<endpoint>) endpoint-id resolution** (P-1 bug lane,
  #682, `2a2d900f`) — `count(b)` over a VLP endpoint rendered `count(vt0.end_code)`
  (a column the CTE never projects → Code 47). Root: `count(b)` normalizes to
  `count(b.<logical_id>)` (e.g. `b.code`) UN-db-translated, so it misses
  `cte_column_mapping` (keyed on db_column) in `rewrite_render_expr_for_vlp_with_endpoint_info`
  and the prefix-fallback built `end_code`. Fix (miss-fallback ONLY, mirrors
  #620/#677 — NOT the reverted drop-the-redundant-column prototype): thread
  `id_property_by_alias` (built at the `rewrite_vlp_union_branch_aliases` caller via
  `get_node_label_for_alias`/`find_denorm_connection_node_label` + `node_id.column()`,
  composite-safe → stays loud per #605); on the id-property miss, resolve to
  `VLP_START/END_ID_COLUMN`. Broader than the ticket: also fixed the STANDARD-schema
  variant (`data_security` `count(g)`/whole-node `RETURN target` dangled `end_group_id`;
  2 corpus goldens corrected dangling→correct, value-identical) and zeek `count(b)`
  (was `count(t."end_id.orig_h")`, also dangling on main). Removed a now-passing xfail.
  Zeek #545/#558/#559 dotted-column contract BYTE-IDENTICAL (they db-translate → HIT the
  map, never reach the fallback). No metadata-builder/SQL-emitter change. +5 regression
  goldens. Adversarial review: isolated main-vs-PR differential, 0 blockers, no over-fire,
  no zeek regression; caught that the `!is_composite()` guard also averts a
  `NodeId::column()` panic-on-composite. Residuals (denorm anchor `count(a)`,
  composite-VLP malformed SQL) → #683. Gates: 1611 lib + 222 sql_golden + corpus (2
  corrected, 5 new) + ratchet net-zero.

- 2026-07-25: **#641 chained-undirected-optional loud-gate holes** (P-1 bug lane,
  #680, `fe6de435`) — two shapes slipped past the #589 loud gate and stayed
  silently single-direction (dropping the undirected hop's reverse-orientation
  rows). **Hole 1:** the `LogicalPlan::Union` arm of `transform_bidirectional`
  (`bidirectional_union.rs`) caught ALL errors (`Err(_) => input.clone()`),
  swallowing the fatal `UnsupportedPattern`; a chained-undirected-optional inside
  a UNION branch kept rendering single-direction. Fixed by propagating
  `UnsupportedPattern` (matching the analyzer/mod.rs call-site contract) while
  still tolerating other errors — rewrote the `.map()` as a `for` loop so the
  early return is expressible. **Hole 2:** `has_chained_optional_nested_undirected_edge`
  keyed only on the OUTER hop being `Direction::Either`, so undirected-inner +
  directed-outer slipped through; widened to fire when the chained optional pair
  (junction not a CartesianProduct = outcome #2) has the outer OR nested-inner hop
  undirected. Both remain loud-only (real fix needs the anchor-LEFT-JOIN-onto-match-
  union render, #589/#583). Over-fire boundary held by the `inner.is_optional ==
  Some(true)` guard (#492-B3 shared-alias REQUIRED chains stay OK). +2 unit tests,
  +2 corpus `.err` goldens. Adversarial review: full 1201-query differential, only
  the 2 new queries flip OK→loud (zero regressions), loud verdict confirmed
  justified by inspecting main's NULL-anchor-garbage / single-direction SQL. Corpus
  byte-identical otherwise; 1611 lib + ratchet net-zero.

- 2026-07-25: **#620 VLP WITH-item endpoint id-projection** (P-1 bug lane, #677,
  `079571fc`) — `WITH a.user_id AS x` (also DISTINCT / `count(b)` / mixed) over a
  variable-length path projected the endpoint *id* property as
  `t.start_user_id`/`t.end_user_id`, columns the VLP CTE never defines (it
  special-cases the id column as `start_id`/`end_id` = VLP_START/END_ID_COLUMN,
  while non-id props get `start_{db_col}`). The WITH-item rewriter
  (`vlp_rewrite::rewrite_render_expr_for_vlp_with_from_alias`) blindly prefixed
  the column name → only the id property mismatched → Code 47 at execution. Fix:
  targeted pre-pass `rewrite_vlp_id_property_columns` (vlp_rewrite.rs) run before
  the generic prefix rewrite at the `build_chained_with_match_cte_plan` WITH-item
  site, using the VLP CTE metadata's `is_id_column` + `cypher_property` to rewrite
  the endpoint id-property PropertyAccess to `t.start_id`/`t.end_id` (moving it off
  the endpoint alias so the generic rewriter then skips it). Affects directed AND
  undirected: corrected an existing corpus golden (`test_vlp_with_and_aggregation`,
  directed `*1..2->` `COUNT(DISTINCT u2.user_id)`) that was locking silently-broken
  `count(DISTINCT t.end_user_id)` → `count(DISTINCT t.end_id)`. Collision-immunity
  is structural: `build_vlp_column_metadata` sets `is_id_column` true ONLY for the
  real node_id, never via the `_id`-suffix heuristic — so composite-id sub-columns
  (`bank_id`/`account_number` → own `start_bank_id` cols, no truncation to the
  `start_id` concat) and `_id`-suffix property collisions (`author_id`) are left
  alone (adversarially verified). +5 regression goldens. Scope: standard-schema
  single-WITH-barrier id projection. Out: FK-edge self-ref / denorm / closed-VLP
  endpoint id-property (pre-existing, byte-identical to main, still loud → **#678**);
  the outer-barrier `.id` alphabetical fallback (#616/#411); OPTIONAL anchor-gate
  (already #621). Gates: 1609 lib + 222 sql_golden + corpus (2 corrected, 5 new) +
  ratchet net-zero; fmt/clippy clean. Adversarial worktree review 0 findings.

- 2026-07-25: **#635 FK-edge coupled rel-var VLP WHERE-filter** (P-1 bug lane,
  #675, `04ac22da`) — **not-a-bug + regression lock**. #635 asked (its own words)
  whether a coupled FK-edge rel-var in a `WHERE` on a variable-length pattern
  dangles `r`. Investigation: it does NOT — the VLP filter push-down (the
  "HOLISTIC FIX Dec 26, 2025", `vlp_rewrite.rs:784-788` + `cte_extraction.rs`
  `relationship_filters`) binds coupled `r.<col>` to the edge-scan alias
  (`start_node`/`new_start`) inside BOTH the base and recursive CTE scans,
  implementing genuine all-hops semantics. `PLACED_BY` (fk_edge) is non-transitive
  so `*1..2` collapses to single-hop (already #633); a real coupled VLP CTE needs
  a self-ref FK-edge (`filesystem_single` PARENT), where WHERE-r works. Differential
  matrix (coupled `filesystem_single PARENT*` vs standard `social FOLLOWS*`): every
  genuinely-dangling shape (`RETURN r`, `count(r)`, post-WITH `WHERE r`) dangles
  IDENTICALLY on coupled and standard → general VLP rel-var *projection* gap (#620),
  NOT coupled-specific. Change is test-only (no source): +3 regression goldens
  (outgoing / incoming-reversed / compound) on `fk_edge_self_ref`, all binding
  `r.parent_id` to the edge-scan alias (no bare `r.` dangle). Corpus byte-identical
  otherwise; sweep deterministic; ratchet net-zero; 515 integration tests. Adversarial
  worktree review 0 findings (reviewer independently traced the recursion against
  concrete filesystem rows to confirm all-hops semantics). Remaining dangling shapes
  retargeted to #620.

- 2026-07-25: **#646 composite self-ref FK-edge** (P-1 bug lane, follow-up to
  #632) — a self-referencing FK-edge (edge table == node table) with a COMPOSITE
  node_id emitted a malformed single-column join `child."parent_region, parent_id"
  = parent.region` → Code 47. #632's self-ref FK-detection used
  `first_col(node_id)` + a `String` compare, so for composite ids the whole
  comma-joined FK string became one bogus quoted identifier. Fix (Left branch
  only — self-ref always routes join_side=Left): compare full column SETS
  (`Identifier::from_comma_separated(from_id).columns()` vs `node_id.columns()`;
  FK = the {from,to} side ≠ node_id) and emit `Composite` Identifiers through
  `resolve_identifier` + `add_identifier_condition` (zips positionally →
  `child.parent_region = parent.region AND child.parent_id = parent.object_id`).
  Byte-identical for single-column self-ref (filesystem PARENT FK=from_id, ldbc
  REPLY_OF FK=to_id) — corpus_sweep 0 changes. New fixture
  `schemas/test/composite_self_ref_fk.yaml` + executable-oracle sql_golden test
  (both directions × both dialects). VLP/CTE-path composite truncation
  (`cte_manager` get_fk_edge_node_id_column `columns[0]` TODO) is a documented
  follow-up, out of scope. Column-order is a positional author invariant (FK
  cols must align with node_id cols), mirroring the non-self-ref composite path.

- 2026-07-25: **#648 untyped count(r) multi-type** (P-1 bug lane) — regression
  from #502 (bisect a10886aa). `MATCH (u:TestUser)-[r]->(o:TestUser) RETURN
  count(r)` where two rel types connect TestUser→TestUser routes through the
  `vlp_multi_type_*` UNION-ALL CTE (aliased `t`, generic `start_id`/`r_from_id`
  cols) but the projection-tagging aggregate rewrite picked the FIRST type's
  `from_id` and kept the Cypher alias `r` → `count(r.follower_id)` against a
  CTE with no such column and an unbound alias → Code 47. Fix: new
  `rel_alias_uses_multi_type_vlp` predicate (`logical_plan/mod.rs`, gated on
  `rel.labels.len() > 1`) + a guard branch in `projection_tagging.rs` mirroring
  the #526 `pattern_union` branch → emit `count(t.start_id)` (NULL-sensitive,
  always-projected) / DISTINCT label-agnostic tuple over alias `t`. Blast
  radius nil: typed count(r), count(*), single-type-untyped count(r), and
  fully-unlabeled count(r) all unchanged (guard fires only on labels.len()>1).
  Scoped diff: corpus `test_count_relationship_with_node_constraints` golden
  flips from the BROKEN `count(r.follower_id)` to `count(t.start_id)` (both
  dialects) — the only corpus transition. +executable-oracle sql_golden test;
  removed py strict-xfail.

- 2026-07-25: **#649 leading UNWIND** (P-1 bug lane, `fix/649-leading-unwind`,
  PR #669) — `UNWIND [...] AS x MATCH (n) WHERE n.p = x RETURN n` (UNWIND as the
  first clause) was rejected; pre-#516 it "passed" only by silently dropping
  everything from MATCH on. `parse_query_with_nom` now parses leading UNWINDs
  before the reading clauses and threads them (leading-first) into the same flat
  `unwind_clauses` list the trailing form uses, so the planner builds the
  identical `Unwind(Match(...))` plan → byte-identical SQL to `MATCH ... UNWIND`.
  NOT a new `ReadingClause::Unwind` variant (an order-preserving Unwind-wraps-
  Match plan was prototyped and dropped the ARRAY JOIN — renderer only emits it
  when Unwind wraps Match). Scoped diff: corpus `test_unwind_list` .err→.sql
  (ARRAY JOIN / LATERAL VIEW), only transition in the 517-golden sweep. Removed
  matrix strict-xfail `test_unwind_with_match`; ldbc_bi_4 now PARSES and fails
  loud `UnionColumnMismatch` (silent-drop → loud, union-arm alignment deferred).
  +3 parser unit tests. Adversarial worktree review: 0 blockers, 2 nits (one
  "keep as-is"). Gates: corpus/sql_golden/1609+513/clippy/ratchet/fmt.

- 2026-07-25: **P-4 F4** — second Phase-C slice, mirrors F3. Added structural
  `subplan: Arc<LogicalPlan>` to `render_expr::ExistsSubquery` (backs `EXISTS { pattern }`)
  alongside the now validated-`sql` cache, so a later slice (#595/#613) can make rewriters
  recurse into it. Byte-identical (C1 — carry + cache): `generate_exists_sql` is already the
  single producer, bake site keeps the `?` (same error boundary) and stores an Arc clone of
  the subplan; all 6 `es.sql` consumers unchanged; the `EXISTS (...)` wrapper stays at the
  emit sites. serde via `#[serde(with = "serde_arc")]`, mirroring the input type. Corpus +
  220 goldens byte-identical; 2,156 tests; clippy clean; ratchet net-zero. Branch
  `refactor/f4-existssubquery-carry-subplan`.
- 2026-07-25: **P-4 F3** — first Phase-C slice. Added structural `pattern: PathPattern`
  to `render_expr::PatternCount` (backs `size((a)-[:R]->(b))`) alongside the now
  validated-`sql` cache, so a later slice (#613) can make rewriters recurse into it.
  Byte-identical (variant **C1** — carry + cache): scoped DOWN from the plan's
  "drop `sql`, render at emit" because that flip isn't byte-identical and has zero
  payoff until a rewriter mutates the pattern (= #613). Extracted `render_pattern_count_sql`
  as the single source of the `coalesce(...,0)` string; kept the `?` at the bake site so
  invalid patterns still abort render at the same boundary (the infallible emit never
  panics — the error-path crux). All 6 `pc.sql` consumers unchanged. Corpus + 220 goldens
  byte-identical; 2,156 tests; clippy clean; ratchet net-zero; adversarial review 0 real
  findings. Branch `refactor/f3-patterncount-carry-pattern`.
- 2026-07-25: **P-4 F2c BLOCKED (docs, #665)** — recorded that F2c is NOT byte-identical:
  the "also add DB column" reverse arms are load-bearing for whole-node expansion (18
  goldens; property surfaces under both Cypher and DB-column names). Needs its own design
  cycle, not a pure deletion.
- 2026-07-25: **P-4 F2a** — deleted the M2 legacy CTE-property resolution
  mechanism (the task-local `cte_property_mappings` field, its four accessors
  `set_/get_/get_all_/clear_`, both producers — the deep-merge
  `populate_cte_property_mappings_from_render_plan` + `cte_extraction.rs` inline
  block, and the bulk `build_cte_property_mappings`/`set_all_render_contexts`
  path — and all three consumers). **Byte-identical** (2,156 Rust tests + 517
  corpus + 220 goldens unchanged; clippy clean; ratchet net-zero). De-risked
  before deletion with a **stub-probe experiment** (the F1 lesson — a green net
  can be silent on the class that matters): stubbing the read accessors to
  return nothing was byte-identical everywhere, and instrumenting the real
  accessors showed M2 fires 36× but is fully covered by the forward path —
  `cte_column_resolver`'s M2 fallback is never reached (0/36; forward
  `plan_ctx.get_cte_column` covers it), and `select_builder`'s 36 hits are all
  the rule-6 `p{N}_{alias}_{prop}` form that `cte_column_name()` reconstructs
  identically (0 divergences). Hazard re-encountered and avoided: the *local
  parameter* also named `cte_property_mappings` on
  `rewrite_logical_expr_cte_refs`/`update_graph_joins_cte_refs` is a different
  map (M3 `scope_cte_variables`) and was left intact. Branch
  `refactor/f2a-delete-m2-cte-property-mappings`. Next: F2b or Phase C.
- 2026-07-21: **P-4 F1b (#602)** — first F1b intentional-diff hunk. Post-WITH MATCH
  continuation from a WITH-projected node joined on the wrong column
  (`t2.user_id = u.post_id`, Code 47) when a second passthrough WITH barrier was
  present: the node's label was re-derived per barrier and arrived EMPTY after the
  passthrough (source `GraphNode` gone), so the `.id` operand couldn't resolve and
  the SQL-gen `.id` fallback alphabetically mis-picked `Post.post_id` (#616 class).
  Fixed by a persistent `carried_labels` map on `WithBarrierScope` (survives
  `reset()`) threading the label forward across barriers; gated on non-empty
  `per_alias_mapping` so scalar rebinds don't inherit a stale node label (adversarial
  review caught that loud→silent edge, fixed + regression-tested). No projection
  injection — the id column is produced then pruned, so resolving the operand lets
  `prune_cte_columns` retain it. Live-verified (baseline Code 47 → correct rows,
  fc/posts cross-checked); cross-schema standard/denorm/polymorphic fixed (denorm/poly
  silent-wrong on main), composite stays loud (follow-up), fk_edge unchanged. Corpus
  byte-identical; +3 regression goldens; ratchet net-zero. Branch
  `fix/602-postwith-continuation-label-carry`. #595→F4, #613→F3, #643 remain.
- 2026-07-20: **P-4 F1** — made the render-site forward registry (M1)
  authoritative for CTE-scoped property resolution and deleted the legacy M2
  render-site fallback (`get_cte_property_from_context` wrapper) + its import.
  Byte-identical consolidation (corpus 1,082 + all goldens unchanged), NOT the
  intentional-diff slice. Discovery that reshaped the slice: F0's "M1 fires 0× at
  the render site" held only for node exports — a direct probe showed M2's 210
  render-site hits are all **scalar / composite CTE exports** (`id.id`,
  `e_id_n.id` from `WITH u.user_id AS id`), whose empty `property_mapping` left
  BOTH M1 and M3 returning `Unresolved` (so F0's assert, which loops the mapping,
  never covered them). Deleting M2 without a replacement regressed `.id` via the
  render-site id-pseudo-property block (→ alphabetical `post_id`, #616-class).
  Fix: registry identity self-map for empty-mapping exports in
  `publish_alias`/`publish_composite` (kept OUT of the M3 scope map, whose
  empty-test drives node-vs-scalar expansion) + a `sql_alias == table_alias.0`
  render-site guard reproducing M2's FROM-alias keying, which also closes the
  #593 cross-arm alias leak (M1's registry is Cypher-alias-keyed + global, not
  arm-scoped like M3). +2 regression tests (unit + golden). #595/#602/#613/#643
  re-scoped to F1b (M3-path hunt) + Phase C. Branch
  `refactor/f1-scalar-forward-path`.
- 2026-07-20: **P2.2** second Phase-2 module MOVE — pattern-comprehension SQL
  string-emitting group extracted verbatim from plan_builder_utils.rs to
  `render_plan/pattern_comprehension_sql.rs` (31 fns, 2,629 lines, `pub(crate)`
  re-exports, zero logic edits; 12 fns + `PcCteResult` struct/fields +
  2 stay-behind helpers widened to `pub(crate)` as the only changes). Per-function
  byte-diff vs origin/main verified identical (modulo those visibility widenings +
  one benign fmt sig-reflow); 210 goldens + 1,082-query corpus byte-identical;
  ratchet net-zero (schema/dialect axis tokens relocated pbu→new module). Branch
  `refactor/p22-pattern-comprehension-move` (delivered, not yet merged). Next
  refactor slice: P2.3 clause_extractors.


- 2026-07-20: **#657** P2.1 first Phase-2 module MOVE — VLP expr-rewriting group
  extracted verbatim from plan_builder_utils.rs to `render_plan/vlp_rewrite.rs`
  (796 lines, `pub(crate)` re-exports, zero logic edits). Reviewed MERGE (0
  findings, per-function byte-diff verified); 210 goldens + corpus byte-identical;
  ratchet net-zero. Also merged **#655** P-4 forward-resolution plan +
  **#656** PRIORITIES sync. Next refactor slice: P2.2.

- 2026-07-20: **PR flow adopted** (repo has branch protection). Merged to
  `origin/main` (squash, admin — sole dev can't self-approve): **#650** P-2/P1.2
  five-WITH `walk()` (`3562ae0f`), **#652** #647 end-anchored OPTIONAL VLP
  (`91475be3`), **#651** P-5 S1 stats anchor (`65e2008c`), **#653** P-0 nightly
  triage (`ba8106c8`), **#654** STATUS.md refresh (`de865d85`). Also
  fast-forwarded origin/main up from #605 — the whole week's backlog (#607–#645
  + docs) had been local-only. In flight: **#655** P-4 forward-resolution plan
  (docs), P2.1 vlp_rewrite move, #644 denorm OPTIONAL-VLP fix.
- 2026-07-20: filed **#648** (untyped `count(r)` multi-type → Code 47, #502
  regression) and **#649** (leading-UNWIND parser gap) from P-0 triage; **#647**
  fixed (verified vs live Neo4j).

- 2026-07-19: #645 reversed OPTIONAL-VLP anchor gate (68666fda); #632
  self-ref FK-edge join inversion (94e788cb); #621 OPTIONAL-VLP anchor
  gate fold (006ccc0d). Doc created; §9 of REFACTORING_SAFETY_PLAN.md
  reconciled.
