# Edge constraints: one Cypher binding for every mechanism

Status: **implemented** (#1649, merged 2026-12-29; proposed
2026-12-28), Wave 5 of the 37-issue programme
(`docs/superpowers/specs/2026-12-24-clickgraph-open-issues-37-design.md`, W5
row). Issue: #1402. Implements nothing itself; the implementation PR follows
this spec. S11h (`EXPLICIT_SCOPE.md` §10) landed the current split; this spec
removes it. Verified against upstream `1d1c4557` by grep and sql-only probes
(probe evidence in §Problem).

## Problem

A relationship definition may carry a `constraints:` expression over its two
nodes (`from.<prop>`, `to.<prop>`, stored orientation). The same text is
today compiled by three mechanisms that disagree on its meaning:

| # | Mechanism | Seam (verified at `1d1c4557`) | How the text is read |
|---|---|---|---|
| 1 | Single hop (bind) | `bind_edge_constraint` `src/bound_plan/expr.rs:1170`, called from `Lowerer::edge_constraint` `src/bound_plan/lower/mod.rs:3551` (via `rel_constraint` `:3501`); demand side `constraint_reads` `:9835` / `rel_constraint_exprs` `:9873` (`:9902`) | Parsed as Cypher (`parse_expression`), `from`/`to` bound as the hop's `VarId`s, rendered by the normal expression renderer (`Lowerer::expr`, `src/bound_plan/lower/expr.rs:293`) |
| 2 | Union of definitions (text) | `constrained_rows` `src/bound_plan/lower/mod.rs:4342`, `compile_constraint` call at `:4390` | String replacement of `from.`/`to.` by `__cg_cfrom`/`__cg_cto` columns, rest passed to ClickHouse verbatim |
| 3 | One-definition walk (text, generator) | `generate_edge_constraint_filter` `src/sql_generator/emitters/clickhouse/variable_length_cte.rs:456` (base step, `compile_constraint` at `:478`) and `generate_edge_constraint_filter_recursive` `:520` (own string `replace`, `from.` → `vp.end_cg_<prop>`, `to.` → `end_node.<col>`); carried props decided by `constraint_carried` `src/bound_plan/lower/path.rs:296` (text `match_indices`) | String replacement, rest passed verbatim; recursive arm parenthesizes (S11h review) |

`compile_constraint` itself is `src/graph_catalog/constraint_compiler.rs:50`
(`replace_property_references` `:77` scan-replace, `resolve_property_to_column`
`:119` column-only). Three further callers use it only as a validator, so the
text path's refusals leak into mechanism 1: `edge_constraint` `mod.rs:3566`
(single hop), `constrained_rows` `:4390` (above), and the walk gate at
`mod.rs:4724`. `validate_edge_constraints` (`src/graph_catalog/config.rs:2298`)
is warn-only (substring check for `from.`/`to.`).

### Probe evidence (sql-only, `1d1c4557`)

Schema: node `P(id, born, name, tag)`, edge `K` (`P→P`) carrying the
constraint, edge `L` unconstrained. Shapes: single `[:K]`, walk `[:K*1..1]`
(base, mechanism 3a), walk `[:K*1..2]` (base + recursive, 3b), union
`[:K|L]` (mechanism 2). All `RETURN count(*)`. Emitted constraint fragment
per shape:

| Constraint | Single (1) | Walk 1..1 base (3a) | Walk recursive (3b) | Union (2) | Cypher meaning |
|---|---|---|---|---|---|
| `from.born < to.born < 1990` | `v0.born < v2.born AND v2.born < 1990` | `start_node.born < end_node.born < 1990` | `vp.end_cg_born < end_node.born < 1990` | `__cg_cfrom.born < __cg_cto.born < 1990` | chained = conjunction; text paths left-associate in ClickHouse → **silent wrong answer** |
| `from.name STARTS WITH 'A'` | `startsWith(v0.name, 'A')` | `start_node.name STARTS WITH 'A'` (raw) | raw | raw | ClickHouse syntax error on 3a/3b/2 |
| `from.name =~ 'A.*'` | `match(v0.name, '^A.*\\z')` | raw `=~` | raw | raw | ClickHouse syntax error on text paths |
| `(from.born > 1970) XOR (to.born > 1970)` | `xor(v0.born > 1970, v2.born > 1970)` | raw `XOR` | raw | raw | ClickHouse syntax error on text paths |
| `from.tag = 'from.x'` | **refused** (validator at `mod.rs:3566`: property `x` not found) | **refused** (`mod.rs:4724`) | — (gate refuses first) | **refused** (`mod.rs:4390` path) | literal is data; should match `tag = 'from.x'` |
| `from.tag = 'from.tag'` | `v0.tag = 'from.tag'` (correct) | `start_node.tag = 'start_node.tag'` (**literal rewritten**) | `vp.end_cg_tag = 'vp.end_cg_tag'` (**rewritten**) | `__cg_cfrom.tag = '__cg_cfrom.tag'` (**rewritten**) | silent wrong answer on text paths |
| `from.name + to.name = 'AnnBob'` | `v0.name + v2.name = 'AnnBob'` (the `+` token; ClickHouse reads it as `plus` on strings and errors at execution) | raw `+` | raw `+` | raw `+` | concatenation; currently a loud ClickHouse error everywhere (see Resolution) |
| `from.born / 10 > to.born / 10` | `v0.born / 10 > v2.born / 10` | identical text | identical | identical | shapes agree; float vs integer division is **#1605**, not this spec |

Drift vs the issue body and its 2026 comment on `38fabc22`: XOR now renders
on single hops (was refused); string `+` now emits the `+` operator text on
single hops, which ClickHouse executes as `plus` on strings (a ClickHouse
error already then — sql-only probes cannot show the execution error);
`'from.x'` is now refused on *all* shapes because the
validator calls (`mod.rs:3566/4724`) run `compile_constraint` before binding.
The chained-comparison silent wrong answer and the literal rewrite are
unchanged. Owner live counts on `38fabc22` (6-node graph, `count(*)`,
Neo4j-correct last column): chained 10 single / 30 walk / 30 union / **10**;
STARTS WITH 10 / CH error / CH error / 10; `=~` 10 / error / error / 10;
XOR refused / error / error / **18**; string `+` CH error everywhere / **1**;
`from.tag = 'from.x'` refused everywhere / **10**; division 15 everywhere /
**12** (integer division, #1605).

## Resolution (picked)

**One representation: bind the constraint once as a Cypher expression and
render that one bound expression through every mechanism's aliasing.**
`bind_edge_constraint` (`expr.rs:1170`) is generalized from a single-hop
helper into the only constraint compiler:

- It already returns a `LogicalExpr` over the `from`/`to` `VarId`s with
  subqueries and locals refused (`expr.rs:1193-1216`). That becomes the
  contract for all callers; no caller parses or rewrites the text again.
- Each mechanism supplies the two end variables' columns and renders via
  `Lowerer::expr` (`lower/expr.rs:293`), the same renderer as query
  expressions, so dialect spelling comes from the existing dispatch:
  scalar functions through `FunctionMapper`
  (`src/sql_generator/function_mapper/mod.rs:32`), `STARTS WITH`/`ENDS WITH`/
  `=~` through the emitter predicates (`starts_with_predicate`
  `src/sql_generator/emitters/clickhouse/common.rs:107`,
  `regex_match_predicate` `:149`, reached from the render sites in
  `to_sql_query.rs`), XOR through the normal operator rendering. No new
  dialect branching (ratchet stays green).
- Property access stays column-only, as today: a `from.<prop>` whose mapping
  is an expression, or that the label does not declare, is `Unsupported`
  from the render (the S11h refusal, now raised by the binder/renderer
  instead of by `resolve_property_to_column`), never silently dropped and
  never read as a table column the text path happened to name.

Per-caller migration:

| Site | Migration |
|---|---|
| `Lowerer::edge_constraint` `mod.rs:3551` | Delete the `compile_constraint` validation (`:3566`); keep `bind_edge_constraint` + `expr` rendering. The `TAGGED`/`to.nonesuch` refusal in the S11h test must survive via the render path (acceptance). |
| `constrained_rows` `mod.rs:4342` | Replace the text compile (`:4390`) with the bound expression rendered over two synthetic end variables scanned as `__cg_cfrom`/`__cg_cto` (the joins at `:4368-4388` stay). Parenthesized as today (`RenderExpr::Raw` wrapper replaced by the rendered expression's own grouping). |
| Walk generator `variable_length_cte.rs:456/:520` | The lowering passes the already-rendered predicate per step instead of the schema text, on the `CteGenerationContext` built at the sole construction site `src/bound_plan/lower/path.rs:240` (`path_cte`): base step over `start_node`/`end_node`, recursive step over `vp.end_cg_<prop>` (from) / `end_node.<col>` (to). Rendering is alias substitution on `RenderExpr` columns, never on text. `generate_edge_constraint_filter_recursive`'s own `replace` loop is deleted. |
| Walk gate `mod.rs:4724` | Delete the validator call; a constraint that does not bind/render refuses at path build, as today. |
| `constraint_carried` `path.rs:296` | Derive carried properties from the bound expression's property refs (the `constraint_reads` `:9835` mechanism) instead of text `match_indices`; the prefix-collision refusal (`from.nam` vs `from.name`) goes away because refs are parsed, not scanned. |
| `constraint_compiler.rs` | **Deleted** (`compile_constraint :50`, `replace_property_references :77`, `resolve_property_to_column :119`, module decl `src/graph_catalog/mod.rs:4`). Its five unit tests (`constraint_compiler.rs:197-296`) migrate to lower tests asserting the bound renderings. |
| `validate_edge_constraints` `config.rs:2298` | Warn-only check becomes parse-based: warn when the bound expression reads neither end (a constant constraint is a `filter:`). No behavior change beyond the warning text. |

Rejected:

- **Keep the text path, fix the rewrites** (literal-aware scanner, chained
  comparison expansion, Cypher-token translation in `compile_constraint`).
  Rejected: it keeps two parsers and two semantics to maintain forever; every
  Cypher operator added to the language must be re-implemented in the text
  path or it diverges again. The binder already implements the semantics.
- **Document-only / refuse-everything-outside-a-common-subset.** Rejected:
  `STARTS WITH`, `=~`, XOR and chained comparisons already work on single
  hops, so refusing them on walks/unions is a regression users can already
  hit silently (chained) — and documentation cannot fix a silent wrong
  answer. (Refusal remains correct for what neither path can render:
  non-column properties, subqueries, locals — `expr.rs:1193-1216`.)

### `/` division and #1605 (explicit dependency, not redone here)

Unification makes all shapes emit the renderer's `/` spelling identically
(today: `v0.born / 10` everywhere, float division in ClickHouse). Cypher
integer division is #1605's territory (Wave 1 value typing); this spec does
not change division typing. Acceptance therefore has two division rows: a
shape-agreement unit row now, and a live row that becomes normative when
#1605 lands (probe in Acceptance). If #1605 lands first, the live row simply
goes normative immediately.

### Golden churn expectations (named)

- Corpus (`tests/corpus/queries.jsonl` + goldens): **no churn expected.**
  Verified at `1d1c4557`: no corpus row uses a constrained schema
  (`grep __cg_cfrom|end_cg_` over `tests/corpus/expected/` = 0 hits;
  `schemas/test/{social,filesystem}_constraints.yaml`,
  `travel_denormalized_constraints.yaml`,
  `community_polymorphic_constraints.yaml` and
  `schemas/examples/lineage_schema.yaml` are used only by Python integration
  `tests/integration/test_edge_constraints.py`). Census must stay identical.
- Unit asserts: `edge_constraints_keep_the_relationships_they_hold_of`
  (`src/bound_plan/lower/tests.rs:8473`) asserts walk/union SQL text
  (`start_node.age > end_node.age …`, `__cg_cfrom.age > …`). For plain
  comparisons the bound rendering over the same aliases should be
  byte-identical; churn is expected only where the text path passed raw
  text through. Any diff beyond spelling of the same predicate is a leak.
- Python integration `test_edge_constraints.py` asserts single-hop SQL by
  regex (`\w+\.created_timestamp <= \w+\.created_timestamp`); expected
  unchanged. Its VLP alias asserts pin the walk spellings for a plain `<=`
  constraint — base case `start_node.created_timestamp <=
  end_node.created_timestamp` (`test_edge_constraints.py:430`) and recursive
  case `vp.end_cg_timestamp <= end_node.created_timestamp` (`:437-442`,
  accepting the old `current_node.` form too) — and are expected
  byte-identical under alias-substituted rendering; any change there is
  churn to justify in the slice PR, not a silent update.

## Acceptance

Unit tests (in `src/bound_plan/lower/tests.rs`, extending the S11h schema;
each asserts the same predicate modulo end aliases in single-hop, `*1..1`,
`*1..2`, and `[:K|L]` union shapes):

1. `edge_constraint_means_the_same_in_every_shape` — one constraint
   (`from.age > to.age OR from.born = to.born`) rendered in all four shapes;
   walk/union fragments differ only in alias (`v0/v2`, `start_node/end_node`,
   `vp.end_cg_*`, `__cg_cfrom/__cg_cto`).
2. `edge_constraint_literal_from_dot_is_not_rewritten` —
   `from.tag = 'from.tag'` keeps the literal verbatim in every shape;
   `from.tag = 'from.x'` lowers (no property `x` lookup) in every shape.
3. `edge_constraint_chained_comparison_is_cypher_associative_in_every_shape`
   — `from.born < to.born < 1990` renders as the conjunction in every shape;
   no shape contains the raw chained text.
4. `edge_constraint_cypher_only_syntax_in_every_shape` — `STARTS WITH`,
   `=~`, `XOR` constraints: walk/union SQL contains `startsWith`/`match`/
   `xor` spellings and none of the raw Cypher tokens.
5. `edge_constraint_string_plus_is_the_same_in_every_shape` — string `+`
   emits the identical spelling in every shape (whatever the general
   expression renderer emits; see oracle note below).
6. `edge_constraint_division_spelling_agrees_in_every_shape` — `/` spelling
   identical in every shape (typing owned by #1605).
7. Existing refusal kept, in every shape: `from.age < to.nonesuch` is
   `Unsupported` on single-hop (S11h test, `tests.rs:8633`), `*1..1` walk,
   and `[:K|L]` union shapes alike. The old validator wording ("does not
   compile: Property 'nonesuch' not found …", raised at `mod.rs:4724` /
   `:4390` via `compile_constraint`) is gone with the text compiler; the
   asserts pin refusal, not message text.

Corpus rows: add the probe schema (`P`/`K`/`L`) rows for shapes 1–4 above to
`tests/corpus/queries.jsonl` with goldens for both dialects; census recorded,
no existing row changes.

Live rows (ClickHouse 25.8 **and** 26.7, vs Neo4j) on this pinned fixture
(edge `K` = all 30 ordered pairs `a ≠ b` of the six `P` nodes; edge `L`
empty):

| node | born | name | tag |
|---|---|---|---|
| p1 | 1941 | Ann | `from.x` |
| p2 | 1942 | Art | plain |
| p3 | 1943 | Bob | plain |
| p4 | 1971 | Cid | `from.x` |
| p5 | 1981 | Dee | plain |
| p6 | 1991 | Eli | plain |

For each constraint, `count(*)` on single `[:K]`, walks `[:K*1..1]` and
`[:K*1..2]` (the recursive arm executes mechanism 3b, not just the base
step), union `[:K|L]`, and union-walk `[:K|L*1..2]` (the `constrained_rows`
arm inside a union walk) must equal the Neo4j count and each other:

| Constraint | Neo4j count |
|---|---|
| `from.born < to.born < 1990` | 10 |
| `from.name STARTS WITH 'A'` | 10 |
| `from.name =~ 'A.*'` | 10 |
| `(from.born > 1970) XOR (to.born > 1970)` | 18 |
| `from.tag = 'from.x'` | 10 |
| `from.name + to.name = 'AnnBob'` | 1 if the general string-`+` typing renders concatenation; otherwise the **same** loud ClickHouse error in every listed shape settles #1402 for this row and the value belongs to general operator typing (exact probe: run every listed shape; pass = identical outcome class and, when it answers, count 1) |
| `from.born / 10 > to.born / 10` | 12 once #1605's integer-division typing lands; until then the settling probe is that every listed shape returns the same count (15 on this fixture under float division) |

Gates: `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D
warnings`, `cargo test --lib`, `corpus_sweep` (byte-identical goldens, §Golden
churn), ratchet green, Python `test_edge_constraints.py` green on live
ClickHouse both versions.
