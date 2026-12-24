# Spec: Value typing and spelling — silent wrong answers (Wave 1)

Status: DRAFT for implementation planning (2026-12-24). Docs only; each
issue below lands as its own implementation PR citing this spec.
Owner issues: #1607, #1606, #1605, #1574, #1573, #1478, #1474.
(#1487 and the #1068 remainder are specced as dated sections appended to
`docs/design/TEMPORAL_ISO8601.md`, the spec that already owns them.)

Evidence base: the Wave 0 verification matrix
(`docs/design/OPEN_ISSUES_37_VERIFICATION.md`, branch
`docs/open-issues-verification-matrix`, commit `8edbe56b`) and the issue
bodies. Every code seam below was re-verified by grep at `5f8aef77`
(upstream/main) on 2026-12-24; file:line citations are at that revision.
The oracle answer per repro query is normative: it comes from the issue
body (Neo4j/manual/oracle where the issue states one, otherwise the
engine's own constant-operand answer, as #1605 records).

## Ground rules (all sections)

- **Axis dispatch (`CLAUDE.md` rule 5).** Dialect differences go through
  `FunctionMapper` (`src/sql_generator/function_mapper/`) or the
  dialect-parameter helpers in `function_translator.rs`; schema/type
  knowledge goes through `PatternSchemaContext`/catalog APIs and the
  lowering's existing `property_columns`/`declared_types`. No proposal
  below adds a call-site dialect `if`. The ratchet
  (`cargo test --test ratchet`) must stay green without a baseline bump.
- **Flat CTEs / forward resolution (rules 1, 2, 4).** No proposal nests
  CTEs, reverse-maps columns, or changes `cte_column_name()` naming.
  Typed reads are `CAST`s inside existing segments.
- **Task-local schema (rule 3).** Type knowledge comes from the
  lowering's catalog access (`property_columns`, `declared_types`,
  `map_key_values`) or the render classifier's `get_current_schema()`
  (`src/sql_generator/emitters/clickhouse/type_inference.rs:201-252`).
  Query code never reads `GLOBAL_SCHEMAS`.
- **Unknown ⇒ loud where stated.** Where a section says "loud", the
  implementation returns `unsupported(...)` (`LowerError`), never a
  ClickHouse-coerced answer. Exceptions (both-sides-unknown equality in
  #1605) are named in their section with the rejected alternative.
- **Corpus census.** New rows in `tests/corpus/queries.jsonl`
  (`{cypher, name, schema}`); goldens regenerated for both dialects via
  `corpus_sweep`; the LOWERED count is recorded in the PR and any drop
  is justified line-by-line (programme spec, census rule).
- **Live proof.** Wrong-row-value fixes need live oracle evidence on
  ClickHouse 25.8 **and** 26.7 (`CLICKHOUSE_URL`-gated Rust live tests in
  `tests/rust/integration/`, pattern of `distinct_key_live_tests.rs:8,29`),
  plus Databricks goldens, plus a Spark oracle run where the issue
  touches Databricks (`scripts/oracle/` harness; owner credentials).

Cross-reference: `docs/design/VALUE_TYPES.md` rows T4/T5 own the
neighbouring work; implementation PRs update the T4b/T5 lines they close.

---

## #1607 — A key read off a list element of maps is a Dynamic JOIN key

### Problem

| Query | 26.7 today | 25.8 today | Oracle |
|---|---|---|---|
| `WITH [{id: 2}] AS ms MATCH (u:User) WHERE u.user_id = ms[0].id RETURN u.name` | Code 44 | no rows | Bob Johnson |
| `WITH [{id: 2}] AS ms MATCH (u:User {user_id: ms[0].id}) RETURN u.name` | Code 44 | no rows | Bob Johnson |
| `WITH [{id: 2}] AS ms MATCH (u:User) WHERE u.user_id IN [ms[0].id] RETURN u.name` | Code 44 | no rows | Bob Johnson |
| `WITH collect({k: 2}) AS ks MATCH (u:User) WHERE u.user_id = ks[0].k RETURN u.name` | Code 44 | no rows | Bob Johnson |

Cause (issue body, re-verified): the read lowers as
`arrayElementOrNull(w1.v0, 1)['id']`, a `Dynamic`, and ClickHouse turns
the `WHERE` equality over the `CROSS JOIN` into a join on that key.
The same read off a map that is not in a list (`m.id`, `m['id']`) works
on both versions. Seams: the generic subscript arm
`src/bound_plan/lower/expr.rs:527-530`; the map-subscript arm that
already refuses an untyped key read (`expr.rs:506-525`, refusal at
`:523`); `Lowerer::reads_dynamic_map_key`
(`src/bound_plan/lower/mod.rs:7508-7570`, the `ms[0]['a']` shape at
`:7558-7561`); the mapper's `array_element_or_null`
(`src/sql_generator/function_mapper/clickhouse.rs:283-289`).

### Resolution

Type the read where the list's element type is known, reusing the
#1587 machinery, and refuse it loudly where it is not:

- In the subscript/key-read arms (`expr.rs:527` and the `PropertyAccessExp`
  path for `ms[0].id`), when the array expression is a list of maps
  whose maps are written out — `Lowerer::listed_maps`
  (`src/bound_plan/lower/unwind.rs:949-986`: list of map literals
  `:959-965`, one `collect()` of a map literal `:966-971`, a WITH var
  projected from one of those `:972-975`) — take each key's type from
  `Lowerer::map_key_values` (`unwind.rs:995-1025`).
- `KeyValue::Typed(t)` ⇒ emit the typed read
  `CAST(<element>['<k>'] AS <nullable_target(t)>)` exactly as
  `Lowerer::typed_map_keys` does for UNWIND (`unwind.rs:1031-1055`,
  target from `nullable_target`, `src/bound_plan/lower/mod.rs:981-989`).
  `KeyValue::Null`, and a key no map in the list has, ⇒ `NULL`
  (the `map_key` precedent, `expr.rs:212-214,222-226`).
- `listed_maps` is `None`, or the key's `KeyValue` is `None` (mixed or
  untyped values across the maps) ⇒ loud
  `unsupported("a key of a map in a list (its value's type is not known)")`,
  mirroring the existing refusal at `expr.rs:523`. Loud on both
  ClickHouse versions, including in projection position, where today
  the engine errors Code 44 — an earlier, clearer refusal is not a
  regression.
- Dialect spelling is already handled: `RenderExpr::Cast` targets come
  from `SqlDialect::cast_target` via `nullable_target`, so Databricks
  gets its native cast with no new branch.

Rejected: casting the read to the comparison partner's type at the
join/equality site. The read can be projected, ordered or grouped, not
only compared; partner inference types it wrong there, and a `Dynamic`
cast to a wrong type converts silently instead of refusing.

Rejected: refusing every subscript-then-key read. The typed cases are
provable (`listed_maps` + `KeyValue::Typed`) and #1587 already relies
on the same proof for UNWIND.

Out of scope (named): `head(ms).id` and other non-subscript element
reads keep today's behaviour; only the subscript forms in the issue
table change.

### Acceptance

- Unit (`src/bound_plan/lower/tests.rs`, `social()`/`sql()` helpers at
  `:14`/`:59`): `subscript_map_key_reads_cast_typed_1607` — the four
  table queries' SQL contains `CAST(... AS Nullable(Int64))` around the
  `['id']`/`['k']` read and no bare `arrayElementOrNull(...)['id']` in
  a join/filter position; `untyped_subscript_map_key_reads_refused_1607`
  — `WITH [{id: 1}, {id: 'a'}] AS ms ... ms[0].id` watermark-refused
  (mixed key types), and a parameter list `WITH $ms AS ms ...` refused.
- Corpus rows (schema `social_integration`): the four issue queries.
- Live (`tests/rust/integration/value_typing_live_tests.rs`, new file,
  shared by Wave 1 issues): all four queries return Bob Johnson on
  ClickHouse 25.8 and 26.7. Databricks: corpus goldens assert the
  native cast spelling; byte-identical elsewhere.

---

## #1606 — A negated float literal of magnitude 2^63 to 2^64 wraps as UInt64

### Problem

`RETURN -1e19` renders `SELECT 0 - 10000000000000000000` and answers
`8446744073709551616` (expected `-1e19`); `-1.8e19`, `UNWIND [-9.3e18]`,
`-9223372036854775808.0` and `-1e19 < 0` are wrong the same way
(issue table). Cause, re-verified: Rust `Display` for a whole-number
`f64` prints no `.`/`e`, so `1e19` prints as the integer token
`10000000000000000000`, which ClickHouse types `UInt64`; the parser's
unary-minus lowering `0 - <literal>` (see
`src/sql_generator/emitters/clickhouse/type_inference.rs:283-287`) then
wraps modulo 2^64. Print sites: `src/sql_generator/emitters/clickhouse/to_sql_query.rs:1979`
(`Literal::Float(f) => f.to_string()`) and
`src/sql_generator/emitters/clickhouse/write_to_sql.rs:184` (same).
Literal type: `src/render_plan/render_expr.rs:316-322`.

### Resolution

One shared helper, used by both print sites (plan pins its home;
`render_expr.rs` next to `Literal` or `utils::sql_literal`):

```
float_literal_sql(f):
  if f.is_finite() && f.fract() == 0.0 && 2^63 <= |f| < 2^64: format!("{:e}", f)
  else: f.to_string()
```

`{:e}` round-trips the `f64` and ClickHouse parses `1e19`/`1.8e19` as
`Float64`, so `0 - 1e19` is float subtraction. Outside the band the
spelling is byte-identical to today: below 2^63 the integer token is an
`Int64` and the value is right; at/above 2^64 the digit token is wider
than `UInt64` and ClickHouse already reads it as a float (the issue's
`-1e25` row). Band edges are exact powers of two, representable in
`f64`, so the comparison has no rounding ambiguity.

Explicit non-goals, per the issue's "Not this issue":

- `is_integer_constant` (`to_sql_query.rs:431-443`) and
  `render_integer_division` (`to_sql_query.rs:454-464`) are untouched:
  a float literal never matches the integer-constant division arm, so
  `-7.0 / 2` stays float division.
- `src/server/parameter_substitution.rs:81-96` (`f.to_string()` for a
  JSON parameter) is untouched: a parameter prints as one signed token
  (`-10000000000000000000`), which ClickHouse reads as a wide signed
  integer with the right value — the `0 - …` form never arises there.
  A unit assert pins this so a future refactor cannot silently merge
  the two paths.

Rejected: spelling every whole float in float form (`1.0`, `2.0`, …).
It churns goldens project-wide and disturbs the integer-constant arms
the issue warns about, for no wrongness outside the band.

Rejected: wrapping the cast (`toFloat64(1000…)`) around band literals.
It changes the expression shape everywhere the literal appears
(list elements, `IN` sets, map values) and invites the same
constant-matching problems; the scientific token is one literal.

### Acceptance

- Unit: `float_literal_sql_wrapped_band_1606` (helper boundaries:
  largest `f64` below 2^63 unchanged, 2^63 changed, largest below 2^64
  changed, 2^64 unchanged, `-1e19` → `-1e19` token); tests.rs
  `negated_float_literal_in_wrapped_band_1606` (`RETURN -1e19` SQL
  contains `0 - 1e19` and not `10000000000000000000`;
  `RETURN -1e18`, `RETURN -1e25`, `RETURN -2.0` spellings unchanged;
  `RETURN -7.0 / 2` contains no `intDiv`); write-path assert via an
  existing write test shape (`write_to_sql.rs` inline rendering).
- Corpus rows (schema `social_integration`): `RETURN -1e19`,
  `RETURN -1.8e19`, `UNWIND [-9.3e18] AS x RETURN x`,
  `RETURN -1e19 < 0`.
- Live (both ClickHouse versions): `-1e19` answers `-1e19` (Float64),
  `toString(-1e19)` starts with `-`, `UNWIND [-1.0e18]` still
  `-1000000000000000000`. Databricks golden contains the `1e19` token
  (Spark parses it as a double; the printer is dialect-shared).

---

## #1605 — Integer division and cross-type equality use ClickHouse semantics for non-constant operands

### Problem

Division (oracle from the issue; constants already right via #847):

| Query | Today | Oracle |
|---|---|---|
| `UNWIND [3] AS x RETURN x / 2` | 1.5 | 1 |
| `UNWIND range(1, 4) AS x RETURN x / 2` | 0.5, 1, 1.5, 2 | 0, 1, 1, 2 |
| `UNWIND [-7] AS x RETURN x / 2` | -3.5 | -3 |
| `WITH [3, 4] AS l RETURN l[0] / 2` | 1.5 | 1 |
| `RETURN size([1, 2, 3]) / 2` | 1.5 | 1 |
| `MATCH (u:User) RETURN u.user_id / 2` (ids 1,2,3; `user_id: int` declared) | 0.5, 1, 1.5 | 0, 1, 1 |

Equality (oracle basis stated in the issue: the constant-operand
answer; `true` is wrong either way): `UNWIND [1] AS x RETURN x = '1'`
today `true` (oracle `false`), `x <> '1'` today `false` (oracle
`true`), `x IN ['1']` today `true` (oracle `false`), `UNWIND [1.5] AS x RETURN x = '1.5'`
today `true`, `x = true` today `true`, `UNWIND [0] AS x RETURN x = false`
today `true`, `UNWIND ['1'] AS s RETURN s = 1` today Code 386 (oracle
`false`), `MATCH (u:User) WHERE u.user_id = '1'` today matches Alice
Smith (oracle no rows).

Seams, re-verified: `render_integer_division` only fires for integer
constants (`src/sql_generator/emitters/clickhouse/to_sql_query.rs:445-464`,
gate `is_integer_constant` `:431-443`); the render classifier returns
`None` for a bare column or a subscript
(`src/sql_generator/emitters/clickhouse/type_inference.rs:82-123`,
comment `:106-121`), so by render time an unwound element is just
`w1.v0` and its `[3]` origin is gone; the lowering owns the knowledge
— `Shape`/`shape()` (`src/bound_plan/lower/unwind.rs:180-316`),
`Kind`/`kind()` (`unwind.rs:377-651`), `unwound_lists`
(`src/bound_plan/lower/mod.rs:10359`, consumed at `unwind.rs:243-248`),
`projected` (`unwind.rs:250-253`), `property_columns`
(`unwind.rs:748`); the bool-vs-number precedent is
`Lowerer::boolean_operator`/`apart` (`src/bound_plan/lower/expr.rs:1017-1179`);
the plain fallthrough that emits ClickHouse `=`/`/` is
`expr.rs:1009-1012`; the mapper hook is `integer_division`
(`src/sql_generator/function_mapper/mod.rs:204-208`;
CH `intDiv` `clickhouse.rs:414-417`, Spark `div` `databricks.rs:212`).

### Resolution

Add one lowering-side operand classifier and decide `/`, `=`, `<>`,
ordering and `IN` there. The render classifier keeps its constants
path byte-identical.

**`operand_class(e) -> Option<Class>`** in `unwind.rs` beside
`shape()`/`kind()`, reusing the registry return kinds
(`function_return_kind`, `src/sql_generator/emitters/clickhouse/function_registry.rs:125-175`)
for calls. Classes: `Bool`, `Int`, `Float`, `Str`, `Date`, `DateTime`,
`List(Box<Class>)`; numeric family = `{Int, Float}`. Sources, in order:

- literals: `Integer`→Int, `Float`→Float, `Boolean`→Bool,
  `String`→Str; the negation form `0 - x` recurses into `x`
  (`type_inference.rs:286` precedent);
- a WITH var follows `projected` to its source (`unwind.rs:250-253`
  precedent); an unwound var takes the element class of its
  `unwound_lists` list (`unwind.rs:243-248` precedent) — a list
  literal of all-`Integer` elements is `List(Int)`, `range(a, b)` with
  Int bounds is `List(Int)` (`Shape::List(Num)` at `unwind.rs:297`,
  refined by the bound classes);
- subscript/`head`/`last` take the array's element class
  (`kind()` precedent `unwind.rs:640-644`);
- arithmetic: `+ - * %` of Int/Int → Int; any Float operand → Float;
  `/` of Int/Int → Int (Cypher truncates), any Float → Float;
  `^` → Float (the `infer_operator_type` rules,
  `type_inference.rs:293-317`); comparisons/logic → Bool;
- calls: `function_return_kind` Int set
  (`function_registry.rs:133-147`: `size`, `timestamp`, `toInteger`,
  temporal components) → Int, Float set →
  Float, Bool set → Bool, `date`→Date, `datetime`/`localdatetime`/
  `localtime`→DateTime (`:160-162`); the Num set (`abs`, `ceil`, …,
  `sum`, `:153-154`) recurses to arg 0's class, else `None`. Two
  registry gaps to close in the same PR: `length` has a mapping
  (`function_registry.rs:357`) but no return kind — add `"length"` to
  the Int set (it is an integer in both dialects; every
  `infer_render_type` consumer keys on is-numeric/Int-compatible, so
  this cannot regress #871/#880/#854); and `count` has no return kind
  either, so `operand_class` treats a `count` aggregate as Int
  directly (an aggregate count is an integer in every dialect).
- property access: `property_columns(v, p)` / `declared_types`
  (`unwind.rs:655-662`, `:748`), which resolves through
  `NodeSchema::property_column_type`
  (`src/graph_catalog/graph_schema.rs:129-142` — declared
  `property_types` and read-at-load `column_types` are the same seam):
  one class across every label/type
  (`SchemaType::Integer`→Int, `Float`→Float, `String`→Str,
  `Boolean`→Bool, `Date`/`DateTime`) ⇒ that class; mixed or absent ⇒
  `None`.

**Division** (in `Lowerer::operator`, `expr.rs`, before the `:1009`
fallthrough; constants still produce byte-identical text to
`render_integer_division`'s `intDiv(a, b)` format at `to_sql_query.rs:463`):

- both operands `Int` ⇒ `Raw(<mapper.integer_division()>(a, b))`;
- either operand `Float` ⇒ plain division (the existing operator);
- otherwise (either class `None`, or a non-numeric proved class) ⇒
  loud `unsupported("division of operands of unknown type")`. No
  both-unknown exception: `/`'s default is *always* float division,
  wrong for every int/int the classifier cannot see.

**Equality / ordering / IN** (generalise `boolean_operator`,
`expr.rs:1056-1179`, which today covers only bool-vs-other):

- Proved-disjoint classes (Bool vs numeric/Str; Int/Float vs Str;
  Str vs Bool; numeric vs temporal; Date vs DateTime) ⇒
  `=` → `CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE false END`,
  `<>` → the `true` mirror, ordering → `NULL` (existing apart-arm
  pattern `expr.rs:1110-1117`, operands still lowered so refusals
  inside them surface). `IN` inherits: `in_listed` (`expr.rs:1457`)
  is an OR of per-element equalities lowered through this same arm;
  `in_values` (`expr.rs:1559-1600`) takes the disjoint arm when the
  value class and the list's element class are proved disjoint.
- One side proved, the other `None` (and neither side a parameter —
  next bullet) ⇒ loud. ClickHouse coercion is exactly the bug when
  one partner's type is known. A literal `NULL` operand is exempt:
  `x = NULL` keeps today's always-NULL lowering.
- Either side a `Parameter` ⇒ plain comparison (parameter residual).
  The lowering cannot class a parameter: `ReadOptions` carries no
  query parameters (`src/translate.rs:31-49`), so a parameter's type
  exists only as the caller's value at substitution time. Refusing
  `u.user_id = $id` on a declared column would break the primary
  Bolt/HTTP shape to police a mismatch the caller chose; the
  substitution formatting already preserves the value's literal
  family. Division by a parameter stays loud (previous bullet's
  sibling rule): `/` has no safe default to fall back to.
- Both sides `None` (non-parameter) ⇒ plain `=`/`<>`/ordering/`IN`
  under an explicit **programme waiver**. This is a recorded
  residual, not an oversight: disjoint *undeclared* columns can
  still be silently coerced by the dialect, and every issue-table
  repro is nevertheless fixed because each has at least one proved
  side (literal, unwound shape, or declared column). Quantified
  census impact (estimate, offline-sweep heuristic — method in the
  implementation plan's census): of 1,556 corpus rows, ~173 rows
  (~11%, 199 comparisons) contain at least one both-unproved
  comparison and stay plain under this waiver; ~490 rows contain a
  one-side-proved comparison that goes loud offline, because no
  corpus fixture declares any `property_types` (verified: 0 of 38
  schema fixtures) and the sweep never discovers column types — the
  implementation PR must publish the actual flipped-row census and
  either declare fixture `property_types` or record each refusal
  line-by-line. Live server paths class most columns through
  read-at-load discovery (`property_column_type`,
  `graph_schema.rs:129-142`), so the live waiver surface is smaller
  than the offline estimate. The waiver expires only by a follow-up
  spec amendment with a fresh census; an implementation PR may not
  silently tighten or widen it.
  Rejected alternative (loud whenever either side is unknown,
  parameters included): it refuses every parameter comparison and
  every column=column comparison on undeclared schemas — including
  queries correct today — and offline it collapses the census for
  the ~490-row class above before any fixture recovery exists. `/`
  gets no waiver because its both-unknown default is always wrong,
  not merely unproved.

Rejected: fixing only at render time by extending `infer_render_type`
with discovered column types. The unwound element arrives at render
as a bare column (`type_inference.rs:106-121` returns `None`), so the
`[3]`/`range()`/`size()` origins the issue names are invisible there;
the knowledge exists only in the lowering.

Rejected: casting operands to a common type at the comparison
(`toInt64(x) = 1`). A cross-type comparison must answer `false`, not
throw on `toInt64('a')`, and a `Dynamic` cast is a silent conversion —
the same wrongness in a new spelling.

### Acceptance

- Unit: `unwound_int_division_is_intdiv_1605` (issue division rows:
  SQL contains `intDiv(`, no `w1.v0 / 2`),
  `float_division_stays_float_1605` (`UNWIND [1.5] AS x RETURN x / 2`
  and `x / 2.0` spell plain `/`),
  `unknown_type_division_refused_1605` (undeclared-type property from
  a custom test schema ⇒ `Unsupported`),
  `cross_type_equality_is_false_1605` (unwound int/string/bool rows:
  SQL carries the `false`/`true` CASE with an `IS NULL` guard; no
  plain `= '1'` on the unwound column),
  `declared_int_property_eq_string_1605` (custom schema with
  `property_types: {user_id: int}` ⇒ no rows arm, SQL has no plain
  `user_id = '1'`),
  `both_unknown_equality_waiver_1605` (two undeclared properties
  compared ⇒ plain `=` SQL, no CASE and no refusal — locks the
  waiver), `parameter_equality_stays_plain_1605`
  (`u.user_id = $id` on the declared-int custom schema ⇒ plain
  `= $id`, no refusal), `null_literal_comparison_stays_null_1605`
  (`x = NULL` keeps the existing NULL arm). Existing `3 / 2`,
  `-7 / 2` goldens byte-identical.
- Corpus rows (schema `social_integration`): the non-property rows of
  both issue tables (unwound/range/size/subscript division; unwound
  equality/IN). The property forms are unit + live only: no corpus
  fixture declares any `property_types` at all (verified across all
  38 `tests/corpus/schema_map.json` fixtures at `5f8aef77` — including
  `standard`, which maps to `schemas/test/social_integration.yaml`;
  the declared `registration_date: date` in
  `benchmarks/social_network/schemas/social_benchmark.yaml` is a dev
  schema, not a corpus fixture), and the offline sweep cannot
  discover column types, so a corpus property row would golden the
  refusal arm instead of the typed arm. The implementation PR
  publishes the actual census diff (rows flipped to refused by the
  one-side-proved rule, rows staying plain under the waiver) against
  the ~490 / ~173-row estimates in Resolution, line-by-line.
- Live (both ClickHouse versions): every issue-table row matches its
  oracle column, including `u.user_id / 2` → 0, 1, 1 and
  `u.user_id = '1'` → no rows. Databricks goldens show `div(` for the
  int/int rows.

---

## #1574 — A NULL in a mixed-type list is a Variant NULL: `count` counts it, `toString` prints it

### Problem

On the NV repro (issue body): `UNWIND [x.s, x.n] AS e` gives the right
6 rows, but `count(e)` → 6 (oracle 3), `count(DISTINCT e)` → 4
(oracle 3), `toString(e)` → `''` on the NULL rows (oracle NULL).
`x IS NULL` and `coalesce` already see NULL. A literal
`UNWIND [1, 'a', null] AS x RETURN count(x)` is Code 386 on 26.7 and
3 (oracle 2) on 25.8. Cause: under `use_variant_as_common_type = 1`
(`src/sql_generator/mod.rs:156-157`) a mixed list is
`Array(Variant(...))` and its NULL is the Variant's own NULL, which
`count`/`toString` treat as a value. The lowering already tracks the
shape: `Shape::Mixed` (`src/bound_plan/lower/unwind.rs:180-205`,
list meet `:233-238`, Variant/Dynamic/JSON columns ⇒ Mixed `:265-272`),
`unwound_lists` (`src/bound_plan/lower/mod.rs:10359`). The element is
exported bare at `unwind.rs:1268-1273` (only `Kind::Boolean` is cast,
`:1269`). A list with a NULL literal is deliberately left as written
by the printer (`src/sql_generator/literal_list.rs:10-12`).

### Resolution

**Pick option 1: unwrap at the UNWIND read.** Where the list may hold
a Variant element — `shape(list)` is `List(Mixed)` (literal mixed
lists, `[x.s, x.n]` element lists, mixed lists with a NULL element) or
`Mixed` from a directly-unwound `Array(Variant(...))` column
(`property_columns` raw type contains `Variant`, the same test
`shape()` applies at `unwind.rs:265-272`) — export the element as
`CAST(<element> AS Dynamic)` through a new `FunctionMapper` hook
(`unwrap_variant_element`; CH `CAST(x AS Dynamic)`, Spark
`CAST(x AS VARIANT)` — the Databricks variant-cast precedent is
`distinct_key` at `src/sql_generator/function_mapper/databricks.rs:328`).
The seam is the `_ =>` arm at `unwind.rs:1268-1271`, beside the
existing Boolean cast. A `Dynamic` NULL is the value type every
consumer already keys correctly: `distinct_key` classes a `None`-typed
value as the NULL kind (`src/sql_generator/function_mapper/clickhouse.rs:52-59,116`),
`isNull`/`coalesce` see it, and `collect`'s `groupArrayIf`
(`clickhouse.rs:586`) filters on its present condition — the
acceptance matrix verifies that condition is `NOT isNull(e)` on the
scalar-collect path; if it is not, the PR adds that condition beside
the unwrap (Neo4j `collect` skips NULLs) rather than landing a
collect that keeps them.

Per-check obligations (the acceptance list below is the pick's proof):
`count`, `count(DISTINCT)`, `collect`, `toString`, `coalesce`, and the
DISTINCT key must each be live-checked on both versions. If any check
fails on a version — e.g. `count` still counts a `Dynamic` NULL there —
that consumer gets the option-2 spelling as an *addition* in the same
PR (the `any_non_null` precedent,
`src/sql_generator/function_mapper/clickhouse.rs:299-309`, shows the
Variant-aware consumer form), and the PR does not land until the
matrix is green. The unwrap is the mechanism; the checks are its gate.

Rejected: option 2 alone (Variant-aware `count`/`toString`/`coalesce`/
DISTINCT spellings via `FunctionMapper`). It must be re-applied at
every present and future consumer of an unwound element — aggregates,
`min`/`max`, grouping keys, comparisons — and any consumer added later
silently reintroduces the bug. The UNWIND export is the single source
every consumer reads.

Scope boundary (named): a mixed list with a NULL that is *returned
directly* (not unwound) keeps today's spelling and its documented
limitation (`literal_list.rs:10-12`; Known-Limitations). The literal
`[1, 'a', null]` UNWIND facet must be correct on 25.8 (today silently
wrong); on 26.7 it is Code 386 today — loud, not silent — and stays
acceptable until the #1478/#1491 list-construction spelling lands
(`array(1, 'a', NULL)` would break `[1,'a',null] = [1,'a',null]` into
`true`, which is #1478's territory). No silent wrong answer on either
version is the acceptance bar for that facet; full correctness on
both versions is required for the property-list (NV) facet.

### Acceptance

- Unit: `unwound_variant_element_unwraps_to_dynamic_1574` (NV-shaped
  query SQL contains `CAST(__cg_element AS Dynamic)` at the export;
  `UNWIND [1, 2] AS x` SQL is byte-identical to today — no cast for
  one-shape lists).
- Corpus rows (schema `social_integration`): `UNWIND [1, 'a', null] AS x RETURN x`
  and `RETURN count(x)` form (25.8-correct golden; 26.7 Code 386 is a
  loud refusal row if the corpus harness records it as such).
- Live (both versions, NV fixture table created by the test):
  `count(e), count(*)` → 3, 6; `count(DISTINCT e)` → 3;
  `toString(e)` → NULL on NULL rows; `collect(e)` excludes NULLs;
  `coalesce(e, 'x')` → `'x'` on NULL rows; `RETURN DISTINCT e` keys
  the NULL once. Databricks: golden shows `CAST AS VARIANT` export;
  Spark oracle run if credentials available (named evidence limit
  otherwise, per programme risk register).

---

## #1573 — `[true, 1]` loses the boolean: Bool and number share a common type

### Problem

`RETURN [true, 1]` → `[true, true]`, `[1, true]` → `[1, 1]`,
`[true, 1.5]` → `[1, 1.5]` (oracles: `[true, 1]`, `[1, true]`,
`[true, 1.5]`), on both ClickHouse versions. `Bool`/`UInt8`/`Float64`
have a ClickHouse common type, so neither the plain list nor
`array(...)` preserves element types. Seams, re-verified:
`LiteralType` lumps Boolean with numbers
(`src/sql_generator/literal_list.rs:19-27` enum, `:78-90`
`render_literal_type`, Boolean arm `:80`, `meet` `:33-42`); the printer
(`src/sql_generator/emitters/clickhouse/to_sql_query.rs:332-345`
`list_sql`, mixed call `:339-342`, `IN` plain path `:350`); parameters
(`src/server/parameter_substitution.rs:42-54` `json_literal_type`,
Bool lumped at `:46`; array formatting `:100-118`, Bool spelled `1`/`0`
at `:98`); mapper hooks (`mixed_array_literal` default `None`
`src/sql_generator/function_mapper/mod.rs:233-237`, CH `array(...)`
`clickhouse.rs:427-431`); consumers the result must survive:
`deep_key` (`clickhouse.rs:202-…`, casts containers to
`Array(Dynamic)` at `:179-180`), `value_order` (`clickhouse.rs:593`).

### Resolution

Give the bool+number mix its own literal class and spell it as
`Array(Dynamic)` (ClickHouse) / `Array(VARIANT)` (Spark):

- `literal_list.rs`: Boolean literals get their own class
  (`LiteralType::Boolean`); `Boolean ∧ Number` (and
  `Boolean ∧ BoolNumber`, `Number ∧ BoolNumber`) meet in a new class
  `LiteralType::BoolNumber` — distinct from `None` (no common type,
  the #1491 `array(...)` Variant path) because these elements *do*
  share a ClickHouse type; it is just the wrong one. `BoolNumber`
  does not meet `String`/`List` mismatches (those stay `None`).
- `list_sql` (`to_sql_query.rs:332`): when the meeting type is
  `BoolNumber`, wrap every element in a new mapper hook
  `cast_dynamic(e)` (CH `CAST(e AS Dynamic)`; Spark
  `CAST(e AS VARIANT)`) and spell through the existing
  `mixed_array_literal` when the dialect has one (CH `array(...)`),
  else `array_literal` (Spark `array(...)` of variant casts). Uniform
  `BoolNumber` spelling is the issue's proved form
  (`array(CAST(true AS Dynamic), CAST(1 AS Dynamic))` →
  `[true, 1]`, `Array(Dynamic)`, both versions).
- Parameters: `json_literal_type` maps `Value::Bool` to
  `LiteralType::Boolean` (`parameter_substitution.rs:46` split from
  `Number`); the array arm (`:100-118`) spells a `BoolNumber` array as
  `array(CAST(true AS Dynamic), CAST(1 AS Dynamic))` — booleans inside
  the casts spell `true`/`false`, **not** the bare-Bool `1`/`0` of
  `:98`. This module is ClickHouse-only by its own header (`:1`), so
  the `Dynamic` cast needs no mapper there. `$l = [true, 1]` over
  HTTP/Bolt gets the same value as the literal.
- `IN` lists (`list_sql` plain path, `to_sql_query.rs:350`): the
  acceptance checks below decide whether the plain tuple spelling
  already preserves types elementwise. If any check fails on either
  version, the plain path takes the same `cast_dynamic` wrapping
  (mapper hook, no call-site branch) — the mechanism is named here so
  the PR is not designing it then.
- Property-expression lists (`[n.flag, n.count]`): live-check first.
  If the loss reproduces, the lowering spells the same
  `Array(Dynamic)` form when it can prove a Bool element beside a
  numeric element (`Kind::Boolean` element + `Shape::Num`/`Typed`
  numeric element, `unwind.rs:180-205,375-394`); unproved mixes stay
  unchanged (named residual — the printer cannot see column types).

Rejected: casting only the boolean elements (`CAST(true AS Dynamic)`
beside a plain `1`). It relies on ClickHouse promoting
`Dynamic ∧ UInt8` to `Dynamic` inside `array(...)` at every arity and
nesting; the uniform cast-all form is the one spelling the issue
proves on both versions.

Rejected: treating bool+number as no-common-type (`None` → the #1491
`array(...)` Variant path). `array(true, 1)` is `Array(Bool)` — the
Variant only appears for types with no common type, and these have one
(the issue's own probe).

### Acceptance

- Unit: `literal_list_bool_number_meeting_1573` (`meeting_type`:
  `[true, 1]` → `BoolNumber`; `[true, false]` → Boolean;
  `[1, 2.5]` → Number; `[true, 'a']` → `None`),
  `bool_number_list_spells_dynamic_1573` (tests.rs: `RETURN [true, 1]`
  SQL contains `CAST(true AS Dynamic)` and `CAST(1 AS Dynamic)`;
  `[true, false]` and `[1, 2.5]` byte-identical),
  `bool_number_parameter_1573` (`format_parameter([true, 1])` →
  `array(CAST(true AS Dynamic), CAST(1 AS Dynamic))`).
- Corpus rows (schema `social_integration`): `RETURN [true, 1] AS l`,
  `RETURN [1, true] AS l`, `UNWIND [true, 1] AS x RETURN x`,
  `RETURN [true, 1][1] AS second`.
- Live (both versions): the issue repros return `[true, 1]`/`[1, 1.5]`
  elementwise; plus the `Array(Dynamic)` consumer checks —
  `[true, 1] = [true, 1]` → `true`, `[true, 1] = [1, true]` → `false`,
  `true IN [true, 1]`/`1 IN [true, 1]`/`2 IN [true, 1]` →
  `true`/`true`/`false`, `1 IN [true]` → `false`, `ORDER BY` and
  `RETURN DISTINCT` keep `[true, 1]` and `[1, true]` apart (two rows).
  Databricks: golden shows the `VARIANT` casts; Spark array-of-variant
  behaviour live-checked via the oracle harness if available.

---

## #1478 — `=` / `<>` / `IN` of lists holding NULL elements answer true/false, not NULL

### Problem

Issue repro (`UNWIND [1] AS u WITH [y IN [1,null] | y] AS a,
[y IN [1,2] | y] AS b RETURN a = [y IN [1,null] | y] AS e1, a = b AS e2,
a IN [b] AS e3, [1,3] IN [y IN [[1,2],[1,null]] | y] AS e6`):
Neo4j `NULL, NULL, NULL, NULL`; ClickGraph `true, false, false, false`.
Only literal lists holding a `null` literal fold correctly today.
Seams, re-verified: list `=`/`<>` falls through to a plain operator
expression (`src/bound_plan/lower/expr.rs:1009-1012`) rendered as
ClickHouse array `=`; scalar `IN` is already three-valued
(`in_values`, `expr.rs:1559-1600`, `has()` test at `:1592-1599`;
`in_listed` OR-of-equalities `:1457-1487`); a NULL list held as `[]`
plus its condition is `src/bound_plan/lower/null_list.rs:108-117`
(`held_list`) and `:219-398` (`list_null`); bool-vs-number element
lists are already refused (`boolean_operator` `lists_apart`,
`expr.rs:1074-1086`); mapper inventory: `array_contains`
(`src/sql_generator/function_mapper/mod.rs:192-194`; CH `has`
`clickhouse.rs:410-412`; Spark `array_contains` `databricks.rs:208`),
`null_safe_equal` (`mod.rs:182`).

### Resolution

A three-valued recursive list equality spelled by the mapper, invoked
from the lowering when an operand is a list:

- New `FunctionMapper` hooks `list_equal(a, b, depth)` /
  `list_not_equal(a, b, depth)`, built per dialect from one primitive
  shape (lengths differ ⇒ `=`:false/`<>`:true; a differing non-NULL
  pair ⇒ false/true; a NULL pair ⇒ NULL; else true/false). ClickHouse
  sketch (`arrayZip` pairs; `differs` at depth 0 is
  `p.1 IS NOT NULL AND p.2 IS NOT NULL AND p.1 <> p.2`, at depth *d*+1
  the same CASE shape recursed on `p.1`, `p.2`):

  ```
  CASE WHEN length(a) <> length(b) THEN false
       WHEN length(arrayFilter(p -> <differs>, arrayZip(a, b))) > 0 THEN false
       WHEN length(arrayFilter(p -> p.1 IS NULL OR p.2 IS NULL, arrayZip(a, b))) > 0 THEN NULL
       ELSE true END
  ```

  Spark sketch: `arrays_zip(a, b)` with `exists(...)` over
  `p.col1`/`p.col2`, null-safe `<=>` for the differs test, and a
  leading `a IS NULL OR b IS NULL` arm (Spark lists can be NULL;
  ClickHouse lists cannot — see the held-list wrap below). Depth is
  the operand `Kind::List` nesting depth from the lowering, capped at
  8 (the `KEY_LEVELS` precedent, `clickhouse.rs:42`); a `Kind::Unknown`
  element compares at depth 0 with the dialect's own `<>` (named
  residual for unproved nesting).
- Lowering trigger (`Lowerer::operator`, `expr.rs`): `Equal`/`NotEqual`
  with either operand `Kind::List(_)` (`unwind.rs:501-506`), after the
  element/map arms and after `boolean_operator` (so bool/number
  element lists stay loudly refused, `expr.rs:1084-1086`), before the
  `:1009` fallthrough. Whole-list NULL is wrapped from
  `list_null(...).condition()` exactly as `in_values` does
  (`expr.rs:1572-1578`): `CASE WHEN <a-null-cond OR b-null-cond> THEN
  NULL WHEN <list_equal> …`. The existing literal fold is untouched.
- `IN`: when the searched value `x` is itself a list, `in_values`
  (`expr.rs:1559`) replaces its `has(list, x)` test with the mapper's
  three-valued form — found ⇔ some element's `list_equal` is true,
  NULL ⇔ some element's `list_equal` is NULL (times the existing
  empty-list and NULL-`x` arms). Scalar `x` keeps today's `has()`
  spelling byte-identical. Nested-list elements (`e6`) work because
  the per-element test is `list_equal` at the operands' depth.
- `<>` is built by the mapper from the same parts (differs-first
  CASE), not by negating the `=` text three times over re-evaluated
  list expressions.

Rejected: rewriting NULL elements to a sentinel and comparing plain
`=` afterwards. A sentinel collides with real data, changes the list's
element types (ordering/DISTINCT of the rewritten list leak into
other clauses), and needs a per-type sentinel that does not exist for
`Variant`/`Dynamic` elements.

Rejected: fixing only the fold path (status quo). Literal lists are
the one facet already right; comprehension/property lists are the bug.

Out of scope (named): ordering comparisons (`<` etc.) of lists with
NULL elements keep today's dialect ordering; the issue covers
`=`, `<>`, `IN` only.

### Acceptance

- Unit: `list_equality_with_null_elements_1478` (issue query: SQL
  contains the `arrayZip` CASE spelling and no plain `= ` between the
  two list columns; `e2` different-length arm present),
  `list_not_equal_with_null_elements_1478`,
  `in_list_of_lists_with_null_elements_1478` (`a IN [b]`, `e6` shapes;
  no bare `has(` around a list-typed `x`),
  `nested_list_equality_recurses_1478` (depth-2 lists),
  literal-fold goldens byte-identical, scalar `IN` goldens
  byte-identical, bool/number element lists still refused.
- Corpus rows (schema `social_integration`): the issue repro query,
  `UNWIND [[1, null]] AS a RETURN a = [1, null] AS e` (literal facet),
  `WITH [1, null] AS a RETURN a = a AS e` (must stay NULL).
- Live (both versions): `e1/e2/e3/e6` all NULL; no-NULL variants
  (`[1,2] = [1,2]` → true, `[1,2] = [1,3]` → false, `[1,2] IN [[1,2]]`
  → true) correct. Databricks goldens show the `arrays_zip` spelling.

---

## #1474 — A whole-number Float64 property inside a graph value comes back as an integer

### Problem

A node/relationship returned as a value is built as
`Map(String, Dynamic)` (`src/bound_plan/lower/value.rs:10-12`;
per-property cast at
`src/sql_generator/function_mapper/clickhouse.rs:643-655`, `CAST(v,
'Dynamic')` at `:652`). ClickHouse prints a whole `Float64` held in a
`Dynamic` in JSON as `2`, not `2.0` (issue's own SQL, 26.7.1), so the
property reaches readers typed as an integer: embedded
`Value::from(serde_json)` makes `Value::Int64(2)`
(`clickgraph-embedded/src/value.rs:9-23` enum, `Float64` at `:13`;
conversion seams `clickgraph-embedded/src/connection.rs:1205-1213`
main path, `:1032`/`:1099` in the search handlers); Bolt packs it as an
integer (`src/server/bolt_protocol/graph_objects.rs:578-587`:
`as_i64()` wins first at `:579`). Declared property types exist —
`property_types: HashMap<String, SchemaType>`
(`src/graph_catalog/graph_schema.rs:107` node, `:470` relationship) —
but no reader consults them. HTTP JSON `2` is documented in the issue
as "not wrong as such"; Bolt is unverified live.

### Resolution

**Live repro first** (implementation PR step 0, numbers recorded in
the PR): a declared-`Float` property `f: 2.0` returned as a graph
value (`RETURN n`, `collect(n)`, a path) over embedded (chdb), Bolt
and HTTP, capturing the typed result on each. The fix then lands at
the decode seams, the only place the declared type is available:

- One helper in the `clickgraph` crate (plan pins its module; it must
  be reachable from both the server and `clickgraph-embedded`):
  walk a graph-value JSON tree — node object (`labels` +
  `properties`, `src/server/bolt_protocol/graph_values.rs:41-55`
  shape), relationship object (`type` + `properties`, `:58-69`), path
  list (`:75-109`) — and for each property whose declared
  `SchemaType` is `Float` (looked up by every label / the relationship
  type in the `GraphSchema`), rewrite an integer-form JSON number to
  the `f64` number of the same value. Undeclared properties, unknown
  labels/types, and non-integer numbers are unchanged.
- Bolt seam: `properties()` (`graph_values.rs:34-39`), reached from
  `node()`/`relationship()` during `packstream()` (`:122-154`). The
  schema is threaded explicitly into `packstream` from its caller
  (`src/server/bolt_protocol/result_transformer.rs:508-513`) — not
  read ambiently inside the encoder. `encode_json_value`
  (`graph_objects.rs:561-587`) stays type-agnostic: once the JSON
  number is `f64`-form, its existing branch packs a Float.
- Embedded seam: the row conversion at `connection.rs:1205-1213`
  (and the identical conversions at `:1032`, `:1099`): apply
  the helper to any cell that is graph-value-shaped (an object with
  `properties` plus `labels` or `type`) before `Value::from`, using
  the connection's schema. Flat scalar columns are unchanged by this
  spec (named follow-up if the step-0 repro proves them affected —
  chdb JSON rows carry no column types, so that facet needs its own
  type source, not this helper).
- HTTP: unchanged, documented. JSON has one number type; a client
  typing `2` as int is the documented residual the issue names.

Rejected: a build-side spelling change in `GraphValues.object`
(`clickhouse.rs:643-655`). The issue's own SQL proves ClickHouse
prints `CAST(2.0 AS Float64)::Dynamic` as `2` in JSON regardless of
spelling, and `Map(String, Dynamic)` is load-bearing for heterogeneous
graph values (`value.rs:10-12`). No session setting makes a `Dynamic`
Float64 print its `.0` (the step-0 repro records the setting check;
if one is somehow proved live, the PR may substitute it and must
justify the substitution against this paragraph).

Rejected: spelling float properties as strings (`"2.0"`) in the map.
It changes the JSON object type every consumer sees (HTTP, graph
output, Bolt decode) to fix a decode-side typing gap.

### Acceptance

- Unit: helper tests (node/rel/path/list nesting; declared-Float
  `2` → `2.0`; declared-Int `2` unchanged; undeclared `2` unchanged;
  `2.5` unchanged); Bolt packstream byte assert (Float marker, not
  Integer, for a coerced property — `graph_objects.rs:587` branch).
- Live step-0 repro, then after the fix: embedded returns
  `Value::Float64(2.0)` for the property inside node/relationship/
  path values; Bolt live decodes a Float property; HTTP asserts the
  documented `2` (unchanged). Both ClickHouse versions for the Bolt
  leg (embedded chdb is version-pinned by the chdb build — recorded
  as the evidence limit if it differs).
- Corpus: graph-value rows are SQL-text only; assert no SQL text
  change (goldens byte-identical) — this fix is decode-side.

---

## Cross-issue notes

- Sequencing: #1606 is independent and smallest. #1605's
  `operand_class` is the classifier #1607's refusal and #1473's
  property-list facet reuse conceptually but not by import — each PR
  stays at its named seam; shared helpers land with their first user
  and are reused, not duplicated (programme SOLID rule).
- #1573 (Array(Dynamic) results) and #1478 (list equality) interact:
  `[true, 1] = [true, 1]` must be checked after both land; the live
  suites above each carry the row so whichever lands second proves it.
- #1574's unwrap and #1478's literal facet both touch mixed lists with
  NULLs from opposite ends (construction vs comparison); neither PR
  changes `literal_list.rs`'s NULL policy.
- Every PR: `cargo fmt --all -- --check`, `cargo clippy --all-targets
  -- -D warnings`, `cargo test --lib`, `corpus_sweep` green, ratchet
  green, live tiers for affected dialects, `CHANGELOG.md` +
  `PRIORITIES.md` merge-log entry (programme workflow §Spec-driven).
