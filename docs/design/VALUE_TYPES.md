# Value types: give every SQL column a Cypher type

Status: **in progress** (2026-10-18; Wave 1 decisions folded in
2026-12-26, review #1619). Owner entry: `PRIORITIES.md` P-4d.
Origin: the 2026-10-18 analysis of the 56 open issues, which found six
root-cause clusters. This doc covers cluster 1, the largest one.

## 0. The problem

The lowering does not know the physical type of most SQL columns it reads.
Wherever values from different sources meet in one SQL expression,
ClickHouse's common-type rule picks the type instead of Cypher's:

| Where values meet | What ClickHouse does | Issues |
|---|---|---|
| UNION ALL arms (both directions of an undirected walk, a several-label node, a node embedded in several edge tables) | no supertype (UInt64 vs Int64: Code 386), or a `Variant`, or an untyped `NULL` arm | #1358, #1390, #1393, #1430, #1490 |
| array literals, `collect` of mixed columns | `Array(Variant(...))`: equal integers become two values | #1396, #1491 |
| text keys (walk keys, the label-union key, the distinct key of containers) | `toString` differs per type for one value (Date vs DateTime, Bool vs UInt8) | #1360, #1393, #1482 |
| GROUP BY / ORDER BY / DISTINCT of a Variant | refused (Code 44) | #1362, #1491 |
| a property whose column is an `Array` / `Map` | the schema has no list type, so the property's kind is unknown | #1485, #504 |
| a whole-number float inside a `Map(String, Dynamic)` | printed with no decimal point | #1474 |
| a typed NULL predicate on Spark | `WHERE NULL` is VOID | #1414 |
| integer division and cross-type equality of non-constant operands | float `/`, or ClickHouse coercion (`1 = '1'` is true) | #1605 |
| a `Dynamic` read used as a join key (`ms[0].id = u.user_id`) | Code 44 on 26.7, no rows on 25.8 | #1607 |
| a NULL in a mixed-type list | a Variant NULL: `count` counts it, `toString` prints `''` | #1574 |
| a bool-and-number list (`[true, 1]`) | a common type collapses the elements (`[true, true]`) | #1573 |
| list equality with NULL elements | true/false where Neo4j answers NULL | #1478 |
| a negated whole-number float in `[2^63, 2^64)` | the integer token wraps as UInt64 | #1606 |

Each was patched, or left open, at the site that failed. #1498 (a
contributor's) did the first structural slice: walk keys cast each key part to
the least common type of its (node, edge) pair. It only works when the schema
sets `auto_discover_columns`, because only those elements carry column types.

Wave 1 (§3a) folds the remaining silent-wrong-answer spellings into this
doc: each lands as its own implementation PR at its named seam, typed only
where the type is proved (§1).

## 1. Principle

1. **The catalog knows every column's physical type**, wherever it can be
   known (§2). An unknown type keeps today's SQL exactly. Typed spelling
   applies only where *every* operand it depends on is proved; where a
   type is unproved on any side, the plain SQL of today stands — no
   refusal, and no exception mechanism is needed, because plain is the
   fallback, not a concession. (Sql-only queries, which prove nothing —
   e.g. `WHERE u.name = 'Alice'` with no connection — therefore keep
   today's SQL byte-for-byte.)
2. **Values meet in a type chosen by Cypher, not by the backend.** At every
   place values meet, each side is cast to one target computed from the
   sides' known types (`KeyPartType::widen_to` / `fold_common`, extended).
   No site picks its own rule.
3. **Mixed Cypher kinds stay mixed, but are compared by one key.** When the
   sides really are different Cypher kinds (a string and an integer in one
   list), the value is a Variant, and equality, DISTINCT, grouping and
   ordering go through one recursive (kind, value) key. The ClickHouse scalar
   `distinct_key` and the Databricks `variant_key` already work this way;
   containers still key by `toString` (#1482).
4. **Dialects spell, the lowering knows.** Dialect differences go through
   `FunctionMapper` (`src/sql_generator/function_mapper/`) or the
   dialect-parameter helpers in `function_translator.rs`; type knowledge
   comes from the lowering's catalog access (`property_columns`,
   `declared_types`, `map_key_values`) or the render classifier's
   `get_current_schema()` (`src/sql_generator/emitters/clickhouse/type_inference.rs`).
   No call-site dialect `if`; the ratchet (`cargo test --test ratchet`)
   stays green without a baseline bump. No proposal nests CTEs,
   reverse-maps columns, or changes `cte_column_name()` naming: typed
   reads are `CAST`s inside existing segments.

## 2. Where column types come from (user decision, 2026-10-18)

- **Discovery at schema load, for every table**, wherever a connection
  exists: the server (`system.columns` through its client), remote and
  `cg --clickhouse` (`system.columns`, one read for every table, within 5 s),
  embedded chdb (`DESCRIBE` of a `source:`; a table chdb creates from the
  schema is not read). A table that cannot be read gets no types, and that is
  not an error: the library reports it (`Database::load_warnings`, printed by
  `cg`; not yet exposed through the FFI bindings). Discovery of *types* does not discover *properties*:
  `auto_discover_columns` alone still decides which columns are properties
  (the undeclared-property rule is unchanged).
- **Declared types win**: a `column_types:` map on a node or edge definition
  (column → ClickHouse type spelling, e.g. `DateTime64(3)`, `Array(String)`),
  checked at load: a type spelling, and, where the table's columns were read,
  one of them.
- **Freeze**: a `cg schema` option writes the discovered types into the
  YAML's `column_types`, for deployments that want SQL that depends on the
  YAML alone.
- Accepted consequence: `cg sql` with no connection, on a YAML with no
  `column_types`, emits the SQL of an unknown type (today's), which can differ
  from the server's.
- Databricks: no discovery yet (its types are Spark's). Declared
  `column_types` apply there too, spelled as ClickHouse types.
- The id of a node embedded in edge tables (`from_node_properties` /
  `to_node_properties`) has one column per role, so it keeps its types as
  before T1 (only `auto_discover_columns`); its edges' end columns get theirs.

## 3. Slices

Each slice is one PR, keeps the golden net byte-identical unless it says why,
and is verified live against ClickHouse and the Neo4j oracle. Wrong-row-value
fixes carry live proof on ClickHouse 25.8 **and** 26.7 (`CLICKHOUSE_URL`-gated
Rust live tests in `tests/rust/integration/`), Databricks goldens, and a
Spark oracle run where the issue touches Databricks. Corpus rows are added
to `tests/corpus/queries.jsonl` for both dialects via `corpus_sweep`; the
LOWERED count is recorded in the PR and any drop is justified line-by-line.

- [x] **T1 — catalog column types** (PR #1503). `column_types` in the YAML; discovery of
  every table's types in the server, remote, `cg` and chdb loaders (non-fatal);
  `NodeIdSchema.part_types` and the edges' `*_node_id_part_types` filled for
  declared elements too, which completes #1498 for declared schemas (#1360
  item 1). `node_id.dtype` (Bolt `id()` decoding) is unchanged.
- [ ] **T1b — freeze.** `cg schema` writes discovered `column_types` into the
  YAML.
- [x] **T2a — array properties are lists** (#1485). Nodes and
  relationships keep their table's column types (`column_types`); a property
  not declared typed whose column is an `Array(T)` in every label / type of
  its element is a list of `T`'s kind (`Lowerer::column_list_kind`), and such
  a property is NULL where an OPTIONAL MATCH left its element NULL
  (`Lowerer::list_null`), so `IS NULL`, `size()`, `coalesce()`, `count()`,
  `collect()` and `+` read it as Neo4j does. Scalar columns keep their
  unknown kind: what knowing it would change (#1419's UNWIND of a scalar
  property, booleans) is a later slice. Not covered (they read `[]` as on
  main): such a property inside a map or list literal, a CASE or a
  `coalesce()` with a non-list, and a node from `UNWIND [q]` (its binding is
  not nullable).
- [ ] **T2c — map columns.** A property whose column is a `Map(K, V)` as a
  map of `V`'s kind (its keys are the rows', not the schema's).
- [ ] **T2b — the absent side of an embedded node's union** (#1430, #1490):
  the sources that do not hold a property spell a NULL of its column's type.
  Prerequisite for #504 (ARRAY JOIN of an array-valued edge column).
- [ ] **T3 — node identities meet in one comparable type** (#1358, #1390,
  #1393): #1358 done as ELEMENT_IDENTITY.md I1. A first, site-by-site attempt (branch
  `fix/1358-undirected-mixed-signedness`: cast ids of a `UInt64` / signed
  pair to `Int128` where a tie, a union of ends or a walk meets them) was
  parked after review: it broke undirected relationships whose end can be
  several labels, and missed the sites that compare identities on their own
  (OPTIONAL / pattern-predicate correlation, edge-constraint joins,
  denormalized walks, mixed-id walks). Every one of them compares a node's
  identity columns, so the fix is one spelling of an identity for comparison
  (its key parts in the label's comparable type) next to its spelling for
  output: cluster 2, element identity. The several-labels key (`'01'` read as
  `1`, a `Variant`) is the same representation.
- [x] **T4a — list elements of no common type meet in one** (#1396). A
  list literal whose elements are a `UInt64` and a signed integer (a
  property of a known column type, a negative literal) is a `Variant` in
  ClickHouse, in which equal integers are two values (`count(DISTINCT x)`
  counted `1` twice). Its elements are cast to `Int128`
  (`Lowerer::list_meeting_type`, `SqlDialect::common_type_where_none`, the
  same rule T3 needs for identities): only where the backend has no common
  type, only on ClickHouse, and only when every element's type is known.
  Casts are a SQL IR node (`RenderExpr::Cast`).
- [x] **T4b — a list of values of no common type works and orders** (#1491).
  ClickHouse 25.8 has no `Variant` common type unless
  `use_variant_as_common_type = 1` (26.x does by default; the session now sets
  it, `SEMANTIC_SESSION_SETTINGS`), and neither version has a type for a
  constant `[1, 'a']` (the printer writes a list of literals of no common type
  as `array(1, 'a')`, `literal_list`; not one with a NULL, whose `Variant`
  NULL `count()` counts, nor the list of an `IN`). `ORDER BY` of a list of scalars uses the
  element key unless the elements are shown to be one type
  (`Lowerer::scalar_list_one_class`): a `Variant` is refused in an order key
  (Code 44). Wave 1 follow-ons on the same ground — bool-and-number lists
  (#1573) and the Variant NULL inside a mixed list (#1574) — are T4d (§3a).
- [x] **T4c — a container's key looks into the container** (#1482). The
  ClickHouse distinct key of a map or list that hides its elements
  (`Dynamic`, `Variant`) or prints them by storage type (`DateTime`) is a
  level-order tree of its elements' own keys (`CONTAINER_DISTINCT_KEY.md`).
- [ ] **T4 — one value key.** Equality, DISTINCT, grouping and ordering of a
  value of mixed or container kind go through one recursive key on ClickHouse
  (#1396, #1482, #1491, #1362), with a sortable form for ORDER BY.
  Three-valued list equality is T4e (§3a).
- [x] **T4d — mixed lists keep element kind and NULL** (#1573, #1574):
  bool-and-number literal lists spell as `Array(Dynamic)`; an element
  unwound from a list that may hold a Variant keeps its plain Variant
  export, and only the consumers that miscount its NULL (`count`,
  `count(DISTINCT)`, `collect`, `toString`) spell present-only (§3a).
  #1574 merged (#1624), #1573 merged 2026-12-31 (#1621; parameters keep main's
  spelling; an unwound bool-and-number `NULL` element counts
  present-only, as a Variant's does).
- [x] **T4e — three-valued list equality** (#1478): `=`/`<>`/`IN` of lists
  holding NULL elements answer NULL where Neo4j does, through the mapper's
  `list_equal`/`list_not_equal` (§3a; #1622, merged 2026-12-29).
  A NULL inside a list parameter of all numbers or all strings answers
  NULL where the server bound the value (#1664); unbound, empty, mixed,
  nested and boolean list parameters still compare as values.
- [x] **T4f — proved operands spell typed; unproved keep today's SQL**
  (#1605): a lowering-side operand classifier types integer division and
  cross-type equality where *both* sides are proved, and leaves today's
  SQL everywhere else (§1, §3a; #1627, merged 2026-12-31). Arithmetic on
  whole-number floats runs in floats (#1625; #1660, merged 2026-12-31).
- [x] **T4g — a key read off a list element of maps** (#1607): the read is
  typed where the list proves the key's type, plain where it does not,
  and guarded null-safe only where it would become a join key (§3a;
  #1623, merged 2026-12-29).
- [ ] **T5 — output fidelity.** A float keeps its decimal point inside a graph
  value (#1474, §3a; #1628, merged 2026-12-29); typed NULL predicates on Databricks (#1414);
  embedded writes create typed columns (#1436; user 2026-12-29: the
  first value written sets an undeclared property's type, a later value of
  another type is an error; #1647 and #1670, merged 2026-12-31; #1665 is open
  for values read from `UNWIND` or `MATCH`).
  Done on this row: a negated whole-number float in `[2^63, 2^64)` spells
  in scientific form so it does not wrap as UInt64 (#1606, PR #1620).

## 3a. Wave 1 decisions (2026-12-26, review #1619)

These decisions were reviewed against their implementation PRs
(#1627 #1605, #1623 #1607, #1622 #1478, #1624 #1574) and are stated as
landed there, not as first drafts. Seams are cited at upstream/main
`1d1c4557` (re-verified by grep); symbols named as new belong to the
implementation PR. The oracle answer per query is normative (issue body /
Neo4j, else the engine's own constant-operand answer, as #1605 records).

### #1605 — Integer division and cross-type equality (#1605, PR #1627)

Problem (oracle in brackets): `UNWIND [3] AS x RETURN x / 2` today 1.5
[1]; `range(size(...))` and subscript forms the same; `UNWIND [1] AS x
RETURN x = '1'` today true [false], `x <> '1'` false [true], `x IN ['1']`
true [false], `x = true` true [false]; `UNWIND ['1'] AS s RETURN s = 1`
today Code 386 [false].

Decision — **typed where both sides are proved, today's SQL everywhere
else** (§1.1). One lowering-side classifier, `operand_class(e) ->
Option<Class>` in `src/bound_plan/lower/unwind.rs` beside `shape()`/`kind()`
(`unwind.rs:180`/`:377`/`:487`), classes `Bool, Int, Float, Str, Date,
DateTime, List(Box<Class>)` (numeric family `{Int, Float}`). Sources, in
order: literals (negation `0 - x` recurses); a WITH var through
`projected`, an unwound var through its `unwound_lists` element
(`src/bound_plan/lower/mod.rs:474`); subscript/`head`/`last` element
classes; arithmetic rules (`+ - * %` Int/Int → Int, any Float → Float,
`/` Int/Int → Int, `^` → Float); calls through `function_return_kind`
(`src/sql_generator/emitters/clickhouse/function_registry.rs:125`, Int set
`:133-147`) with `length` added to that set and `count` classed Int
directly (both lack a return kind at upstream/main); property access
through `property_columns` (`unwind.rs:748`) /
`NodeSchema::property_column_type` (`src/graph_catalog/graph_schema.rs:129`),
one class across every label/type or `None`.

- **Division** (`Lowerer::operator` in `src/bound_plan/lower/expr.rs:724`,
  before the plain fallthrough; constants keep `render_integer_division`'s
  byte-identical `intDiv`, `to_sql_query.rs:454`): both operands `Int` ⇒
  the mapper's `integer_division` (`function_mapper/mod.rs:208`; CH
  `intDiv`, Spark `div`). **Every other case keeps the plain `/` of
  today** — a proved float, a parameter, or an unproved operand. No
  division is refused for an unproved type.
- **Equality / ordering / `IN`** (generalising `boolean_operator`,
  `expr.rs:1056`, beside the bool precedent `apart` at `expr.rs:1017`):
  both sides proved *and* proved-disjoint (families differ; numbers are
  one family, lists compare by elements) ⇒ `=`/`IN` false, `<>`/`NOT IN`
  true, ordering NULL, each null-guarded (`CASE WHEN a IS NULL OR b IS
  NULL THEN NULL ELSE …`, operands still lowered so refusals inside them
  surface). Any unproved side — one or both, parameter or not — keeps
  today's plain operator. `IN` inherits via `in_listed` (`expr.rs:1457`,
  OR of equalities) and `in_values` (`expr.rs:1559`), which takes the
  disjoint arm only when both classes are proved.

Rejected: refusing a comparison or division because a type is unproved
on one side only — it contradicts §1.1, refused sql-only queries such as
`WHERE u.name = 'Alice'`, and offline it refused ~490 of 1556 corpus
queries (no corpus fixture declares property types and the sweep
discovers none). Also rejected: fixing at render time (the render
classifier returns `None` for a bare column/subscript,
`type_inference.rs:82`) and casting operands to a common type at the
comparison (a cross-type comparison must answer false, not throw).

Acceptance: unit rows for unwound/range/size/subscript int division
(`intDiv(`, no `w1.v0 / 2`), float division staying plain, unproved
division/equality keeping plain SQL (`u.user_id / 2` and
`u.name = 'Alice'` undeclared ⇒ today's SQL), both-proved disjoint
equality carrying the false/true CASE, declared-int property `= '1'`
answering no rows, parameter and `NULL`-literal comparisons unchanged;
corpus rows for the non-property forms (property forms are unit + live:
no corpus fixture declares `property_types`); live on 25.8 and 26.7 every
issue-table row matches its oracle, with Databricks goldens showing
`div(` for proved int/int. Census: no row is lost to a refusal; the
LOWERED delta is the new rows plus any both-proved spellings (PR #1627:
upstream 1483 + 10).

### #1607 — A key read off a list element of maps (#1607, PR #1623)

Problem, corrected: `RETURN ms[0].id` (projection position) already works
on both ClickHouse versions today; only the *join* is broken.
`WITH [{id: 2}] AS ms MATCH (u:User) WHERE u.user_id = ms[0].id RETURN
u.name` — likewise the pattern-property and `IN [ms[0].id]` forms, and
`collect({k: 2})` — today Code 44 on 26.7, no rows on 25.8 [oracle: Bob
Johnson]. Cause: the read lowers as `arrayElementOrNull(w1.v0, 1)['id']`,
a `Dynamic`, and ClickHouse turns the `WHERE` equality over the
`CROSS JOIN` into a join on that key. A plain map read (`m.id`) works.

Decision — **typed where proved, plain where not, guarded only in join
position**:

- Typed: where the list is a list of written-out maps
  (`Lowerer::listed_maps`, `unwind.rs:949`) and `map_key_values`
  (`unwind.rs:995`) gives `KeyValue::Typed(t)` for the key, emit
  `CAST(<element>['<k>'] AS <nullable_target(t)>)` exactly as
  `typed_map_keys` does for UNWIND (`unwind.rs:1031`, target from
  `nullable_target`, `mod.rs:981`). `KeyValue::Null`, and a key no map in
  the list has, ⇒ `NULL` (the `map_key` precedent, `expr.rs:190`).
- Plain: `listed_maps` is `None`, or the key's value is `None` (mixed or
  untyped across the maps) ⇒ the read falls back to today's plain read
  (`Ok(None)` at the subscript arms, `expr.rs:506-530`) on every dialect.
  Projection position keeps today's working behaviour and its NULL
  semantics.
- Join guard: a filter equality/`IN` (the `operator` path, `expr.rs:724`)
  or a pattern-property equality (`mod.rs`, the property-equality arm)
  over an unproved subscript map-key read is wrapped null-safe in the
  dialect's spelling — a new `Lists::null_safe_bool` mapper hook
  (`ifNull(b, false)` on ClickHouse, `coalesce(b, false)` on Spark) — so
  the equality stays a filter: a `Dynamic` NULL reads false instead of
  becoming a join key (Code 44 on 26.7, silently empty on 25.8). Proved
  reads (typed, NULL-valued, or absent-key) are not guarded. Seams at
  upstream/main: generic subscript `expr.rs:527`, map-subscript arm
  `expr.rs:506-525`, `reads_dynamic_map_key` (`mod.rs:7508`), mapper
  `array_element_or_null` (`function_mapper/clickhouse.rs:283`).

Rejected: casting the read to the comparison partner's type at the
equality site (the read can be projected, ordered or grouped; a wrong
cast converts silently); refusing every unproved subscript-then-key
read (a projection of one works today on both versions and must keep
working). `head(ms).id` and other non-subscript reads are unchanged.

Acceptance: unit rows assert the typed `CAST(... AS Nullable(Int64))`
around proved reads in join/filter position, plain reads for unproved
ones in projection, and the null-safe guard (no bare equality over an
unproved read) in `WHERE`/pattern-property/`IN` position; corpus rows
(the four issue queries, schema `social_integration`); live on 25.8 and
26.7 all four return Bob Johnson, Databricks goldens show the native
cast (and the plain read where unproved).

### #1606 — Negated float literals in the UInt64 band (done, PR #1620)

`RETURN -1e19` rendered `0 - 10000000000000000000` and wrapped as UInt64.
Landed at upstream/main: one shared `float_literal_sql` helper
(`src/render_plan/render_expr.rs:332`) used at both print sites
(`to_sql_query.rs:1979`, `write_to_sql.rs:185`): a whole finite `f64`
with `2^63 <= |f| < 2^64` spells `{:e}` (`1e19`, parsed Float64), every
other value byte-identical. The integer-constant division arms
(`to_sql_query.rs:431`/`:454`) and the parameter path
(`src/server/parameter_substitution.rs`, one signed token) are untouched;
`-7.0 / 2` stays float division. Recorded here so T5's row stays true;
no further work.

### #1574 — A NULL in a mixed-type list (#1574, PR #1624)

Problem: on the NV repro, `UNWIND [x.s, x.n] AS e` gives the right rows
but `count(e)` → 6 [3], `count(DISTINCT e)` → 4 [3], `toString(e)` → `''`
on NULL rows [NULL]; `x IS NULL`/`coalesce` already see NULL. A literal
`UNWIND [1, 'a', null]` is Code 386 on 26.7 and 3 [2] on 25.8. Cause:
under `use_variant_as_common_type = 1` (`sql_generator/mod.rs:156`) a
mixed list is `Array(Variant(...))` and its NULL is the Variant's own
NULL, counted and printed as a value. The lowering tracks the shape
(`Shape::Mixed`, `unwind.rs:180`; `unwound_lists`, `mod.rs:474`).

Decision — **no cast; present-only spellings on the plain Variant**
(PR #1624). The unwound element is exported exactly as it is (the
Boolean cast at the export, `unwind.rs` element export, is the only
cast there). The lowering marks a variable unwound from a list that may
hold a Variant (`List(Mixed)`, or `Mixed` from an `Array(Variant(...))`
column) and follows it through WITH projections. Only the consumers
that miscount a Variant NULL spell present-only, through new
`FunctionMapper` hooks (ClickHouse / Spark): `count` →
`countIf(NOT isNull(v))` / `count_if(NOT isnull(v))`; `count(DISTINCT)`
→ `uniqExactIf(v, NOT isNull(v))` / `count(DISTINCT CASE WHEN NOT
isnull(v) THEN v END)`; `toString` → `if(isNull(v), NULL, toString(v))`
/ the `CASE WHEN isnull …` mirror; `collect` keeps its present-only
`groupArrayIf` condition. `coalesce`, grouping and plain `DISTINCT`
already read a Variant NULL as NULL and do not change.

Rejected: casting the unwound element to `Dynamic` (or `VARIANT`) at
the UNWIND export (PR #1624 live evidence: it breaks `IN`, joins and
ordering of the same queries). Scope boundary, unchanged: a mixed list
with a NULL returned directly (not unwound) keeps today's spelling and
its documented limitation (`literal_list.rs` NULL policy); the literal
`[1, 'a', null]` UNWIND facet must be correct on 25.8, and on 26.7 stays
loud (Code 386 today) until the list-construction spelling lands.

Acceptance: unit rows assert proved one-shape lists
(`UNWIND [1, 2]`) are byte-identical and variant-unwound consumers carry
the present-only spellings; corpus rows for the literal facet; live on
both versions (NV fixture created by the test): `count(e), count(*)` →
3, 6; `count(DISTINCT e)` → 3; `toString(e)` NULL on NULL rows;
`collect(e)` excludes NULLs; `coalesce(e, 'x')` → `'x'`; `RETURN
DISTINCT e` keys the NULL once. Databricks: goldens + Spark oracle where
credentials allow.

### #1573 — `[true, 1]` loses the boolean (#1573)

Problem: `RETURN [true, 1]` → `[true, true]`; `[1, true]` → `[1, 1]`;
`[true, 1.5]` → `[1, 1.5]` [oracles preserve the bool], both versions.
`Bool`/`UInt8`/`Float64` share a ClickHouse common type, so neither the
plain list nor `array(...)` preserves element types. Seams at
upstream/main: `LiteralType` lumps Boolean with numbers
(`src/sql_generator/literal_list.rs:19`, Boolean arm `:80`, `meet :49`);
printer `list_sql` (`to_sql_query.rs:332`); parameters
(`parameter_substitution.rs` `json_literal_type`, array arm); mapper
`mixed_array_literal` (`function_mapper/mod.rs:235`, CH
`clickhouse.rs:427`).

Decision: Boolean literals get their own class (`LiteralType::Boolean`);
`Boolean ∧ Number` meets in a new `LiteralType::BoolNumber` (distinct
from `None`, the no-common-type path, because these elements *do* share
a ClickHouse type — the wrong one). `list_sql` spells a `BoolNumber`
list through a new `cast_dynamic` mapper hook (CH `CAST(e AS Dynamic)`,
Spark `CAST(e AS VARIANT)`) via `mixed_array_literal`, else the plain
array literal — the uniform cast-all form the issue proves on both
versions (`array(CAST(true AS Dynamic), CAST(1 AS Dynamic))` →
`Array(Dynamic)`, `[true, 1]`). Parameters do **not** take this
classification (review round 2): a `$list` parameter keeps main's
spelling exactly (substitution and lowering alike), because a
`dynamicType` guard or cast-back on its element is Code 43 — the
substituted value is not `Dynamic`. Only lists proved bool-and-number
in the query (literals, and property lists the lowering proves) spell
`Dynamic` elements. Property-expression lists (`[n.flag, n.count]`):
spell the same form only where the lowering proves a Bool element
beside a numeric element; unproved mixes stay unchanged (named
residual — the printer cannot see column types). Rejected: casting
only the booleans (relies on promotion at every arity/nesting);
treating bool+number as no-common-type (`array(true, 1)` is
`Array(Bool)` — the Variant never appears).

Filter joins over a `Dynamic` element read are guarded null-safe
(`join_key_guard`, #1623) with a cross-kind exclusion where the other
operand is proved boolean or number (`dynamicType(...)`): the guard
follows `WITH` carryings (`WITH DISTINCT x`, `WITH x AS y`) to the
unwound variable and covers inline map patterns
(`MATCH (u:User {user_id: x})`), which take the filter path whole. An
unwound bool-and-number list that may hold a `NULL` element is tracked
like a variant-unwound one (#1624), so `count(x)` / `count(DISTINCT x)`
/ `collect(x)` / `toString(x)` spell present-only: `count(x)` over
`UNWIND [true, null, 1]` is 2, and `toString(x)` of the `NULL` element
is `NULL`.

Acceptance: unit rows for the meeting rule and the literal spelling
(one-kind lists byte-identical; a list parameter's SQL carries no
`Dynamic` cast and no `dynamicType`); corpus rows (`[true, 1]`,
`[1, true]`, UNWIND, subscript); live on both versions (25.8, 26.7) the
repros preserve element types, `[true, 1] = [true, 1]` → true,
`= [1, true]` → false (raw), `true`/`1`/`2 IN [true, 1]` →
true/true/false, `1 IN [true]` → false, ORDER BY/DISTINCT keep the two
orders apart, a plain `[1, 2]` parameter joins and subscripts as on
main, carried and inline-map joins return the matching rows, and
`count`/`toString` over `UNWIND [true, null, 1]` are 2 / `NULL` on the
`NULL` row. Databricks goldens show the `VARIANT` casts; Spark live
where available.

### #1478 — List equality with NULL elements (#1478, PR #1622)

Problem: `a = [1,null]`, `a = b` (different lengths), `a IN [b]`,
`[1,3] IN [[1,2],[1,null]]` [all NULL in Neo4j] answer true/false/false/
false today. Only literal lists holding a `null` literal fold correctly.
Seams at upstream/main: list `=`/`<>` plain fallthrough
(`expr.rs:816` `operator_body`); scalar `IN` already three-valued
(`in_values`, `expr.rs:1559`; `in_listed`, `expr.rs:1457`); a NULL list
held as `[]` plus its condition (`null_list.rs:108` `held_list`, `:219`
`list_null`); bool-vs-number element lists already refused
(`boolean_operator` lists arm, `expr.rs:1074`).

Decision — **three-valued recursive list equality in the mapper**
(`list_equal`/`list_not_equal(a, b, depth)` in
`function_mapper/mod.rs`; depth = operand `Kind::List` nesting from the
lowering, capped at `LIST_EQUAL_MAX_DEPTH = 4` in PR #1622 — the CASE
doubles per level, so past four levels the SQL costs more than it can
answer; a comparison of deeper lists keeps today's plain `=`, named
residual; a `Kind::Unknown` element compares at depth 0). Shape per
level: lengths differ ⇒ false/true; a differing non-NULL pair ⇒
false/true; a NULL pair ⇒ NULL; else true/false. The pairing must not
throw where lengths differ (a plain aligned zip over unequal lengths is
Code 190): **at every level `b` is resized to `a`'s length**
(`arrayZip(a, arrayResize(b, length(a)))`; Spark's `arrays_zip` pads the
shorter side), **except where a side has no element type** (a parameter's
`[]`, a list of NULLs), which 25.8 cannot resize (Code 48) and
`arrayZipUnaligned` pairs. The unaligned zip is not the general spelling:
it makes each element `Nullable`, which a list, map, tuple or `Variant`
element is not (Code 43),
and the length arm still decides a mismatch. **Above the last level a
NULL pair is also a NULL element itself**, not only a NULL recursed
equality (`list_null_pair`: `x IS NULL OR y IS NULL OR (sub-equality IS
NULL)`) — a NULL element of a list of lists is no sublist to recurse on
and must not read as equal. A comparison with a written `[]`
has no pairs and is one of lengths. Spark spells the same CASE with
`arrays_zip` +
`exists(...)` over `p.col1`/`p.col2`, null-safe `<=>` for the differs
test, and a leading `a IS NULL OR b IS NULL` arm (Spark lists can be
NULL; ClickHouse lists cannot — a NULL ClickHouse list is held as `[]`
and wrapped by `list_null(...).condition()` at the lowering, as
`in_values` does). Lowering trigger in `Lowerer::operator`
(`expr.rs:724`): `Equal`/`NotEqual` with either operand `Kind::List`,
after the element/map arms and after `boolean_operator` (bool/number
element lists stay refused). `IN` of a list `x` replaces the `has()`
test in `in_values` with the three-valued per-element test; scalar `x`
keeps today's `has()` spelling byte-identical; `<>` is built by the
mapper from the same parts, not by negating `=`. Ordering comparisons
of lists with NULL elements keep today's dialect ordering.

Rejected: sentinel-rewriting NULL elements (collides with real data,
changes element types and ordering/DISTINCT of the rewritten list);
fixing only the literal fold (the one facet already right).

Acceptance: unit rows for the issue query (mapper CASE spelling, no
plain `=` between list columns), different-length and `[]` arms,
`list_not_equal`, `IN` of lists (no bare `has(` around a list `x`),
depth-2 recursion, literal-fold and scalar-`IN` goldens byte-identical,
bool/number element lists still refused; corpus rows (issue repro,
literal and self-equality facets); live on both versions e1/e2/e3/e6
all NULL, no-NULL variants correct. Databricks goldens show the
`arrays_zip` spelling.

### #1664 — A NULL inside a list parameter (#1664)

Problem: `t.nums = $l` (`l = [1, null]`), `$l = $m`, `[u.user_id] = [$i]`
(`i = null`) answer false, where Neo4j answers NULL (#1478's residual).
An unbound parameter has no element type to zip, and ClickHouse refuses
the zip for some lists a parameter can hold (`[]` Code 48 on 25.8; mixed
or nested lists Code 43), so spelling it for every parameter broke
queries that worked.

Decision — **the kind comes from the bound value**: the server holds the
parameter values before translating (HTTP `parameters`, Bolt RUN
parameters; the library and SQL-only output bind none).
`bound_plan::lower::param_kinds_of` classifies each JSON value once:
all numbers (integers and floats together — numbers compare across
their types) → `ListNum`, all strings → `ListStr`, a scalar number /
string / `null` → `Num` / `Str` / `Null`; booleans, an empty or all-NULL
list, mixed or nested values and objects prove nothing. The kinds ride
`ReadOptions::parameter_kinds` → `LowerOptions::parameter_kinds` into
`plain_value_of`, whose `Parameter` arm and NULL-element skip (a
null-valued parameter is a NULL element, as the literal is) make a
bound list parameter prove exactly what a literal list of the same
shape proves; `list_comparison` / `list_in_lists` are otherwise #1478's.
A literal list of NULLs holding at least one null-valued parameter
(`[$i]`) pairs at depth 1 with a proved number/string list (its elements
are NULL whatever the other side holds; lengths still differ first) —
a pure `[null]` keeps #1478's plain SQL. HTTP's query cache carries the
kinds in its scope (`QueryCacheKey::with_param_kinds`), since they
change the template's spelling. Unchanged residuals: a property of
unknown type, mixed-type lists in general, and comparisons inside
`reduce` (`in_reduce` still opts out).

Acceptance: unit pins for the kind table and for the zip spelling iff
the kind proves it (`=`, `<>`, `NOT`, `IN`, WHERE; unbound/empty/mixed/
nested/boolean/all-NULL/object parameters plain); the live battery
(`list_parameter_null_elements_on_live_clickhouse`, the issue's table
plus differing-pair and empty-parameter rows) is owed a live run.

### #1474 — A whole-number Float property in a graph value (#1474)

Problem: a node/relationship returned as a value is built as
`Map(String, Dynamic)` (`src/bound_plan/lower/value.rs`, graph-value
build; per-property cast in `function_mapper/clickhouse.rs`). ClickHouse
prints a whole `Float64` held in a `Dynamic` in JSON as `2`, not `2.0`,
so embedded decode makes `Value::Int64(2)` and Bolt packs an integer.
Declared property types exist (`property_types`,
`src/graph_catalog/graph_schema.rs:107`/`:470`) but no reader consults
them. HTTP JSON `2` is documented in the issue as "not wrong as such".

Decision — **live repro first, then decode-side declared-type coercion**.
Step 0 of the implementation PR records typed results for a
declared-`Float` property `f: 2.0` returned as a graph value over
embedded, Bolt and HTTP. The fix lands at the decode seams, the only
place the declared type is available: one helper in the `clickgraph`
crate walks a graph-value JSON tree (node `labels`+`properties`,
relationship `type`+`properties`, path lists) and rewrites an
integer-form JSON number to the `f64` of the same value for properties
declared `Float` (looked up by every label / the relationship type);
undeclared properties and non-integer numbers unchanged. Bolt seam:
`properties()` (`src/server/bolt_protocol/graph_values.rs`), schema
threaded into `packstream` from its caller, encoder stays type-agnostic.
Embedded seam: the row conversions in
`clickgraph-embedded/src/connection.rs`, applied to graph-value-shaped
cells before `Value::from` using the connection's schema. HTTP
unchanged (documented residual). Flat scalar columns unchanged unless
step 0 proves them affected (named follow-up — chdb JSON rows carry no
column types). Rejected: a build-side spelling change (ClickHouse
prints `CAST(2.0 AS Float64)::Dynamic` as `2` regardless — the issue's
own SQL); spelling floats as strings.

Acceptance: helper unit tests (node/rel/path nesting; declared-Float
`2` → `2.0`, declared-Int and undeclared `2` unchanged); Bolt packstream
Float marker assert; live after step 0: embedded returns
`Value::Float64(2.0)` inside graph values, Bolt decodes Float, HTTP
asserts the documented `2`. Corpus asserts no SQL-text change (this fix
is decode-side).

## 4. Out of scope here

- Element identity (cluster 2: #1334, #1410, #1387, #1383, #1388, #1354) uses
  T1/T3's canonical key parts, but is its own design.
- Lists of nodes in two physical forms (cluster 5: #1362, #1378, #1380,
  #1425) depends on this and on cluster 2.
- The temporal constructors and output (#1487, #1068 remainder) are
  spelling gaps owned by `TEMPORAL_ISO8601.md`, not typing.
