# Spec: Temporal output ISO-8601 (#1068)

Status: PARTIAL — datetime facet implemented (T separator on wire + toString); duration facet deferred.
Owner: hari2353

## Problem

Temporal values render in non-ISO-8601 form:
1. datetime uses space separator (2024-03-15 10:30:00.000) instead of T (2024-03-15T10:30:00).
2. duration renders as array [2, 3] instead of ISO-8601 string P2DT3H.

## Resolution (datetime facet)

Both facets of the datetime part are addressed (PR implementing this spec):

- **Wire (bare values):** `date_time_output_format = 'iso'` is added to
  `SEMANTIC_SESSION_SETTINGS`, so every ClickHouse output path (HTTP, chdb
  embedded, SQL-only via `portable_sql`) renders DateTime/DateTime64 as
  `2024-03-15T10:30:00.000Z` (T between date and time plus a zone offset).
  String-valued settings are quoted in `SETTINGS`/`SET` clauses (`setting_sql`)
  while client option values stay raw.
- **`toString()` of a datetime:** the emitter wraps the call in
  `replace(toString(<arg>), ' ', 'T')` when the classifier proves the arg is
  `RenderType::DateTime` (#1068), via `FunctionMapper::to_string_datetime`
  (ClickHouse: `replace(toString(x), ' ', 'T')`; Databricks:
  `replace(string(x), ' ', 'T')`). A `Date` arg (no time-of-day) and an
  unknown arg stay byte-identical. `localdatetime` maps to the same branch and
  gains the T while staying zone-less, matching Neo4j's LocalDateTime form.

## Design decision needed (still open)

- **Duration:** needs a Duration type model. Defer to a separate design cycle.
- **Fraction trimming:** Neo4j trims trailing zero groups in the fraction
  (`1984-10-11T12:31:14` when zero); ClickHouse's `iso` output keeps the
  column scale (`.000`). Byte-exact trimming is deferred pending a live Neo4j
  oracle — the current form keeps the separator/offset fix that is the issue's
  core complaint and stays consistent with ClickHouse's precision.

## Effort

M/L — datetime part done (S); duration part is L (type model).

## Success criteria

1. `toString(datetime('2024-03-15T10:30:00'))` → `2024-03-15T10:30:00.000` (T separator) ✓
2. Bare `RETURN datetime('2024-03-15T10:30:00')` → `2024-03-15T10:30:00.000Z` (T + offset) ✓
3. `duration({days:2, hours:3})` → `P2DT3H` — deferred (needs Duration type model)
4. Corpus goldens: no SQL-text change for toString-of-datetime queries in the
   corpus ratchet (none exercise toString over a datetime), so no golden churn.

---

## Appendix — Wave 1 additions (2026-12-24)

The sections above are the landed-facet record, reproduced verbatim.
This appendix was appended 2026-12-24 without rewriting them (the file
was untracked in the checkout this branch forked from upstream
`5f8aef77`, where it does not exist; the text above is the fork-main
record). It specs the two remainders owned here: #1487 (temporal
constructor forms) and #1068 (Duration model, fraction trimming, and
the flag reconciliation). Citations are at `5f8aef77`.

### #1487 — Temporal constructors `localdatetime({map})`, `datetime({map})`, `date({map})`, `time()` fail

#### Problem

`localdatetime('2024-03-15T10:30:00')` is fixed upstream. Still loud at
the engine today (Wave 0 matrix, #1487 PARTLY-FIXED, re-verified):

| Cypher | SQL emitted today | Result |
|---|---|---|
| `localdatetime({year:2024, month:3, day:15})` | `parseDateTime64BestEffort(map('day', toString(15), …), 3)` | Code 43 |
| `datetime({year:2024, month:3, day:15})` | `parseDateTime64BestEffort(map(...), 3)` | Code 43 |
| `date({year:2024, month:3, day:15})` | `toDate(map(...))` | Code 43 |
| `time('10:30:00')` | `time('10:30:00')` (unmapped) | Code 46 |

Seams: registry mappings `datetime`
(`src/sql_generator/emitters/clickhouse/function_registry.rs:226-239`),
`date` (`:267-285`), `localdatetime` (`:1029-1042`), `localtime`
(`:1045-1056`, the `toTime` precedent); no `time` entry exists. The
lowering already passes a constructor's map argument through as a
structured `MapLiteral` (`src/bound_plan/lower/expr.rs:2549-2560`
constructor list, `:2603` `map_as_is`, defined `expr.rs:689-700`), and
the renderer already special-cases `duration({map})` on that
structure (`src/sql_generator/emitters/clickhouse/to_sql_query.rs:2110-2145`)
beside the shared dialect helper `interval_expr_for_unit`
(`src/sql_generator/emitters/clickhouse/function_translator.rs:271-315`).
The epoch-millis map form is handled separately and stays:
`epoch_millis_datetime` (`src/sql_generator/emitters/clickhouse/type_inference.rs:179-189`),
consumed at `to_sql_query.rs:2147-2152`.

#### Resolution

Component-form spellings from a new dialect-parameter helper
`temporal_component_expr(fn_lower, entries, dialect)` in
`function_translator.rs` beside `interval_expr_for_unit`, called from
a sibling arm to the `duration({map})` arm at `to_sql_query.rs:2111`
(same structured `MapLiteral`, so no SQL-text reparsing). Per form:

- `date({year[, month[, day]]})` → CH `makeDate(y, m, d)`,
  Spark `make_date(y, m, d)`. Defaults `month=1`, `day=1` (Neo4j);
  `year` absent ⇒ loud `unsupported`.
- `datetime({components})` / `localdatetime({components})` →
  CH `makeDateTime64(y, m, d, h, mi, s + nanosecond/1e9, 3)` (plus a
  timezone argument only in the `UTC` case below),
  Spark `make_timestamp(y, m, d, h, mi, s + nanosecond/1e9)`.
  Defaults `month=1`, `day=1`, `hour=minute=second=nanosecond=0`;
  `year` absent ⇒ loud. `timezone` absent or the literal `'UTC'` ⇒
  supported (`makeDateTime64(..., 'UTC')` on CH; no argument on Spark).
  Any other `timezone` value ⇒ loud `unsupported` on both dialects
  (named residual: zone conversion is a follow-up, and silently
  dropping a zone would be a wrong answer).
- `datetime({epochmillis: x})` keeps today's identity path
  (`to_sql_query.rs:2147-2152`) byte-identical and takes precedence.
  `epochseconds` map form ⇒ loud `unsupported` (named scope cut; it
  is Code 43 today, so loud is no regression).
- `time('10:30:00')` → CH `toTime(x)`, a new registry entry mirroring
  `localtime` (`function_registry.rs:1045-1056`), whose string form
  the issue confirms works. A string literal carrying a zone offset
  (a trailing `Z` or `±hh:mm` after the time) ⇒ loud at lowering:
  `toTime` is the zone-less spelling and dropping an offset silently
  would be wrong. `time({map})` ⇒ loud `unsupported` (named scope
  cut; the component helper does not grow a time-of-day form here).
- Databricks: `datetime` gains `databricks_name: Some("to_timestamp")`
  and `localdatetime` likewise, replacing today's CH-name fallback
  (`name_for`, `function_registry.rs:201-208`, which emits
  `parseDateTime64BestEffort` on Spark). `time()`/`localtime()` on
  Databricks ⇒ loud `unsupported` (Spark has no TIME type; a
  timestamp spelling would change the value's type). The refusal
  rides the same helper/arm (helper returns `None` ⇒ `unsupported`),
  not a dialect `if` at a call site.

Rejected: building a string from the components and feeding
`parseDateTime64BestEffort`. It round-trips through the engine's
lenient parser (locale/offset surprises, silent component drops) for
no benefit over the component constructors, which are exact.

Rejected: supporting non-`UTC` timezones now via `at_timezone` /
engine zone arguments. Correct zone semantics differ per dialect and
per form; that is its own design cycle, and loud refusal is the
honest interim (today every form is a loud engine error anyway).

#### Acceptance

- Unit: `temporal_map_constructors_1487` (tests.rs: `date({year:2024,
  month:3, day:15})` SQL contains `makeDate(2024, 3, 15)`;
  `datetime({year:2024})` contains `makeDateTime64(2024, 1, 1, 0, 0,
  0, 3)` defaults; `nanosecond: 500000000` folds into the seconds
  argument; `timezone: 'UTC'` accepted, `timezone: '+01:00'` and
  missing-`year` refused; `datetime({epochmillis: x})` byte-identical
  to today), `time_constructor_maps_to_time_1487` (`time('10:30:00')`
  contains `toTime(`; offset literal refused).
- Corpus rows (schema `social_integration`, both-dialect goldens):
  the four Problem rows plus `date({year: 2024})`,
  `datetime({year: 2024, month: 3, day: 15, hour: 10, minute: 30})`.
  Databricks goldens assert `make_date(`/`make_timestamp(`/`to_timestamp(`
  and the intended Databricks churn is listed line-by-line in the PR.
- Live (both ClickHouse versions): every Problem row returns the
  Neo4j value (2024-03-15, 2024-03-15T00:00, 10:30:00) instead of
  Code 43/46; refused forms stay loud with ClickGraph's own
  `Unsupported`, not ClickHouse codes. No `toDate(map(...))` or
  `parseDateTime64BestEffort(map(...))` text remains (unit grep).

### #1068 remainder — Duration type model, fraction trimming, flag reconciliation

#### Problem

`duration({days:2, hours:3})` renders as the interval sum
`(toIntervalDay(2) + toIntervalHour(3))` (seam:
`to_sql_query.rs:2110-2145` over `interval_expr_for_unit`,
`function_translator.rs:271-315`), whose wire form is `[2, 3]`, not
Neo4j's `P2DT3H`. The landed text above defers exactly this ("needs a
Duration type model") and defers fraction trimming pending a Neo4j
oracle.

**Reconciliation with the text above.** It claims
`date_time_output_format = 'iso'` was added to
`SEMANTIC_SESSION_SETTINGS`. At `5f8aef77` that is not so:
`SEMANTIC_SESSION_SETTINGS` is only `join_use_nulls` +
`use_variant_as_common_type` (`src/sql_generator/mod.rs:156-157`);
the ISO setting is the separate opt-in `DATETIME_ISO8601_SETTING`
(`mod.rs:166-170`), included only when the flag is on
(`session_settings_with`, `mod.rs:184-186`; `portable_sql_with`,
`mod.rs:228-241`), and the `toString` T-wrap is gated on the same
flag (`to_sql_query.rs:2273-2289`). The flag defaults off
(`src/config.rs:149,231,269` — `CLICKGRAPH_DATETIME_ISO8601`),
plumbed via `src/server/query_context.rs:162-203` (env fallback for
embedded at `:187-188`), set from server config
(`src/server/mod.rs:149`) or `cg --datetime-iso8601`. This section
supersedes the landed claim; the landed text is not rewritten here.

#### Resolution

**Datetime output stays opt-in (default off).** Rejected: flipping
the default on — it changes the wire format for every existing client
(space → `T`, added zone, fraction scale) in a wave whose mandate is
silent-wrong fixes, and needs its own migration decision. Flag-on is
the ISO mode this spec proves; flag-off stays byte-identical.

**Fraction trimming applies to `toString()` only, flag on.** Extend
`to_string_datetime` (mapper hook `mod.rs:154-159`; CH impl
`clickhouse.rs:388-392`, today a plain space→`T` replace; Spark impl
`databricks.rs:177`) with the trailing-zero trim the distinct key
already uses (`plain_text` clock, `clickhouse.rs:129-132`):
`replaceRegexpOne(replaceRegexpOne(x, '\.[0-9]*[1-9])0+$', '\1'),
'\.0+$', '')` after the separator swap. Neo4j prints no fraction when
zero and no trailing zeros otherwise
(`1984-10-11T12:31:14`, `…14.5`). The bare wire form keeps ClickHouse's
iso scale (`.000Z`, landed success criterion 2 above): trimming it
would mean wrapping every datetime projection, rejected for blast
radius. This is the documented, accepted divergence.

**Duration: ISO string as the bare value, interval as the arithmetic
operand.** No new value type in this wave (rejected below). The
lowering (`expr.rs:2549-2609` constructor arm) chooses the spelling
by context:

- *Bare-value contexts* — a projection item, a `toString()` argument,
  a list element, a CASE branch: `duration({map})` spells the ISO
  string `P[n]Y[n]M[n]DT[n]H[n]M[n]S`.
  - All components literal integers ⇒ fold to the literal string at
    lowering (`weeks` ×7 into days; literal sub-second components
    fold into one fractional second, trimmed: 500 ms ⇒ `PT0.5S`;
    all-zero ⇒ `PT0S`).
  - Expression components in Y/M/W/D/H/M/S ⇒ a new mapper hook
    `duration_iso8601(parts)`: CH `concat('P', if(<y> <> 0,
    concat(toString(<y>), 'Y'), ''), …, 'T', …)` with zero components
    omitted; Spark the same shape through its string cast. A
    non-literal sub-second component ⇒ loud `unsupported` (named
    cut; literal sub-second folds above).
  - `duration(m)` of a carried map stays refused (existing test,
    `src/bound_plan/lower/tests.rs:7218-7221`).
- *Arithmetic contexts* — `temporal ± duration({map})` keeps today's
  interval-sum spelling and `render_interval_arithmetic`
  (`to_sql_query.rs:543-…`): the operator lowering requests the
  interval form for a `duration()` operand when the other operand is
  temporal-typed. `duration ± duration` as a bare value ⇒ loud
  `unsupported` (today it mis-renders as an interval sum — loud is an
  improvement, not a regression); ordering comparisons (`<` …) with a
  `duration()` operand ⇒ loud (ISO strings do not order like
  durations). Equality of durations compares the ISO strings, which
  is exact.
- *Component access* — `duration({…}).days` (and `months`, `years`,
  `hours`, `minutes`, `seconds`, `nanoseconds`) on a syntactic
  `duration({...})` folds to that component (new sub-arm in the
  `PropertyAccessExp` lowering, `expr.rs:299-344`, before the
  `parse_var` failure). Component access on a carried variable ⇒
  loud `unsupported` (named residual; it needs kind tracking this
  wave does not add).

Rejected: a full Duration value type (new `RenderType`, Bolt Duration
packstream, typed wire values on HTTP/embedded). It is the faithful
end state but changes result serialization on every transport at
once; the string model matches Neo4j's wire form for the repro
(`P2DT3H`) while arithmetic keeps its proven interval path. The
issue's "wire types should carry the temporal/duration type" bullet
is explicitly deferred to that follow-up spec.

#### Acceptance

- Unit: `duration_literal_renders_iso8601_1068`
  (`duration({days:2, hours:3})` → `'P2DT3H'` literal;
  `duration({months:3, days:5, hours:2})` → `'P3M5DT2H'`;
  `duration({weeks:2})` → `'P14D'`; all-zero → `'PT0S'`;
  `duration({seconds:1, milliseconds:500})` → `'PT1.5S'`),
  `duration_expression_components_iso8601_1068` (SQL carries the
  mapper `concat(` builder; non-literal `nanoseconds` refused),
  `datetime_plus_duration_stays_interval_1068` (existing interval
  goldens byte-identical), `duration_component_access_folds_1068`,
  `duration_plus_duration_refused_1068`,
  `tostring_datetime_trims_fraction_1068` (flag on: SQL contains the
  trim `replaceRegexpOne`; flag off: byte-identical to today —
  `with_datetime_iso8601` test precedent at `to_sql_query.rs:4024-4031`).
- Corpus rows (schema `social_integration`, both dialects):
  `RETURN duration({days: 2, hours: 3}) AS d`,
  `RETURN datetime({year: 2024, month: 3, day: 15}) + duration({days: 1}) AS d`
  (interval form unchanged), `RETURN toString(datetime('2024-03-15T10:30:00')) AS s`
  (golden under the flag-off corpus default is unchanged; the flag-on
  spelling is asserted by unit/live rows).
- Live (both ClickHouse versions, flag on and off): flag-on
  `toString(datetime('2024-03-15T10:30:00'))` → `2024-03-15T10:30:00`
  (no fraction), `…T10:30:00.500` → `…T10:30:00.5`; bare wire keeps
  `.000Z` (documented); flag-off output byte-identical to today.
  Bare `duration({days:2, hours:3})` → `P2DT3H` on HTTP and Bolt;
  `datetime + duration` values unchanged. Databricks: ISO-builder
  golden; Spark oracle run if credentials available.

#### Amendment: Spark fraction-trim spelling (2026-12-24)

The #1068 Resolution above extends `to_string_datetime` with
ClickHouse's `replaceRegexpOne(...)` and cites the Spark impl
(`src/sql_generator/function_mapper/databricks.rs:177-180`, today
`replace(string(x), ' ', 'T')`). Spark SQL has no `replaceRegexpOne`;
that sentence is superseded for the Databricks branch by this
spelling, same two-step trim (keep through the last non-zero digit,
then drop a bare `.0…`), through Spark's `regexp_replace` (precedent
in the same mapper: `day_or_time_text`, `databricks.rs:153`):

```
regexp_replace(
  regexp_replace(replace(string(<expr>), ' ', 'T'),
                 '(\.[0-9]*[1-9])0+$', '$1'),
  '\.0+$', '')
```

(`$1` is Spark's/Java's backreference; Rust-source escaping follows
the `databricks.rs:153` precedent.) Trimming is therefore in scope
for both dialects — no Spark residual. Acceptance row, added to the
matrix above: unit `spark_tostring_datetime_trims_fraction_1068`
(Databricks mapper test: output contains `regexp_replace` and `$1`,
and contains no `replaceRegexpOne`), plus the Spark oracle row
(`toString(datetime('…T10:30:00.500'))` → `…T10:30:00.5`) where
credentials are available; golden-only evidence otherwise, as
recorded for the other Databricks rows.

#### Reconciliation ledger for the landed text above (2026-12-24)

Each landed line, mapped to its current status. The landed text is
not edited; this ledger is the supersession record.

| Landed text | Current status |
|---|---|
| Status (`:3`): "PARTIAL — datetime facet implemented (T separator on wire + toString); duration facet deferred" | **Superseded in part.** At `5f8aef77` the datetime facet is implemented *flag-on only* (default off — see the #1068 reconciliation above). "Duration deferred" is superseded by the appendix: specced (bare ISO string model), implementation pending. |
| Resolution, wire bullet (`:16-21`): `date_time_output_format = 'iso'` in `SEMANTIC_SESSION_SETTINGS`, always-on | **Incorrect at `5f8aef77`.** The setting is the separate opt-in `DATETIME_ISO8601_SETTING` (`src/sql_generator/mod.rs:170`), added only when the flag is on (`:184-186`). Decision above: opt-in stays. |
| Resolution, `toString()` bullet (`:22-28`): classifier-proved wrap via `FunctionMapper::to_string_datetime` | **Mechanism stands, gate omitted in landed text.** The wrap fires only with the flag on (`to_sql_query.rs:2280-2288`). Flag-on, the appendix now also trims the fraction (Spark spelling per the amendment above). |
| "Design decision needed (still open)" — Duration (`:30-32`) | **Decided** in the appendix (string-value model; arithmetic stays interval; carried-variable component access loud). Heading superseded. |
| "Design decision needed (still open)" — Fraction trimming (`:33-37`) | **Decided** in the appendix: trim in `toString()` on both dialects; bare wire keeps the `.000` scale as the documented divergence. Heading superseded. |
| Success criterion 1 (`:45`): `toString(datetime(...))` → `…T10:30:00.000` ✓ | **Superseded flag-on:** trimmed form `…T10:30:00` (no fraction; `.500` → `.5`). Flag-off the value has a space separator and `.000`, as before this spec. |
| Success criterion 2 (`:46`): bare wire → `…T10:30:00.000Z` ✓ | **Stands, flag-on only** (landed text implied unconditional). |
| Success criterion 3 (`:47`): `duration({days:2, hours:3})` → `P2DT3H` — deferred | **Decided, implementation pending.** Owned by the appendix Acceptance (`duration_literal_renders_iso8601_1068` et al.). |
| Success criterion 4 (`:48-49`): no golden churn for toString-of-datetime | **Stood for the landed change.** The appendix changes (flag-on trimming, bare duration spelling) do churn goldens and are justified line-by-line in their implementation PRs. |