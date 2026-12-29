# Temporal output: ISO-8601 wire, constructors, durations (#1068, #1487)

Status: **partial, plan below** (2026-12-26, review #1619). The ISO
datetime output that exists today is opt-in; the #1487 map constructors
are specced and implemented on a parallel branch (PR #1629, not yet on
main); the #1068 duration model and fraction trimming are specced and
pending. Nothing in this file claims a form is landed unless §1 says so
at upstream/main `1d1c4557`.

## 1. True current state (upstream/main `1d1c4557`)

- **ISO datetime output is opt-in, default off.** It is the separate
  `DATETIME_ISO8601_SETTING` (`date_time_output_format = 'iso'`,
  `src/sql_generator/mod.rs:170`), added to the session settings only
  when the flag is on (`session_settings_with`, `mod.rs:176`;
  `portable_sql_with`, `mod.rs:228`). `SEMANTIC_SESSION_SETTINGS`
  (`mod.rs:156`) is only `join_use_nulls` + `use_variant_as_common_type`
  — ISO is not always-on. The flag defaults off
  (`src/config.rs:149` field, `:231`/`:269` off;
  `CLICKGRAPH_DATETIME_ISO8601` env fallback in
  `src/server/query_context.rs:187`), set from server config
  (`src/server/mod.rs:149`) or `cg --datetime-iso8601`.
- **`toString()` of a datetime: T-wrap, flag-gated.** When the flag is on
  and the render classifier proves the argument is a datetime, the
  emitter wraps it through `FunctionMapper::to_string_datetime`
  (`function_mapper/mod.rs:159`; ClickHouse `replace(toString(x), ' ',
  'T')` at `clickhouse.rs:388`, Databricks `replace(string(x), ' ', 'T')`
  at `databricks.rs:177`; gate at
  `src/sql_generator/emitters/clickhouse/to_sql_query.rs:2280`). A `Date`
  argument and an unknown argument stay byte-identical. Flag off,
  `toString` is exactly as before. Today the wrap swaps only the
  separator: the fraction keeps ClickHouse's scale (`.000`) — trimming
  is §3, pending.
- **String constructors work.** `datetime('…')`, `localdatetime('…')`,
  `date('…')` string forms are mapped (registry at
  `function_registry.rs:226`/`:267`/`:1029`); `datetime({epochmillis: x})`
  keeps its identity path (`epoch_millis_datetime`,
  `type_inference.rs:179`, consumed in `to_sql_query.rs` immediately
  after the `duration({map})` arm).
- **Map constructors and `time()` do not.** `date({year:…})`,
  `datetime({…})`, `localdatetime({…})` feed the map to a parse function
  or `toDate` (Code 43); `time('…')` has no registry entry (Code 46).
- **Duration wire today is the interval sum.** `duration({days:2,
  hours:3})` renders `(toIntervalDay(2) + toIntervalHour(3))` (arm at
  `to_sql_query.rs:2110`, units via `interval_expr_for_unit`,
  `function_translator.rs:271`); its wire form is `[2, 3]`, not
  `P2DT3H`. Temporal ± duration arithmetic reads through this spelling
  today and keeps doing so under §3.

## 2. #1487 — Temporal map constructors and `time()` (PR #1629, pending)

Problem: `localdatetime({year:2024, month:3, day:15})`,
`datetime({…})`, `date({…})` are loud engine errors (Code 43);
`time('10:30:00')` is Code 46. Oracle: the Neo4j values (2024-03-15,
2024-03-15T00:00, 10:30:00).

Plan (as implemented on PR #1629, branch
`fix/1487-temporal-constructors`): one dialect-parameter helper,
`temporal_component_expr(fn_lower, entries, dialect)`, in
`function_translator.rs` beside `interval_expr_for_unit`, called on the
structured `MapLiteral` the lowering already passes through
(`src/bound_plan/lower/expr.rs` constructor arm; renderer arm beside
`duration({map})` at `to_sql_query.rs:2110`). No SQL-text reparsing.

- `date({year[, month[, day]]})` → CH `makeDate(y, m, d)`, Spark
  `make_date(y, m, d)`. Defaults month = day = 1 (Neo4j); `year` absent
  ⇒ refused (§Refusal placement).
- `datetime({components})` / `localdatetime({components})` → CH
  `makeDateTime64(y, m, d, h, mi, s, fraction, 3[, 'UTC'])`, Spark
  `make_timestamp(y, m, d, h, mi, s + nanosecond/1e9)`. Defaults
  month = day = 1, time components 0.
  **Live-proven deviation 1 — the fraction rides the fraction argument
  (ClickHouse).** ClickHouse's signature is `(…, second, fraction,
  precision)` at scale 3: putting `s + nanosecond/1e9` in the seconds
  argument truncates, and a lone `3` after it is 3 ms of fraction, not
  millisecond precision (live-verified on 25.8 and 26.7 in PR #1629).
  So the nanoseconds fold into the fraction argument in milliseconds:
  `makeDateTime64(2024, 1, 1, 0, 0, 0, 500000000 / 1e6, 3)` for
  `nanosecond: 500000000`; no nanosecond ⇒ fraction `0`. `timezone`
  absent or the literal `'UTC'` ⇒ supported (`'UTC'` argument on CH, no
  argument on Spark); any other timezone ⇒ refused.
- `datetime({epochmillis: x})` keeps today's identity path byte-identical
  and takes precedence. `epochseconds` ⇒ refused (today Code 43, so
  refusal is no regression).
- `time('…')` / `localtime('…')` and their no-argument forms:
  **live-proven deviation 2 — the value spells as a String.**
  `formatDateTime(CAST(toTime(parseDateTime64BestEffort(toString(arg), 3))
  AS DateTime), '%H:%i:%S')`; no argument:
  `formatDateTime(CAST(toTime(now()) AS DateTime), '%H:%i:%S')`.
  Why not plain `toTime`: it rejects a String argument on 25.8
  (Code 43), and through the parse it renders that version's fixed-date
  DateTime (`1970-01-02 10:30:00`) — a wrong value on the wire, since
  the server forwards ClickHouse JSON verbatim. On 26.7 `toTime`
  returns its new Time type and renders correctly, but 25.8 has no Time
  type outside `enable_time_time64_type`, so the formatted String is
  the exact Neo4j time-of-day on both generations. A component of a
  `time()` (`time('…').hour`) reads the typed form
  (`CAST(toTime(…) AS DateTime)`), not the String. A string literal
  carrying a zone offset (`Z`/`±hh:mm`) ⇒ refused (the zone-less
  spelling would silently drop it). `time({map})`/`localtime({map})` ⇒
  refused (named scope cut).
- Databricks: `datetime`/`localdatetime` gain `to_timestamp` names,
  replacing today's ClickHouse-name fallback (which emits
  `parseDateTime64BestEffort` on Spark). `time()`/`localtime()` on
  Databricks ⇒ refused (Spark has no TIME value; a timestamp spelling
  would change the value's type).

**Live-proven deviation 3 — refusal placement is the lowering.**
`temporal_component_expr` returns `None` for everything it cannot
spell (missing `year`, unknown component incl. `epochseconds`, non-`'UTC'`
timezone, a `time({map})`, a zone-offset literal, `time`/`localtime`
where the dialect has none). The constructor arm in the lowering
(`expr.rs`) is the caller that turns `None` into the pipeline's own
`unsupported(...)`: the helper's spelling is discarded there (an
accepted call lowers as the scalar call it was, and the emitter spells
its map argument through the same helper). Refused forms therefore fail
with ClickGraph's `Unsupported` at lowering — never a map fed to a
parse function at the engine, never an offset silently dropped, never
a call-site dialect `if`.

Rejected: building a string from components and feeding
`parseDateTime64BestEffort` (lenient-parser surprises for no benefit);
supporting non-`UTC` zones now (its own design cycle; refusal is the
honest interim — every form is a loud engine error today).

Acceptance (PR #1629): unit rows for each spelling above, the fraction
fold (`nanosecond: 500000000` ⇒ `500000000 / 1e6` in the fraction
argument), `'UTC'` accepted / `'+01:00'` and missing-`year` refused,
`epochmillis` byte-identical, `time('10:30:00')` carrying the
`formatDateTime(CAST(toTime(…` spelling and its offset/map refusals,
`time('…').hour` reading the typed form; corpus rows (both dialects,
`temporal_constructor_*`); live on 25.8 and 26.7 every problem row
returns the Neo4j value with the version-pinned exact value + meta
type (String `"10:30:00"` for `time()` on both generations), refused
forms stay loud with `Unsupported`.

## 3. #1068 remainder — Duration model, fraction trimming (pending)

Nothing in this section is implemented at upstream/main `1d1c4557`
(verified by grep: no `duration_iso8601` spelling, `to_string_datetime`
is the plain separator swap). Status per item is stated inline.

**Opt-in stays.** Flipping the ISO default on is rejected: it changes
the wire format for every existing client (space → `T`, added zone,
fraction scale) and needs its own migration decision. Flag-on is the
ISO mode this spec proves; flag-off stays byte-identical.

**Fraction trimming — `toString()` only, flag on (pending).** Neo4j
prints no fraction when zero and no trailing zeros otherwise
(`1984-10-11T12:31:14`, `…14.5`); ClickHouse's iso output keeps the
column scale (`.000`). Extend `to_string_datetime` with the two-step
trim the distinct key already uses (`plain_text` clock,
`clickhouse.rs:126`), after the separator swap:

- ClickHouse: `replaceRegexpOne(replaceRegexpOne(x, '\.[0-9]*[1-9])0+$',
  '\1'), '\.0+$', '')` (keep through the last non-zero digit, then
  drop a bare `.0…`).
- Databricks (amendment): the same two steps through Spark's
  `regexp_replace` — `regexp_replace(replace(string(x), ' ', 'T'),
  '(\.[0-9]*[1-9])0+$', '$1')`, then `regexp_replace(…, '\.0+$', '')`
  (`$1` is Spark's/Java's backreference; precedent `databricks.rs`
  `day_or_time_text`). Spark has no `replaceRegexpOne`; trimming is in
  scope for both dialects, no Spark residual.

The bare wire form keeps ClickHouse's iso scale (`.000Z`): trimming it
would mean wrapping every datetime projection, rejected for blast
radius. This is the documented, accepted divergence.

**Duration — ISO string as the bare value, interval as the arithmetic
operand (pending).** No new value type in this wave. The lowering
chooses the spelling by context:

- *Bare-value contexts* (projection item, `toString()` argument, list
  element, CASE branch): `duration({map})` spells the ISO string
  `P[n]Y[n]M[n]DT[n]H[n]M[n]S`.
  - All components literal integers ⇒ fold to the literal string at
    lowering (weeks ×7 into days; literal sub-second components fold
    into one fractional second, trimmed: 500 ms ⇒ `PT0.5S`; all-zero
    ⇒ `PT0S`).
  - Expression components in Y/M/W/D/H/M/S ⇒ a new mapper hook
    `duration_iso8601(parts)`: CH
    `concat('P', if(<y> <> 0, concat(toString(<y>), 'Y'), ''), …, 'T', …)`
    with zero components omitted; Spark the same shape through its
    string cast. A non-literal sub-second component ⇒ refused at
    lowering (named cut; literal sub-second folds above).
  - `duration(m)` of a carried map stays refused (existing lowering
    test precedent).
- *Arithmetic contexts*: `temporal ± duration({map})` keeps today's
  interval-sum spelling (`to_sql_query.rs:2110`, `interval_expr_for_unit`)
  — the operator lowering requests the interval form for a `duration()`
  operand when the other operand is temporal-typed.
  `duration ± duration` as a bare value ⇒ refused at lowering (today it
  mis-renders as an interval sum — refusal is an improvement); ordering
  comparisons with a `duration()` operand ⇒ refused (ISO strings do not
  order like durations). Equality of durations compares the ISO
  strings, which is exact.
- *Component access*: `duration({…}).days` (and `months`, `years`,
  `hours`, `minutes`, `seconds`, `nanoseconds`) on a syntactic
  `duration({…})` folds to that component (a sub-arm in the
  property-access lowering, before the variable-parse failure).
  Component access on a carried variable ⇒ refused at lowering (named
  residual; needs kind tracking this wave does not add).

Rejected: a full Duration value type (new render type, Bolt packstream,
typed wire values on every transport at once). The string model matches
Neo4j's wire form for the repro (`P2DT3H`) while arithmetic keeps its
proven interval path; the typed-wire bullet is deferred to a follow-up
spec.

Acceptance when implemented: unit rows `duration({days:2, hours:3})` →
`'P2DT3H'`, `{months:3, days:5, hours:2}` → `'P3M5DT2H'`, `{weeks:2}` →
`'P14D'`, all-zero → `'PT0S'`, `{seconds:1, milliseconds:500}` →
`'PT1.5S'`; expression components carrying the mapper `concat(` builder
with non-literal `nanoseconds` refused; `datetime + duration` interval
goldens byte-identical; component-access fold; `duration + duration`
refused; flag-on `toString(datetime('…T10:30:00.500'))` carrying the
trim (CH `replaceRegexpOne`, Spark `regexp_replace` with `$1`, no
`replaceRegexpOne` in the Spark text) and flag-off byte-identical.
Corpus rows (both dialects): bare `duration({days:2, hours:3})`,
`datetime({…}) + duration({days:1})` (interval form unchanged),
`toString(datetime('…'))` (flag-off golden unchanged; flag-on spelling
asserted by unit/live). Live on both ClickHouse versions, flag on and
off: flag-on `toString` → `…T10:30:00` / `…T10:30:00.5`, bare wire
keeps `.000Z` (documented), flag-off byte-identical to today; bare
`duration({days:2, hours:3})` → `P2DT3H` on HTTP and Bolt;
`datetime + duration` values unchanged. Databricks: ISO-builder golden;
Spark oracle where credentials allow.

Implemented-vs-pending ledger: landed today — opt-in ISO setting and
flag-gated `toString` T-wrap (§1), string constructors, interval-sum
duration wire. Pending on PR #1629 — §2 map constructors and `time()`.
Pending on PR #1631 — the duration ISO model. Pending, no branch — §3
trimming.
