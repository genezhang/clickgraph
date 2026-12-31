use super::function_registry::get_function_mapping;
/// Neo4j Function Translator
///
/// Translates Neo4j function calls to ClickHouse SQL equivalents
use std::collections::HashSet;
use std::sync::LazyLock;

/// Prefix for ClickHouse pass-through functions (scalar or auto-detected aggregates)
/// Usage: ch.functionName(args) -> functionName(args) passed directly to ClickHouse
/// Uses dot notation for Neo4j ecosystem compatibility (like apoc.*, gds.*)
pub const CH_PASSTHROUGH_PREFIX: &str = "ch.";

/// Prefix for explicit ClickHouse aggregate functions
/// Usage: chagg.functionName(args) -> functionName(args) with automatic GROUP BY
/// Use this for ANY aggregate function, including custom or new ones not in the registry
pub const CH_AGG_PREFIX: &str = "chagg.";

/// Registry of known ClickHouse aggregate functions
/// These functions require GROUP BY when used with non-aggregated columns
///
/// NOTE: For functions not in this registry, use ch.agg.functionName() to explicitly
/// mark them as aggregates.
///
/// Categories:
/// - Basic: count, sum, avg, min, max, any, anyLast, first_value, last_value
/// - Unique counting: uniq, uniqExact, uniqCombined, uniqCombined64, uniqHLL12, uniqTheta
/// - Quantiles: quantile, quantiles, quantileExact, quantileTDigest, quantileBFloat16, quantileGK, quantileDD, etc.
/// - Array: groupArray, groupArraySample, groupUniqArray, groupArrayMovingSum, groupArrayMovingAvg
/// - Statistics: varPop, varSamp, stddevPop, stddevSamp, covarPop, covarSamp, corr, skewPop, kurtPop
/// - TopK: topK, topKWeighted, approx_top_k, approx_top_sum
/// - ArgMin/Max: argMin, argMax, argAndMin, argAndMax
/// - Funnel: windowFunnel, retention, sequenceMatch, sequenceCount, sequenceNextNode
/// - Bitmap: groupBitmap, groupBitmapAnd, groupBitmapOr, groupBitmapXor, groupBitAnd, groupBitOr, groupBitXor
/// - Map: sumMap, minMap, maxMap, avgMap
/// - Statistical tests: mannWhitneyUTest, studentTTest, welchTTest, kolmogorovSmirnovTest
/// - Other: simpleLinearRegression, stochasticLinearRegression, entropy, sparkbar, groupConcat
static CH_AGGREGATE_FUNCTIONS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    let mut s = HashSet::new();

    // Basic aggregates
    s.insert("count");
    s.insert("sum");
    s.insert("avg");
    s.insert("min");
    s.insert("max");
    s.insert("any");
    s.insert("anylast");
    s.insert("anyheavy");
    s.insert("first_value");
    s.insert("last_value");

    // Unique counting (HyperLogLog variants)
    s.insert("uniq");
    s.insert("uniqexact");
    s.insert("uniqcombined");
    s.insert("uniqcombined64");
    s.insert("uniqhll12");
    s.insert("uniqtheta");

    // Quantiles and percentiles (comprehensive - all ClickHouse quantile variants)
    s.insert("quantile");
    s.insert("quantiles");
    s.insert("quantileexact");
    s.insert("quantileexactlow");
    s.insert("quantileexacthigh");
    s.insert("quantileexactweighted");
    s.insert("quantileexactexclusive");
    s.insert("quantileexactinclusive");
    s.insert("quantileexactweightedinterpolated");
    s.insert("quantiletdigest");
    s.insert("quantiletdigestweighted");
    s.insert("quantilebfloat16");
    s.insert("quantilebfloat16weighted");
    s.insert("quantiletiming");
    s.insert("quantiletimingweighted");
    s.insert("quantiledeterministic");
    s.insert("quantilegk"); // Greenwald-Khanna algorithm
    s.insert("quantiledd"); // DDSketch algorithm
    s.insert("quantileinterpolatedweighted");
    s.insert("quantileprometheushistogram");
    s.insert("quantilesexactexclusive");
    s.insert("quantilesexactinclusive");
    s.insert("quantilesgk");
    s.insert("median");
    s.insert("medianexact");
    s.insert("medianexactlow");
    s.insert("medianexacthigh");
    s.insert("medianexactweighted");
    s.insert("mediantiming");
    s.insert("mediantdigest");
    s.insert("medianbfloat16");
    s.insert("mediandeterministic");

    // Array collection
    s.insert("grouparray");
    s.insert("grouparraysample");
    s.insert("groupuniqarray");
    s.insert("grouparrayinsertat");
    s.insert("grouparraymovingsum");
    s.insert("grouparraymovingavg");
    s.insert("grouparrayarray");

    // Statistics
    s.insert("varpop");
    s.insert("varsamp");
    s.insert("stddevpop");
    s.insert("stddevsamp");
    s.insert("covarpop");
    s.insert("covarsamp");
    s.insert("corr");
    s.insert("skewpop");
    s.insert("skewsamp");
    s.insert("kurtpop");
    s.insert("kurtsamp");

    // TopK
    s.insert("topk");
    s.insert("topkweighted");

    // ArgMin/Max
    s.insert("argmin");
    s.insert("argmax");

    // Funnel and retention analysis
    s.insert("windowfunnel");
    s.insert("retention");
    s.insert("sequencematch");
    s.insert("sequencecount");
    s.insert("sequencenextnode");

    // Bitmap aggregates
    s.insert("groupbitmap");
    s.insert("groupbitmapand");
    s.insert("groupbitmapor");
    s.insert("groupbitmapxor");
    s.insert("groupbitand");
    s.insert("groupbitor");
    s.insert("groupbitxor");

    // Map aggregates
    s.insert("summap");
    s.insert("minmap");
    s.insert("maxmap");
    s.insert("avgmap");
    s.insert("summapwithoverflow");
    s.insert("sumwithoverflow");

    // Histogram
    s.insert("histogram");

    // Regression
    s.insert("simplelinearregression");
    s.insert("stochasticlinearregression");
    s.insert("stochasticlogisticregression");

    // Statistical tests
    s.insert("studentttest");
    s.insert("studentttestonesample");
    s.insert("welchttest");
    s.insert("kolmogorovsmirnovtest");
    s.insert("meanztest");
    s.insert("analysisofvariance");

    // Other useful aggregates
    s.insert("entropy");
    s.insert("mannwhitneyutest");
    s.insert("rankcorr");
    s.insert("exponentialmovingaverage");
    s.insert("exponentialtimedecayedavg");
    s.insert("exponentialtimedecayedcount");
    s.insert("exponentialtimedecayedmax");
    s.insert("exponentialtimedecayedsum");
    s.insert("intervallengthsum");
    s.insert("boundingratio");
    s.insert("contingency");
    s.insert("cramersv");
    s.insert("cramersvbiascorrected");
    s.insert("theilsu");
    s.insert("maxintersections");
    s.insert("maxintersectionsposition");
    s.insert("sparkbar");
    s.insert("groupconcat");
    s.insert("singlevalueornull");
    s.insert("categoricalinformationvalue");
    s.insert("sumkahan");
    s.insert("sumcount");
    s.insert("avgweighted");
    s.insert("largesttrianglethreebuckets");
    s.insert("flamegraph");

    // Approx TopK
    s.insert("approx_top_k");
    s.insert("approx_top_sum");

    // ArgAnd variants
    s.insert("argandmin");
    s.insert("argandmax");

    // Array variants
    s.insert("grouparraylast");
    s.insert("grouparraysorted");
    s.insert("grouparrayintersect");
    s.insert("timeseriesgrouparray");

    // Matrix functions
    s.insert("corrmatrix");
    s.insert("covarpopmatrix");
    s.insert("covarsampmatrix");

    // Stable variants (numerically stable algorithms)
    s.insert("corrstable");
    s.insert("varpopstable");
    s.insert("varsampstable");
    s.insert("stddevpopstable");
    s.insert("stddevsampstable");
    s.insert("covarpopstable");
    s.insert("covarsampstable");

    // Delta/rate functions
    s.insert("deltasumtimestamp");
    s.insert("deltasum");

    // Merge functions (for combining partial aggregation states)
    s.insert("summerge");
    s.insert("countmerge");
    s.insert("avgmerge");
    s.insert("uniqmerge");

    // Time series functions
    s.insert("timeseriesdeltaagrid");
    s.insert("timeseriesinstantdeltatogrid");
    s.insert("timeseriesinstantratetogrid");
    s.insert("timeserieslasttwosamples");
    s.insert("timeseriesratetogrid");
    s.insert("timeseriesresampletoGridwithstaleness");
    s.insert("timeseriesderivtogrid");
    s.insert("timeseriespredictlineartogrid");
    s.insert("timeserieschangestogrid");
    s.insert("timeseriesresetstogrid");

    s
});

/// Check if a function name (without ch. prefix) is a known ClickHouse aggregate.
/// Consulted by the ClickHouse [`PassthroughPolicy`] to classify `ch.` calls.
///
/// [`PassthroughPolicy`]: crate::sql_generator::passthrough::PassthroughPolicy
pub fn is_ch_aggregate_function(fn_name: &str) -> bool {
    CH_AGGREGATE_FUNCTIONS.contains(fn_name.to_lowercase().as_str())
}
/// Map a single Neo4j duration unit + already-rendered value expression to the
/// active dialect's interval constructor. Returns `None` for an unrecognized
/// unit so each caller keeps its own unknown-unit policy (error vs skip).
///
/// ClickHouse uses `toInterval*(n)`; sub-second units fold into
/// `toIntervalSecond(n / scale)` since CH lacks ms/us/ns intervals. Databricks
/// uses `make_dt_interval(days, hours, mins, secs)` / `make_ym_interval(years,
/// months)` — both accept fractional/expression args, so sub-second precision
/// maps onto the fractional `secs` field.
///
/// Limitations (both shared with the consuming `render_interval_arithmetic`):
/// - Spark rejects adding a year-month interval to a day-time interval, so a
///   `duration({months: m, days: d})` that mixes the two families produces SQL
///   that errors at execution on Databricks. Single-family and single-unit
///   durations are the validated, supported cases.
/// - Only single-level interval arithmetic is supported: `x + duration(..)`.
///   Nested forms like `x + duration(..) + duration(..)` are mis-handled on
///   both dialects because the consumer detects the interval operand by
///   substring (`toInterval` / `make_*_interval`) and the inner result string
///   still contains that marker. Pre-existing for ClickHouse; not addressed here.
pub(crate) fn interval_expr_for_unit(
    unit_lower: &str,
    value_sql: &str,
    dialect: crate::sql_generator::SqlDialect,
) -> Option<String> {
    use crate::sql_generator::SqlDialect;
    Some(match dialect {
        SqlDialect::Databricks => match unit_lower {
            "years" | "year" => format!("make_ym_interval({}, 0)", value_sql),
            "months" | "month" => format!("make_ym_interval(0, {})", value_sql),
            "weeks" | "week" => format!("make_dt_interval(7 * ({}), 0, 0, 0)", value_sql),
            "days" | "day" => format!("make_dt_interval({}, 0, 0, 0)", value_sql),
            "hours" | "hour" => format!("make_dt_interval(0, {}, 0, 0)", value_sql),
            "minutes" | "minute" => format!("make_dt_interval(0, 0, {}, 0)", value_sql),
            "seconds" | "second" => format!("make_dt_interval(0, 0, 0, {})", value_sql),
            "milliseconds" | "millisecond" => {
                format!("make_dt_interval(0, 0, 0, {} / 1000.0)", value_sql)
            }
            "microseconds" | "microsecond" => {
                format!("make_dt_interval(0, 0, 0, {} / 1000000.0)", value_sql)
            }
            "nanoseconds" | "nanosecond" => {
                format!("make_dt_interval(0, 0, 0, {} / 1000000000.0)", value_sql)
            }
            _ => return None,
        },
        _ => match unit_lower {
            "years" | "year" => format!("toIntervalYear({})", value_sql),
            "months" | "month" => format!("toIntervalMonth({})", value_sql),
            "weeks" | "week" => format!("toIntervalWeek({})", value_sql),
            "days" | "day" => format!("toIntervalDay({})", value_sql),
            "hours" | "hour" => format!("toIntervalHour({})", value_sql),
            "minutes" | "minute" => format!("toIntervalMinute({})", value_sql),
            "seconds" | "second" => format!("toIntervalSecond({})", value_sql),
            "milliseconds" | "millisecond" => format!("toIntervalSecond({} / 1000.0)", value_sql),
            "microseconds" | "microsecond" => {
                format!("toIntervalSecond({} / 1000000.0)", value_sql)
            }
            "nanoseconds" | "nanosecond" => {
                format!("toIntervalSecond({} / 1000000000.0)", value_sql)
            }
            _ => return None,
        },
    })
}

/// A `duration({...})` component unit (#1068). Canonical: singular/plural
/// spellings map to one unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurationUnit {
    Years,
    Months,
    Weeks,
    Days,
    Hours,
    Minutes,
    Seconds,
    Milliseconds,
    Microseconds,
    Nanoseconds,
}

/// The canonical unit of a `duration({...})` key, `None` for an unknown key.
pub fn duration_unit(key: &str) -> Option<DurationUnit> {
    Some(match key.to_ascii_lowercase().as_str() {
        "year" | "years" => DurationUnit::Years,
        "month" | "months" => DurationUnit::Months,
        "week" | "weeks" => DurationUnit::Weeks,
        "day" | "days" => DurationUnit::Days,
        "hour" | "hours" => DurationUnit::Hours,
        "minute" | "minutes" => DurationUnit::Minutes,
        "second" | "seconds" => DurationUnit::Seconds,
        "millisecond" | "milliseconds" => DurationUnit::Milliseconds,
        "microsecond" | "microseconds" => DurationUnit::Microseconds,
        "nanosecond" | "nanoseconds" => DurationUnit::Nanoseconds,
        _ => return None,
    })
}

impl DurationUnit {
    /// Nanoseconds per unit for the sub-second units; `None` otherwise.
    pub fn sub_second_ns(self) -> Option<i128> {
        match self {
            DurationUnit::Milliseconds => Some(1_000_000),
            DurationUnit::Microseconds => Some(1_000),
            DurationUnit::Nanoseconds => Some(1),
            _ => None,
        }
    }

    pub fn is_sub_second(self) -> bool {
        self.sub_second_ns().is_some()
    }
}

/// `<seconds>[.<fraction>]` for `total_ns` nanoseconds of seconds, trimmed:
/// `1_500_000_000` → `"1.5"`, `1` → `"0.000000001"`, `-500_000_000` → `"-0.5"`.
fn format_seconds_from_ns(total_ns: i128) -> String {
    let sign = if total_ns < 0 { "-" } else { "" };
    let abs = total_ns.unsigned_abs();
    let secs = abs / 1_000_000_000;
    let frac = abs % 1_000_000_000;
    if frac == 0 {
        return format!("{sign}{secs}");
    }
    let frac_text = format!("{frac:09}").trim_end_matches('0').to_string();
    format!("{sign}{secs}.{frac_text}")
}

/// Fold all-literal `duration({...})` components to the ISO-8601 string
/// (#1068): weeks into days, sub-second units into one fractional second.
/// Overflow NORMALIZES (brief point 5: seconds>=60, minutes>=60, hours>=24
/// roll upward) so equal literal spans fold to equal strings; with any
/// negative component no rollup happens (components as written, sub-second
/// still folded into the signed seconds total).
pub fn duration_iso8601_literal(parts: &[(DurationUnit, i128)]) -> String {
    let (mut years, mut months, mut days, mut hours, mut minutes, mut seconds, mut sub_ns) =
        (0i128, 0i128, 0i128, 0i128, 0i128, 0i128, 0i128);
    for &(unit, value) in parts {
        match unit {
            DurationUnit::Years => years += value,
            DurationUnit::Months => months += value,
            DurationUnit::Weeks => days += 7 * value,
            DurationUnit::Days => days += value,
            DurationUnit::Hours => hours += value,
            DurationUnit::Minutes => minutes += value,
            DurationUnit::Seconds => seconds += value,
            u => sub_ns += u.sub_second_ns().unwrap_or(0) * value,
        }
    }
    let seconds_text;
    let time_nonzero;
    if years >= 0
        && months >= 0
        && days >= 0
        && hours >= 0
        && minutes >= 0
        && seconds >= 0
        && sub_ns >= 0
    {
        seconds += sub_ns / 1_000_000_000;
        let frac = sub_ns % 1_000_000_000;
        minutes += seconds / 60;
        seconds %= 60;
        hours += minutes / 60;
        minutes %= 60;
        days += hours / 24;
        hours %= 24;
        seconds_text = format_seconds_from_ns(seconds * 1_000_000_000 + frac);
        time_nonzero = hours > 0 || minutes > 0 || seconds > 0 || frac > 0;
    } else {
        let total_ns = seconds * 1_000_000_000 + sub_ns;
        seconds_text = format_seconds_from_ns(total_ns);
        time_nonzero = hours != 0 || minutes != 0 || total_ns != 0;
    }
    let mut out = String::from("P");
    if years != 0 {
        out += &format!("{years}Y");
    }
    if months != 0 {
        out += &format!("{months}M");
    }
    if days != 0 {
        out += &format!("{days}D");
    }
    if time_nonzero {
        out += "T";
        if hours != 0 {
            out += &format!("{hours}H");
        }
        if minutes != 0 {
            out += &format!("{minutes}M");
        }
        if seconds_text != "0" {
            out += &format!("{seconds_text}S");
        }
    }
    if out == "P" {
        out += "T0S";
    }
    out
}

/// The SQL fragments of an expression `duration({...})` for the dialect's
/// `duration_iso8601` builder (#1068): weeks folded into days (`7 * (..)`),
/// literal sub-second units folded into the seconds fragment. Callers
/// guarantee sub-second entries carry their literal value.
#[derive(Debug, Default)]
pub struct DurationIsoParts {
    pub years: Option<String>,
    pub months: Option<String>,
    pub days: Option<String>,
    pub hours: Option<String>,
    pub minutes: Option<String>,
    pub seconds: Option<String>,
}

/// Assemble [`DurationIsoParts`] from `(unit, literal value, value SQL)`.
pub fn duration_iso_parts(parts: &[(DurationUnit, Option<i128>, String)]) -> DurationIsoParts {
    let join = |terms: Vec<String>| -> Option<String> {
        match terms.len() {
            0 => None,
            1 => terms.into_iter().next(),
            _ => Some(format!("({})", terms.join(" + "))),
        }
    };
    let (mut years, mut months, mut days, mut hours, mut minutes, mut seconds) = (
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    let mut sub_ns: i128 = 0;
    for (unit, lit, sql) in parts {
        match unit {
            DurationUnit::Years => years.push(sql.clone()),
            DurationUnit::Months => months.push(sql.clone()),
            DurationUnit::Weeks => days.push(format!("7 * ({sql})")),
            DurationUnit::Days => days.push(sql.clone()),
            DurationUnit::Hours => hours.push(sql.clone()),
            DurationUnit::Minutes => minutes.push(sql.clone()),
            DurationUnit::Seconds => seconds.push(sql.clone()),
            u => sub_ns += u.sub_second_ns().unwrap_or(0) * lit.unwrap_or(0),
        }
    }
    if sub_ns != 0 {
        seconds.push(format_seconds_from_ns(sub_ns));
    }
    DurationIsoParts {
        years: join(years),
        months: join(months),
        days: join(days),
        hours: join(hours),
        minutes: join(minutes),
        seconds: join(seconds),
    }
}

/// Whether a quoted SQL string literal carries a zone offset (a trailing
/// `Z` or `±hh:mm`): such a `time()`/`localtime()` literal cannot spell
/// through the zone-less `toTime` without silently dropping the offset
/// (#1487). Non-literals (columns, expressions) are not inspected.
fn quoted_literal_has_zone_offset(sql: &str) -> bool {
    let Some(inner) = sql.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) else {
        return false;
    };
    if inner.ends_with(['Z', 'z']) {
        return true;
    }
    let b = inner.as_bytes();
    b.len() >= 6
        && matches!(b[b.len() - 6], b'+' | b'-')
        && b[b.len() - 3] == b':'
        && b[b.len() - 5].is_ascii_digit()
        && b[b.len() - 4].is_ascii_digit()
        && b[b.len() - 2].is_ascii_digit()
        && b[b.len() - 1].is_ascii_digit()
}

/// An integer-literal component value, if the rendered SQL is one.
/// Anything else (a column, a parameter, a float, an expression) is not a
/// literal and skips the range refusal below — column values stay as
/// today (a separate issue, #1629 round 2).
fn literal_int(sql: &str) -> Option<i64> {
    sql.trim().parse().ok()
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
            if leap {
                29
            } else {
                28
            }
        }
        _ => 31,
    }
}

/// Whether literal `year`/`month`/`day` components (the effective values
/// after defaults) are in range (#1629 round 2): month 1..=12 and day
/// valid for the month/year are refused on both dialects; ClickHouse's
/// `makeDate32`/`makeDateTime64` silently clamp a year outside
/// 1900..=2299 (live-verified 25.8 + 26.7), so a literal year there is
/// refused on ClickHouse only. Non-literal components are not judged.
fn literal_ymd_in_range(
    year_sql: &str,
    month_sql: &str,
    day_sql: &str,
    dialect: crate::sql_generator::SqlDialect,
) -> bool {
    use crate::sql_generator::SqlDialect;
    let month = literal_int(month_sql);
    if let Some(m) = month {
        if !(1..=12).contains(&m) {
            return false;
        }
    }
    let year = literal_int(year_sql);
    if !matches!(dialect, SqlDialect::Databricks) {
        if let Some(y) = year {
            if !(1900..=2299).contains(&y) {
                return false;
            }
        }
    }
    if let (Some(y), Some(m), Some(d)) = (year, month, literal_int(day_sql)) {
        if d < 1 || d > days_in_month(y, m) {
            return false;
        }
    }
    true
}

/// Component-map spelling for the temporal constructors (#1487), beside
/// [`interval_expr_for_unit`]: `date({year[, month[, day]]})` spells
/// `makeDate32(y, m, d)` / `make_date(y, m, d)`, and
/// `datetime({…})` / `localdatetime({…})` spell
/// `makeDateTime64(y, m, d, h, mi, s, nanosecond / 1e6, 3)`
/// (a `'UTC'` timezone argument only when `timezone: 'UTC'`) /
/// `make_timestamp(y, m, d, h, mi, s + nanosecond / 1e9)`, with Neo4j's
/// defaults (month = day = 1, time components 0). `entries` are
/// `(key, value_sql)` pairs; `time`/`localtime` take a single
/// `("value", sql)` entry (the string form) or none (the current time).
///
/// `None` — the caller refuses with `unsupported`, never a dialect branch
/// of its own — for: a missing `year`, an unknown component (including
/// `epochseconds`), any `timezone` other than the literal `'UTC'`, a
/// `time({map})`/`localtime({map})` map, a zone-offset string literal,
/// `time`/`localtime` in a dialect with no TIME value (Databricks), and
/// an out-of-range literal component (#1629 round 2: the engines clamp
/// or roll those silently, e.g. month 13 → the 1970 sentinel).
/// `datetime({epochmillis: x})` never reaches here: its identity path
/// takes precedence at the caller.
pub(crate) fn temporal_component_expr(
    fn_lower: &str,
    entries: &[(String, String)],
    dialect: crate::sql_generator::SqlDialect,
) -> Option<String> {
    use crate::sql_generator::SqlDialect;
    let get = |key: &str| {
        entries
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.as_str())
    };
    match fn_lower {
        "date" => {
            if entries
                .iter()
                .any(|(k, _)| !matches!(k.to_ascii_lowercase().as_str(), "year" | "month" | "day"))
            {
                return None;
            }
            let year = get("year")?;
            let month = get("month").unwrap_or("1");
            let day = get("day").unwrap_or("1");
            if !literal_ymd_in_range(year, month, day, dialect) {
                return None;
            }
            Some(match dialect {
                SqlDialect::Databricks => format!("make_date({year}, {month}, {day})"),
                // `makeDate32`, not `makeDate`: the latter clamps 1900 to
                // 1970-01-01; Date32 spans 1900..=2299 exactly (#1629).
                _ => format!("makeDate32({year}, {month}, {day})"),
            })
        }
        "datetime" | "localdatetime" => {
            const COMPONENTS: [&str; 8] = [
                "year",
                "month",
                "day",
                "hour",
                "minute",
                "second",
                "nanosecond",
                "timezone",
            ];
            if entries
                .iter()
                .any(|(k, _)| !COMPONENTS.contains(&k.to_ascii_lowercase().as_str()))
            {
                return None;
            }
            let year = get("year")?;
            let utc = match get("timezone") {
                None => false,
                Some("'UTC'") => true,
                Some(_) => return None,
            };
            let second = get("second").unwrap_or("0");
            let (y, mo, d, h, mi) = (
                year,
                get("month").unwrap_or("1"),
                get("day").unwrap_or("1"),
                get("hour").unwrap_or("0"),
                get("minute").unwrap_or("0"),
            );
            // #1629 round 2: literal out-of-range components refused loud
            // (the engines clamp/roll them silently — hour 25 rolls into
            // the next day, year 1800 clamps to 1900).
            if !literal_ymd_in_range(y, mo, d, dialect) {
                return None;
            }
            let hms_in_range = [
                (literal_int(h), 0..=23),
                (literal_int(mi), 0..=59),
                (literal_int(second), 0..=59),
            ]
            .iter()
            .all(|(v, range)| v.is_none_or(|n| range.contains(&n)));
            if !hms_in_range {
                return None;
            }
            Some(match dialect {
                SqlDialect::Databricks => {
                    let second = match get("nanosecond") {
                        Some(ns) if ns != "0" => format!("{second} + {ns} / 1e9"),
                        _ => second.to_string(),
                    };
                    format!("make_timestamp({y}, {mo}, {d}, {h}, {mi}, {second})")
                }
                // ClickHouse's signature is `(…, second, fraction,
                // precision[, timezone])` at scale 3 — a float `second`
                // truncates and a lone `3` is 3ms of fraction
                // (live-verified 25.8.12/26.7, #1487) — so the fold rides
                // the fraction argument in milliseconds.
                _ => {
                    let fraction = match get("nanosecond") {
                        Some(ns) if ns != "0" => format!("{ns} / 1e6"),
                        _ => "0".to_string(),
                    };
                    if utc {
                        format!(
                            "makeDateTime64({y}, {mo}, {d}, {h}, {mi}, {second}, {fraction}, 3, 'UTC')"
                        )
                    } else {
                        format!(
                            "makeDateTime64({y}, {mo}, {d}, {h}, {mi}, {second}, {fraction}, 3)"
                        )
                    }
                }
            })
        }
        "time" | "localtime" => match dialect {
            // No TIME type: a timestamp spelling would change the type.
            SqlDialect::Databricks => None,
            _ => match entries {
                [] => {
                    Some("formatDateTime(CAST(toTime(now()) AS DateTime), '%H:%i:%S')".to_string())
                }
                [entry] if entry.0.eq_ignore_ascii_case("value") => {
                    if quoted_literal_has_zone_offset(&entry.1) {
                        None
                    } else {
                        // The registry entry's spelling (#1487, #1629 round
                        // 2): `parseDateTime64BestEffortOrNull` keeps a NULL
                        // argument NULL — the CAST/toTime spelling errored
                        // Code 70 on NULL input on both versions. The
                        // formatted String is the exact Neo4j time-of-day
                        // on 25.8 and 26.7 alike.
                        Some(format!(
                            "formatDateTime(parseDateTime64BestEffortOrNull(toString({}), 3), '%H:%i:%S')",
                            entry.1
                        ))
                    }
                }
                _ => None,
            },
        },
        _ => None,
    }
}

/// Check if a function is supported (has a mapping)
pub fn is_function_supported(fn_name: &str) -> bool {
    get_function_mapping(fn_name).is_some()
}

/// Get list of all supported Neo4j functions
pub fn get_supported_functions() -> Vec<&'static str> {
    // This would need to be updated when we add lazy_static iteration
    // For now, return a static list
    vec![
        // DateTime
        "datetime",
        "date",
        "timestamp",
        // String
        "toUpper",
        "toLower",
        "trim",
        "substring",
        "size",
        "split",
        "replace",
        "reverse",
        "left",
        "right",
        // Math
        "abs",
        "ceil",
        "floor",
        "round",
        "sqrt",
        "rand",
        "sign",
        // List
        "head",
        "tail",
        "last",
        "range",
        // Type Conversion
        "toInteger",
        "toFloat",
        "toString",
        "toBoolean",
        // Aggregation
        "collect",
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interval_expr_for_unit_clickhouse_spellings() {
        use crate::sql_generator::SqlDialect::ClickHouse;
        assert_eq!(
            interval_expr_for_unit("days", "5", ClickHouse).unwrap(),
            "toIntervalDay(5)"
        );
        assert_eq!(
            interval_expr_for_unit("month", "1", ClickHouse).unwrap(),
            "toIntervalMonth(1)"
        );
        assert_eq!(
            interval_expr_for_unit("milliseconds", "1500", ClickHouse).unwrap(),
            "toIntervalSecond(1500 / 1000.0)"
        );
        assert!(interval_expr_for_unit("fortnights", "1", ClickHouse).is_none());
    }

    #[test]
    fn interval_expr_for_unit_databricks_spellings() {
        use crate::sql_generator::SqlDialect::Databricks;
        // day-time family -> make_dt_interval(days, hours, mins, secs)
        assert_eq!(
            interval_expr_for_unit("days", "5", Databricks).unwrap(),
            "make_dt_interval(5, 0, 0, 0)"
        );
        assert_eq!(
            interval_expr_for_unit("hours", "2", Databricks).unwrap(),
            "make_dt_interval(0, 2, 0, 0)"
        );
        assert_eq!(
            interval_expr_for_unit("weeks", "2", Databricks).unwrap(),
            "make_dt_interval(7 * (2), 0, 0, 0)"
        );
        assert_eq!(
            interval_expr_for_unit("milliseconds", "1500", Databricks).unwrap(),
            "make_dt_interval(0, 0, 0, 1500 / 1000.0)"
        );
        // year-month family -> make_ym_interval(years, months)
        assert_eq!(
            interval_expr_for_unit("year", "3", Databricks).unwrap(),
            "make_ym_interval(3, 0)"
        );
        assert_eq!(
            interval_expr_for_unit("months", "1", Databricks).unwrap(),
            "make_ym_interval(0, 1)"
        );
        assert!(interval_expr_for_unit("fortnights", "1", Databricks).is_none());
    }

    #[test]
    fn temporal_component_expr_spellings_1487() {
        use crate::sql_generator::SqlDialect::{ClickHouse, Databricks};
        let pairs = |es: &[(&str, &str)]| {
            es.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            temporal_component_expr(
                "date",
                &pairs(&[("year", "2024"), ("month", "3"), ("day", "15")]),
                ClickHouse
            ),
            Some("makeDate32(2024, 3, 15)".to_string())
        );
        assert_eq!(
            temporal_component_expr("date", &pairs(&[("year", "2024")]), Databricks),
            Some("make_date(2024, 1, 1)".to_string())
        );
        assert_eq!(
            temporal_component_expr(
                "datetime",
                &pairs(&[("year", "2024"), ("nanosecond", "500000000")]),
                ClickHouse
            ),
            Some("makeDateTime64(2024, 1, 1, 0, 0, 0, 500000000 / 1e6, 3)".to_string())
        );
        assert_eq!(
            temporal_component_expr(
                "localdatetime",
                &pairs(&[("year", "2024"), ("timezone", "'UTC'")]),
                ClickHouse
            ),
            Some("makeDateTime64(2024, 1, 1, 0, 0, 0, 0, 3, 'UTC')".to_string())
        );
        assert_eq!(
            temporal_component_expr(
                "datetime",
                &pairs(&[("year", "2024"), ("timezone", "'UTC'")]),
                Databricks
            ),
            Some("make_timestamp(2024, 1, 1, 0, 0, 0)".to_string())
        );
        // Refusals: missing year, a non-UTC zone, `epochseconds`, an
        // offset time literal, a time map, and time where it has no type.
        assert!(temporal_component_expr("date", &pairs(&[("month", "3")]), ClickHouse).is_none());
        assert!(temporal_component_expr(
            "datetime",
            &pairs(&[("year", "2024"), ("timezone", "'+01:00'")]),
            ClickHouse
        )
        .is_none());
        assert!(
            temporal_component_expr("datetime", &pairs(&[("epochseconds", "1")]), ClickHouse)
                .is_none()
        );
        assert_eq!(
            temporal_component_expr("time", &pairs(&[("value", "'10:30:00'")]), ClickHouse),
            Some(
                "formatDateTime(parseDateTime64BestEffortOrNull(toString('10:30:00'), 3), '%H:%i:%S')"
                    .to_string(),
            )
        );
        assert!(temporal_component_expr(
            "time",
            &pairs(&[("value", "'10:30:00+01:00'")]),
            ClickHouse
        )
        .is_none());
        assert!(
            temporal_component_expr("time", &pairs(&[("value", "'10:30:00Z'")]), ClickHouse)
                .is_none()
        );
        assert!(temporal_component_expr("time", &pairs(&[("hour", "10")]), ClickHouse).is_none());
        assert!(
            temporal_component_expr("time", &pairs(&[("value", "'10:30:00'")]), Databricks)
                .is_none()
        );
        assert!(temporal_component_expr("localtime", &[], Databricks).is_none());
    }

    #[test]
    fn test_is_function_supported() {
        assert!(is_function_supported("toUpper"));
        assert!(is_function_supported("TOUPPER")); // Case insensitive
        assert!(is_function_supported("abs"));
        assert!(!is_function_supported("unknownFunc"));
    }

    #[test]
    fn test_get_supported_functions() {
        let supported = get_supported_functions();
        assert!(supported.contains(&"toUpper"));
        assert!(supported.contains(&"abs"));
        assert!(supported.contains(&"datetime"));
        assert!(supported.len() >= 20); // Should have 20+ functions
    }

    // ===== ClickHouse Aggregate Function Tests =====

    #[test]
    fn test_is_ch_aggregate_function() {
        // Basic aggregates
        assert!(is_ch_aggregate_function("uniq"));
        assert!(is_ch_aggregate_function("uniqExact"));
        assert!(is_ch_aggregate_function("UNIQ")); // Case insensitive
        assert!(is_ch_aggregate_function("quantile"));
        assert!(is_ch_aggregate_function("topK"));
        assert!(is_ch_aggregate_function("argMax"));
        assert!(is_ch_aggregate_function("groupArray"));
        assert!(is_ch_aggregate_function("windowFunnel"));
        assert!(is_ch_aggregate_function("retention"));
        assert!(is_ch_aggregate_function("simpleLinearRegression"));

        // Not aggregates
        assert!(!is_ch_aggregate_function("cityHash64"));
        assert!(!is_ch_aggregate_function("JSONExtract"));
        assert!(!is_ch_aggregate_function("upper"));
    }

    #[test]
    fn test_ch_aggregate_categories() {
        // Unique counting
        assert!(is_ch_aggregate_function("uniq"));
        assert!(is_ch_aggregate_function("uniqExact"));
        assert!(is_ch_aggregate_function("uniqCombined"));
        assert!(is_ch_aggregate_function("uniqHLL12"));

        // Quantiles
        assert!(is_ch_aggregate_function("quantile"));
        assert!(is_ch_aggregate_function("quantileExact"));
        assert!(is_ch_aggregate_function("quantileTDigest"));
        assert!(is_ch_aggregate_function("median"));

        // Array collection
        assert!(is_ch_aggregate_function("groupArray"));
        assert!(is_ch_aggregate_function("groupUniqArray"));
        assert!(is_ch_aggregate_function("groupArraySample"));

        // Statistics
        assert!(is_ch_aggregate_function("varPop"));
        assert!(is_ch_aggregate_function("stddevSamp"));
        assert!(is_ch_aggregate_function("corr"));

        // Funnel analysis
        assert!(is_ch_aggregate_function("windowFunnel"));
        assert!(is_ch_aggregate_function("retention"));
        assert!(is_ch_aggregate_function("sequenceMatch"));

        // Map aggregates
        assert!(is_ch_aggregate_function("sumMap"));
        assert!(is_ch_aggregate_function("avgMap"));
    }
}
