//! First-value property types for writable embedded tables (#1436).
//!
//! A writable table is created before any value arrives, so a property
//! with no declared `property_types` entry starts as a placeholder
//! `Nullable(String)` column (`data_loader.rs`). The first non-NULL
//! value written to such a column sets its type: the column is altered
//! to that type before the write, and the choice is recorded in a
//! sidecar registry table (`_cg_property_types`, one per database) so
//! it survives reopening the same `session_dir`. Until a value sets
//! it, the property reads as NULL (the placeholder holds no value, or
//! NULLs only, because no real value was ever written to it).
//!
//! Categories (a write of another category is a type-mismatch error
//! and nothing is written; the whole write is validated before any
//! `ALTER` or `INSERT` runs):
//!
//! | value kind              | category | column type on first set |
//! |-------------------------|----------|--------------------------|
//! | integer                 | integer  | `Int64`                  |
//! | float                   | float    | `Float64`                |
//! | boolean                 | boolean  | `UInt8`                  |
//! | string (and UUID text)  | string   | `String`                 |
//! | date                    | temporal | `Date32`                 |
//! | datetime / timestamp    | temporal | `DateTime64(3)`          |
//!
//! Strict matching, with one widening (#1665): an integer into a
//! float-set column widens and is allowed, but a float into an
//! int-set column is a mismatch, as is a string into a date-set
//! column. Bool is distinct from integer both ways. Date and
//! datetime share the temporal category, so each accepts the other
//! (ClickHouse casts).
//!
//! A `CREATE … SELECT`'s values are typed by ClickHouse itself
//! (`DESCRIBE TABLE (<select>)`, #1681), never by reading rows back:
//! [`describe_category`] maps each described type (nullability
//! ignored, `Decimal` is float, `Variant`/`Array`/... unknown and
//! refused, but for a list into an undeclared column, which is its text as
//! a literal list is), and [`setting_ch_type`] spells the type an undeclared
//! column takes — including a DESCRIBE `Bool`'s own `Bool` (a
//! literal `true` still sets `UInt8`, above).
//! The same check serves columns whose type a schema declares
//! (`property_types` / Decision 0.5, gap #1665): a declared column
//! starts out set to its declared type, so a mismatched first write
//! is an error instead of a silent ClickHouse cast.
//!
//! This module is the pure logic and SQL spelling shared by the
//! table-creation seeding (`data_loader.rs`) and every embedded
//! write path (`clickgraph-embedded`): callers classify their values
//! into [`ColumnWrite`]s, this module decides the new column types,
//! and the caller runs the `ALTER`/registry statements before its
//! own `INSERT`/`UPDATE`.

use std::collections::{HashMap, HashSet};

use serde_json::Value as JsonValue;

use crate::graph_catalog::expression_parser::PropertyValue;
use crate::graph_catalog::graph_schema::GraphSchema;
use crate::graph_catalog::schema_types::{map_clickhouse_type, KeyPartType, SchemaType};

use super::source_resolver::escape_sql_string;

/// The sidecar registry table, created in each writable table's
/// database. One row per (table, column): whether its type is set,
/// and if so its category and ClickHouse base type.
pub const REGISTRY_TABLE: &str = "_cg_property_types";

/// The category of a property value; two values of different
/// categories cannot share a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PropertyCategory {
    Integer,
    Float,
    Boolean,
    String,
    Temporal,
    /// Text that spells a date or a datetime ([`text_category`]): a string
    /// everywhere, but one a temporal column takes, as ClickHouse reads it.
    /// Of a value only: a column is never of this category.
    TemporalText,
}

/// The category of a text value: JSON, and a caller with no date type, can
/// only spell a date as text (`"2024-01-02"`), and a date column accepts it.
/// Text that spells no date stays a mismatch there: ClickHouse would store
/// NULL or a wrong date for it.
pub fn text_category(text: &str) -> PropertyCategory {
    use chrono::{DateTime, NaiveDate, NaiveDateTime};
    let datetime = |f| NaiveDateTime::parse_from_str(text, f).is_ok();
    match NaiveDate::parse_from_str(text, "%Y-%m-%d").is_ok()
        || datetime("%Y-%m-%d %H:%M:%S%.f")
        || datetime("%Y-%m-%dT%H:%M:%S%.f")
        || DateTime::parse_from_rfc3339(text).is_ok()
    {
        true => PropertyCategory::TemporalText,
        false => PropertyCategory::String,
    }
}

impl PropertyCategory {
    pub fn as_str(&self) -> &'static str {
        match self {
            PropertyCategory::Integer => "integer",
            PropertyCategory::Float => "float",
            PropertyCategory::Boolean => "boolean",
            PropertyCategory::String => "string",
            PropertyCategory::Temporal => "temporal",
            PropertyCategory::TemporalText => "string",
        }
    }

    pub fn from_name(s: &str) -> Option<Self> {
        match s {
            "integer" => Some(PropertyCategory::Integer),
            "float" => Some(PropertyCategory::Float),
            "boolean" => Some(PropertyCategory::Boolean),
            "string" => Some(PropertyCategory::String),
            "temporal" => Some(PropertyCategory::Temporal),
            _ => None,
        }
    }

    /// A declared schema type's category. `Uuid` values arrive as
    /// text, so UUID shares the string category (a declared UUID
    /// column keeps its `UUID` physical type).
    pub fn from_schema_type(t: SchemaType) -> Self {
        match t {
            SchemaType::Integer => PropertyCategory::Integer,
            SchemaType::Float => PropertyCategory::Float,
            SchemaType::Boolean => PropertyCategory::Boolean,
            SchemaType::String | SchemaType::Uuid => PropertyCategory::String,
            SchemaType::Date | SchemaType::DateTime => PropertyCategory::Temporal,
        }
    }

    /// The category of a ClickHouse column type as discovered.
    pub fn from_clickhouse_type(t: &str) -> Self {
        PropertyCategory::from_schema_type(map_clickhouse_type(t))
    }
}

/// Whether a column's type has been set (by declaration, by an
/// earlier first value, or because the table already existed), or is
/// still the unset placeholder a fresh table starts with. A set
/// `String` column and an unset placeholder are different states and
/// read back differently after a reopen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnTypeState {
    Unset,
    Set {
        category: PropertyCategory,
        /// ClickHouse base type, no `Nullable(..)` wrapper.
        ch_type: String,
    },
}

impl ColumnTypeState {
    pub fn set(category: PropertyCategory, ch_type: impl Into<String>) -> Self {
        ColumnTypeState::Set {
            category,
            ch_type: ch_type.into(),
        }
    }

    pub fn category(&self) -> Option<PropertyCategory> {
        match self {
            ColumnTypeState::Unset => None,
            ColumnTypeState::Set { category, .. } => Some(*category),
        }
    }
}

/// `(database, table, column)` -> state.
pub type RegistryKey = (String, String, String);
pub type TypeRegistry = HashMap<RegistryKey, ColumnTypeState>;

/// One value about to be written to one column, classified by the
/// caller. `category: None` means the value sets nothing and
/// mismatches nothing: NULL, or a value whose kind the caller cannot
/// classify statically (a column reference, a function call) —
/// ClickHouse then handles it as it did before this registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnWrite {
    pub database: String,
    pub table: String,
    pub column: String,
    pub category: Option<PropertyCategory>,
    /// Base ClickHouse type this value would set an unset column to.
    pub ch_type: Option<String>,
}

impl ColumnWrite {
    pub fn typed(
        database: impl Into<String>,
        table: impl Into<String>,
        column: impl Into<String>,
        category: PropertyCategory,
        ch_type: impl Into<String>,
    ) -> Self {
        ColumnWrite {
            database: database.into(),
            table: table.into(),
            column: column.into(),
            category: Some(category),
            ch_type: Some(ch_type.into()),
        }
    }

    pub fn unclassified(
        database: impl Into<String>,
        table: impl Into<String>,
        column: impl Into<String>,
    ) -> Self {
        ColumnWrite {
            database: database.into(),
            table: table.into(),
            column: column.into(),
            category: None,
            ch_type: None,
        }
    }
}

/// A column an unset placeholder must be altered to before the write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewColumnType {
    pub database: String,
    pub table: String,
    pub column: String,
    pub category: PropertyCategory,
    pub ch_type: String,
}

/// The declared state of every property column of `schema` (from
/// `property_types`), keyed by (database, table, column). ID and
/// foreign-key columns are not properties and are excluded.
pub fn declared_states(schema: &GraphSchema) -> TypeRegistry {
    let mut out = TypeRegistry::new();
    let mut declare = |database: &str,
                       table: &str,
                       mappings: &HashMap<String, PropertyValue>,
                       types: &HashMap<String, SchemaType>,
                       skip: &HashSet<&str>| {
        for (cypher_name, prop_val) in mappings {
            let PropertyValue::Column(col) = prop_val else {
                continue;
            };
            if skip.contains(col.as_str()) {
                continue;
            }
            if let Some(t) = types.get(cypher_name) {
                out.insert(
                    (database.to_string(), table.to_string(), col.clone()),
                    ColumnTypeState::set(
                        PropertyCategory::from_schema_type(*t),
                        t.to_clickhouse_type(),
                    ),
                );
            }
        }
    };
    for node in schema.all_node_schemas().values() {
        if node.source.is_some() {
            continue;
        }
        let skip: HashSet<&str> = node.node_id.id.columns().into_iter().collect();
        declare(
            &node.database,
            &node.table_name,
            &node.property_mappings,
            &node.property_types,
            &skip,
        );
    }
    for rel in schema.get_relationships_schemas().values() {
        if rel.source.is_some() {
            continue;
        }
        let mut skip: HashSet<&str> = HashSet::new();
        skip.extend(rel.from_id.columns());
        skip.extend(rel.to_id.columns());
        declare(
            &rel.database,
            &rel.table_name,
            &rel.property_mappings,
            &rel.property_types,
            &skip,
        );
    }
    out
}

/// The `(database, table, column)` keys that are ID or foreign-key
/// columns, which a write must not retype.
pub fn id_columns(schema: &GraphSchema) -> HashSet<RegistryKey> {
    let mut out = HashSet::new();
    for node in schema.all_node_schemas().values() {
        for col in node.node_id.id.columns() {
            out.insert((
                node.database.clone(),
                node.table_name.clone(),
                col.to_string(),
            ));
        }
    }
    for rel in schema.get_relationships_schemas().values() {
        for col in rel.from_id.columns().into_iter().chain(rel.to_id.columns()) {
            out.insert((
                rel.database.clone(),
                rel.table_name.clone(),
                col.to_string(),
            ));
        }
    }
    out
}

/// Validate a whole write against the registry (falling back to the
/// declared states, then to unset) and plan the column types it
/// sets. Writes apply in order: the first classified value to an
/// unset column sets it for the rest of the write. Any mismatch is
/// an error; the caller must then run nothing (no `ALTER`, no
/// registry row, no `INSERT`).
pub fn plan_writes(
    registry: &TypeRegistry,
    declared: &TypeRegistry,
    writes: &[ColumnWrite],
) -> Result<Vec<NewColumnType>, String> {
    let mut overlay: HashMap<RegistryKey, ColumnTypeState> = HashMap::new();
    let mut new_types: Vec<NewColumnType> = Vec::new();
    for write in writes {
        let Some(category) = write.category else {
            continue;
        };
        let key = (
            write.database.clone(),
            write.table.clone(),
            write.column.clone(),
        );
        let state = overlay
            .get(&key)
            .cloned()
            .or_else(|| registry.get(&key).cloned())
            .or_else(|| declared.get(&key).cloned())
            .unwrap_or(ColumnTypeState::Unset);
        // Text that spells a date is the date to a temporal column, and a
        // string to any other.
        let category = match (category, state.category()) {
            (PropertyCategory::TemporalText, Some(PropertyCategory::Temporal)) => continue,
            (PropertyCategory::TemporalText, _) => PropertyCategory::String,
            (category, _) => category,
        };
        match state {
            ColumnTypeState::Unset => {
                let ch_type = write
                    .ch_type
                    .clone()
                    .unwrap_or_else(|| "String".to_string());
                new_types.push(NewColumnType {
                    database: write.database.clone(),
                    table: write.table.clone(),
                    column: write.column.clone(),
                    category,
                    ch_type: ch_type.clone(),
                });
                overlay.insert(key, ColumnTypeState::set(category, ch_type));
            }
            ColumnTypeState::Set {
                category: have,
                ch_type,
            } => {
                // #1665 widening: an integer into a float column is
                // allowed; every other category change is a mismatch.
                let widens =
                    have == PropertyCategory::Float && category == PropertyCategory::Integer;
                if have != category && !widens {
                    return Err(format!(
                        "property type mismatch: `{}`.`{}`.`{}` is {} ({}) but the write \
                         has {}: nothing was written",
                        write.database,
                        write.table,
                        write.column,
                        have.as_str(),
                        ch_type,
                        category.as_str(),
                    ));
                }
            }
        }
    }
    Ok(new_types)
}

/// The base type of a discovered column type: wrapper types removed
/// (`Nullable(Int64)` -> `Int64`, `LowCardinality(String)` -> `String`).
pub fn base_ch_type(ch_type: &str) -> String {
    KeyPartType::parse(ch_type).raw
}

/// What a `DESCRIBE TABLE (<select>)` type name (#1681) decides for
/// one written column: nothing (a bare NULL: `Nullable(Nothing)`),
/// a category with its faithful base type, or unknown — a type no
/// scalar property column holds (`Variant`, `Array`, `Map`, ...),
/// which a typed target refuses loudly and an undeclared target
/// refuses once the select is known non-empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DescribeCategory {
    /// Always NULL: allowed anywhere, sets nothing.
    Null,
    /// A scalar category and its base ClickHouse type (wrappers
    /// removed, parameters kept: `Decimal(10, 2)`, `DateTime64(3)`).
    Typed(PropertyCategory, String),
    /// No scalar category: refused into a typed target, and into an
    /// undeclared one when the select finds rows.
    Unknown,
}

/// A `DESCRIBE`/`toTypeName` type name as a [`DescribeCategory`].
/// Nullability is ignored for the category (`Nullable(Bool)` is
/// boolean). `Decimal` is float (as [`PropertyCategory::from_clickhouse_type`]
/// already maps it); `Enum`/`UUID`/`FixedString` are string text.
pub fn describe_category(ch_type: &str) -> DescribeCategory {
    let base = base_ch_type(ch_type);
    let lower = base.to_lowercase();
    if lower == "nothing" || lower == "null" {
        return DescribeCategory::Null;
    }
    let typed = |category| DescribeCategory::Typed(category, base.clone());
    if matches!(
        lower.as_str(),
        "int8"
            | "int16"
            | "int32"
            | "int64"
            | "int128"
            | "int256"
            | "uint8"
            | "uint16"
            | "uint32"
            | "uint64"
            | "uint128"
            | "uint256"
    ) {
        typed(PropertyCategory::Integer)
    } else if lower.starts_with("float") || lower.starts_with("decimal") || lower == "bfloat16" {
        typed(PropertyCategory::Float)
    } else if lower == "bool" {
        typed(PropertyCategory::Boolean)
    } else if lower == "string"
        || lower.starts_with("fixedstring")
        || lower.starts_with("enum8")
        || lower.starts_with("enum16")
        || lower == "uuid"
    {
        typed(PropertyCategory::String)
    } else if lower == "date"
        || lower == "date32"
        || lower == "datetime"
        || lower.starts_with("datetime64(")
    {
        typed(PropertyCategory::Temporal)
    } else {
        DescribeCategory::Unknown
    }
}

/// The ClickHouse type an UNDECLARED column is altered to for a
/// first value of `category` with DESCRIBE base type `base`:
/// the canonical first-value spellings a literal write sets
/// (small integers widen to `Int64`, `Float32`/`BFloat16` to
/// `Float64`, text spellings to `String`), with wider-than-64-bit,
/// decimal, `Bool` and temporal spellings standing as described.
pub fn setting_ch_type(category: PropertyCategory, base: &str) -> String {
    let lower = base.to_lowercase();
    match category {
        PropertyCategory::Integer => {
            if matches!(
                lower.as_str(),
                "uint64" | "int128" | "uint128" | "int256" | "uint256"
            ) {
                base.to_string()
            } else {
                "Int64".to_string()
            }
        }
        PropertyCategory::Float => {
            if lower.starts_with("decimal") || lower == "float64" {
                base.to_string()
            } else {
                "Float64".to_string()
            }
        }
        PropertyCategory::Boolean => {
            if lower == "bool" {
                "Bool".to_string()
            } else {
                base.to_string()
            }
        }
        PropertyCategory::String | PropertyCategory::TemporalText => {
            if lower.starts_with("fixedstring")
                || lower.starts_with("enum8")
                || lower.starts_with("enum16")
                || lower == "uuid"
            {
                "String".to_string()
            } else {
                base.to_string()
            }
        }
        PropertyCategory::Temporal => base.to_string(),
    }
}

/// The registry rows a table needs when it is (re)created: a table
/// this code just created starts declared columns set and the rest
/// unset; a table that already existed keeps its columns, recorded
/// set to their current types. Columns already in the registry keep
/// their recorded state.
pub fn seed_plan(
    existed_before: bool,
    property_columns: &[String],
    declared: &[(String, SchemaType)],
    actual_columns: &[(String, String)],
    already_registered: &HashSet<String>,
) -> Vec<(String, ColumnTypeState)> {
    let mut rows = Vec::new();
    for column in property_columns {
        if already_registered.contains(column) {
            continue;
        }
        if existed_before {
            if let Some((_, actual)) = actual_columns.iter().find(|(n, _)| n == column) {
                rows.push((
                    column.clone(),
                    ColumnTypeState::set(
                        PropertyCategory::from_clickhouse_type(actual),
                        base_ch_type(actual),
                    ),
                ));
            }
        } else if let Some((_, t)) = declared.iter().find(|(c, _)| c == column) {
            rows.push((
                column.clone(),
                ColumnTypeState::set(
                    PropertyCategory::from_schema_type(*t),
                    t.to_clickhouse_type(),
                ),
            ));
        } else {
            rows.push((column.clone(), ColumnTypeState::Unset));
        }
    }
    rows
}

/// Create the registry table in `database` if it is not there.
pub fn registry_ddl(database: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS `{}`.`{}` (table_name String, column_name String, \
         state String, category String, ch_type String, \
         _version UInt64 DEFAULT now64()) \
         ENGINE = ReplacingMergeTree(_version) \
         ORDER BY (table_name, column_name) \
         SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1",
        database, REGISTRY_TABLE
    )
}

/// Read the registry rows of `tables` (in `database`).
pub fn registry_select_sql(database: &str, tables: &[String]) -> String {
    let mut tables: Vec<&str> = tables.iter().map(String::as_str).collect();
    tables.sort_unstable();
    tables.dedup();
    let list = tables
        .iter()
        .map(|t| format!("'{}'", escape_sql_string(t)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT table_name, column_name, state, category, ch_type \
         FROM `{}`.`{}` WHERE table_name IN ({})",
        database, REGISTRY_TABLE, list
    )
}

/// The registry rows of one `registry_select_sql` read.
pub fn rows_to_registry(database: &str, rows: &[JsonValue]) -> TypeRegistry {
    let mut out = TypeRegistry::new();
    let text = |row: &JsonValue, key: &str| -> String {
        row.get(key)
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string()
    };
    for row in rows {
        let table = text(row, "table_name");
        let column = text(row, "column_name");
        if table.is_empty() || column.is_empty() {
            continue;
        }
        let state = match text(row, "state").as_str() {
            "unset" => ColumnTypeState::Unset,
            "set" => {
                let category = PropertyCategory::from_name(&text(row, "category"))
                    .unwrap_or(PropertyCategory::String);
                let ch_type = text(row, "ch_type");
                ColumnTypeState::set(
                    category,
                    if ch_type.is_empty() {
                        "String".to_string()
                    } else {
                        ch_type
                    },
                )
            }
            _ => continue,
        };
        out.insert((database.to_string(), table, column), state);
    }
    out
}

/// Record a column's state (after deleting its previous row).
pub fn registry_insert_sql(
    database: &str,
    table: &str,
    column: &str,
    state: &ColumnTypeState,
) -> String {
    let (state_name, category, ch_type) = match state {
        ColumnTypeState::Unset => ("unset", "", ""),
        ColumnTypeState::Set { category, ch_type } => ("set", category.as_str(), ch_type.as_str()),
    };
    format!(
        "INSERT INTO `{}`.`{}` (table_name, column_name, state, category, ch_type) \
         VALUES ('{}', '{}', '{}', '{}', '{}')",
        database,
        REGISTRY_TABLE,
        escape_sql_string(table),
        escape_sql_string(column),
        state_name,
        category,
        escape_sql_string(ch_type),
    )
}

/// Forget a column's recorded state (its replacement row follows).
pub fn registry_delete_sql(database: &str, table: &str, column: &str) -> String {
    format!(
        "DELETE FROM `{}`.`{}` WHERE table_name = '{}' AND column_name = '{}'",
        database,
        REGISTRY_TABLE,
        escape_sql_string(table),
        escape_sql_string(column),
    )
}

/// Alter a placeholder column to its first value's type.
pub fn alter_modify_sql(database: &str, table: &str, column: &str, ch_type: &str) -> String {
    format!(
        "ALTER TABLE `{}`.`{}` MODIFY COLUMN `{}` Nullable({})",
        database, table, column, ch_type
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph_catalog::config::GraphSchemaConfig;

    fn write(db: &str, col: &str, cat: (PropertyCategory, &str)) -> ColumnWrite {
        ColumnWrite::typed(db, "persons", col, cat.0, cat.1)
    }

    const INT: (PropertyCategory, &str) = (PropertyCategory::Integer, "Int64");
    const FLOAT: (PropertyCategory, &str) = (PropertyCategory::Float, "Float64");
    const BOOL: (PropertyCategory, &str) = (PropertyCategory::Boolean, "UInt8");
    const STR: (PropertyCategory, &str) = (PropertyCategory::String, "String");
    const DATE: (PropertyCategory, &str) = (PropertyCategory::Temporal, "Date32");
    const DATETIME: (PropertyCategory, &str) = (PropertyCategory::Temporal, "DateTime64(3)");

    fn registry_with(col: &str, state: ColumnTypeState) -> TypeRegistry {
        HashMap::from([(
            ("db".to_string(), "persons".to_string(), col.to_string()),
            state,
        )])
    }

    /// The category table, pinned: every schema type and every
    /// first-set value kind maps as the module docs say.
    #[test]
    fn category_table_is_pinned() {
        for (t, want) in [
            (SchemaType::Integer, PropertyCategory::Integer),
            (SchemaType::Float, PropertyCategory::Float),
            (SchemaType::Boolean, PropertyCategory::Boolean),
            (SchemaType::String, PropertyCategory::String),
            (SchemaType::Uuid, PropertyCategory::String),
            (SchemaType::Date, PropertyCategory::Temporal),
            (SchemaType::DateTime, PropertyCategory::Temporal),
        ] {
            assert_eq!(PropertyCategory::from_schema_type(t), want, "{t:?}");
        }
        for (ch, want) in [
            ("Int64", PropertyCategory::Integer),
            ("Nullable(UInt64)", PropertyCategory::Integer),
            ("Float64", PropertyCategory::Float),
            ("Decimal(10,2)", PropertyCategory::Float),
            ("UInt8", PropertyCategory::Integer),
            ("String", PropertyCategory::String),
            ("FixedString(4)", PropertyCategory::String),
            ("Date32", PropertyCategory::Temporal),
            ("DateTime64(3)", PropertyCategory::Temporal),
        ] {
            assert_eq!(PropertyCategory::from_clickhouse_type(ch), want, "{ch}");
        }
        // Bool is its own ClickHouse type, distinct from UInt8.
        assert_eq!(
            PropertyCategory::from_clickhouse_type("Bool"),
            PropertyCategory::Boolean
        );
    }

    /// #1681 review: a `DESCRIBE TABLE (<select>)` type name as a
    /// category. `Nullable(X)` is `X` (nullability ignored);
    /// `Nullable(Nothing)` (a bare NULL) decides nothing; `Variant` /
    /// `Array` / `Map` / `Tuple` / `Dynamic` and everything else no
    /// scalar property column holds is unknown (refused).
    #[test]
    fn describe_type_categories_are_pinned() {
        use DescribeCategory::*;
        for (ch, want) in [
            (
                "Float64",
                Typed(PropertyCategory::Float, "Float64".to_string()),
            ),
            (
                "Nullable(Float64)",
                Typed(PropertyCategory::Float, "Float64".to_string()),
            ),
            (
                "String",
                Typed(PropertyCategory::String, "String".to_string()),
            ),
            (
                "Nullable(String)",
                Typed(PropertyCategory::String, "String".to_string()),
            ),
            (
                "FixedString(8)",
                Typed(PropertyCategory::String, "FixedString(8)".to_string()),
            ),
            ("UUID", Typed(PropertyCategory::String, "UUID".to_string())),
            (
                "Enum8('a' = 1, 'b' = 2)",
                Typed(
                    PropertyCategory::String,
                    "Enum8('a' = 1, 'b' = 2)".to_string(),
                ),
            ),
            (
                "LowCardinality(String)",
                Typed(PropertyCategory::String, "String".to_string()),
            ),
            (
                "Nullable(LowCardinality(String))",
                Typed(PropertyCategory::String, "String".to_string()),
            ),
            (
                "UInt8",
                Typed(PropertyCategory::Integer, "UInt8".to_string()),
            ),
            (
                "Nullable(UInt8)",
                Typed(PropertyCategory::Integer, "UInt8".to_string()),
            ),
            (
                "Int64",
                Typed(PropertyCategory::Integer, "Int64".to_string()),
            ),
            (
                "UInt64",
                Typed(PropertyCategory::Integer, "UInt64".to_string()),
            ),
            ("Bool", Typed(PropertyCategory::Boolean, "Bool".to_string())),
            (
                "Nullable(Bool)",
                Typed(PropertyCategory::Boolean, "Bool".to_string()),
            ),
            (
                "Date",
                Typed(PropertyCategory::Temporal, "Date".to_string()),
            ),
            (
                "Date32",
                Typed(PropertyCategory::Temporal, "Date32".to_string()),
            ),
            (
                "DateTime",
                Typed(PropertyCategory::Temporal, "DateTime".to_string()),
            ),
            (
                "DateTime64(3)",
                Typed(PropertyCategory::Temporal, "DateTime64(3)".to_string()),
            ),
            (
                "Nullable(DateTime64(3))",
                Typed(PropertyCategory::Temporal, "DateTime64(3)".to_string()),
            ),
            (
                "Decimal(10, 2)",
                Typed(PropertyCategory::Float, "Decimal(10, 2)".to_string()),
            ),
            (
                "Decimal32(4)",
                Typed(PropertyCategory::Float, "Decimal32(4)".to_string()),
            ),
            (
                "Float32",
                Typed(PropertyCategory::Float, "Float32".to_string()),
            ),
            (
                "BFloat16",
                Typed(PropertyCategory::Float, "BFloat16".to_string()),
            ),
            ("Nullable(Nothing)", Null),
            ("Nothing", Null),
            ("Variant(String, UInt8)", Unknown),
            ("Nullable(Variant(String, UInt8))", Unknown),
            ("Array(String)", Unknown),
            ("Map(String, Int64)", Unknown),
            ("Tuple(Int64, String)", Unknown),
            ("Dynamic", Unknown),
            ("IPv4", Unknown),
            ("IntervalDay", Unknown),
        ] {
            assert_eq!(describe_category(ch), want, "{ch}");
        }
    }

    /// The ClickHouse type an undeclared column is altered to for a
    /// DESCRIBE-typed first value: small integers widen to `Int64`
    /// (as a literal integer sets), `Float32`/`BFloat16` to `Float64`,
    /// text spellings (`FixedString`, `Enum`, `UUID`) to `String`;
    /// 64-bit-plus-wide, decimal, bool and temporal spellings stand.
    #[test]
    fn setting_ch_type_widens_and_normalizes() {
        use PropertyCategory::*;
        for (cat, base, want) in [
            (Integer, "UInt8", "Int64"),
            (Integer, "Int16", "Int64"),
            (Integer, "UInt32", "Int64"),
            (Integer, "Int64", "Int64"),
            (Integer, "UInt64", "UInt64"),
            (Integer, "Int128", "Int128"),
            (Float, "Float32", "Float64"),
            (Float, "BFloat16", "Float64"),
            (Float, "Float64", "Float64"),
            (Float, "Decimal(10, 2)", "Decimal(10, 2)"),
            (Boolean, "Bool", "Bool"),
            (String, "String", "String"),
            (String, "FixedString(8)", "String"),
            (String, "Enum8('a' = 1)", "String"),
            (String, "UUID", "String"),
            (Temporal, "Date32", "Date32"),
            (Temporal, "DateTime64(3)", "DateTime64(3)"),
        ] {
            assert_eq!(setting_ch_type(cat, base), want, "{cat:?} {base}");
        }
    }

    #[test]
    fn first_value_sets_an_unset_column_and_null_does_not() {
        let unset = registry_with("age", ColumnTypeState::Unset);
        let plan = plan_writes(&unset, &TypeRegistry::new(), &[write("db", "age", INT)]).unwrap();
        assert_eq!(plan.len(), 1);
        assert_eq!(plan[0].ch_type, "Int64");
        assert_eq!(plan[0].category, PropertyCategory::Integer);

        // NULL (unclassified) first: nothing is set; the next real
        // value in the same write still sets it.
        let null_first = vec![
            ColumnWrite::unclassified("db", "persons", "age"),
            write("db", "age", INT),
        ];
        let plan = plan_writes(&unset, &TypeRegistry::new(), &null_first).unwrap();
        assert_eq!(plan.len(), 1);
        let only_null = vec![ColumnWrite::unclassified("db", "persons", "age")];
        assert!(plan_writes(&unset, &TypeRegistry::new(), &only_null)
            .unwrap()
            .is_empty());
        // No registry row at all (seeding never ran): also unset.
        assert_eq!(
            plan_writes(
                &TypeRegistry::new(),
                &TypeRegistry::new(),
                &[write("db", "age", INT)]
            )
            .unwrap()
            .len(),
            1
        );
    }

    #[test]
    fn a_later_value_of_another_category_is_an_error() {
        let set_int = registry_with(
            "age",
            ColumnTypeState::set(PropertyCategory::Integer, "Int64"),
        );
        // Strict except widening (#1665): float into an int-set
        // column is a mismatch; an integer into a float-set column
        // widens and is allowed.
        let err =
            plan_writes(&set_int, &TypeRegistry::new(), &[write("db", "age", FLOAT)]).unwrap_err();
        assert!(err.contains("type mismatch"), "{err}");
        assert!(err.contains("nothing was written"), "{err}");
        let set_float = registry_with(
            "score",
            ColumnTypeState::set(PropertyCategory::Float, "Float64"),
        );
        assert!(plan_writes(
            &set_float,
            &TypeRegistry::new(),
            &[write("db", "score", INT)]
        )
        .is_ok());
        // Bool is distinct from int both ways (#1665).
        let set_bool = registry_with(
            "flag",
            ColumnTypeState::set(PropertyCategory::Boolean, "UInt8"),
        );
        assert!(plan_writes(&set_bool, &TypeRegistry::new(), &[write("db", "flag", INT)]).is_err());
        assert!(plan_writes(&set_int, &TypeRegistry::new(), &[write("db", "age", BOOL)]).is_err());
        // Within one write: int then string errors (the whole write
        // is validated before anything runs).
        let unset = registry_with("age", ColumnTypeState::Unset);
        assert!(plan_writes(
            &unset,
            &TypeRegistry::new(),
            &[write("db", "age", INT), write("db", "age", STR)]
        )
        .is_err());
        // Same category always passes.
        assert!(plan_writes(&set_int, &TypeRegistry::new(), &[write("db", "age", INT)]).is_ok());
        assert!(plan_writes(
            &set_int,
            &TypeRegistry::new(),
            &[write("db", "age", INT), write("db", "age", INT)]
        )
        .is_ok());
    }

    #[test]
    fn text_that_spells_a_date_is_accepted_by_a_date_column_only() {
        for text in [
            "2024-01-02",
            "2024-01-02 10:00:00",
            "2024-01-02T10:00:00.5Z",
        ] {
            assert_eq!(
                text_category(text),
                PropertyCategory::TemporalText,
                "{text}"
            );
        }
        for text in ["", "x", "2024-13-02", "2024", "10:00:00"] {
            assert_eq!(text_category(text), PropertyCategory::String, "{text}");
        }
        let date = (PropertyCategory::TemporalText, "String");
        let born = registry_with(
            "born",
            ColumnTypeState::set(PropertyCategory::Temporal, "Date32"),
        );
        let none = TypeRegistry::new();
        assert_eq!(
            plan_writes(&born, &none, &[write("db", "born", date)]),
            Ok(vec![])
        );
        assert!(plan_writes(&born, &none, &[write("db", "born", STR)]).is_err());
        let age = registry_with(
            "age",
            ColumnTypeState::set(PropertyCategory::Integer, "Int64"),
        );
        assert!(plan_writes(&age, &none, &[write("db", "age", date)]).is_err());
        // It sets an unset column to text, as any string does.
        let set = plan_writes(&none, &none, &[write("db", "born", date)]).unwrap();
        assert_eq!(
            (set[0].category, set[0].ch_type.as_str()),
            (PropertyCategory::String, "String")
        );
    }

    #[test]
    fn temporal_date_and_datetime_share_a_category() {
        let set_date = registry_with(
            "joined",
            ColumnTypeState::set(PropertyCategory::Temporal, "Date32"),
        );
        // A datetime into a date-set column: same category, no error.
        assert!(plan_writes(
            &set_date,
            &TypeRegistry::new(),
            &[write("db", "joined", DATETIME)]
        )
        .is_ok());
        // A string into a temporal column is a mismatch.
        assert!(plan_writes(
            &set_date,
            &TypeRegistry::new(),
            &[write("db", "joined", STR)]
        )
        .is_err());
        // First value datetime sets DateTime64(3); a date then passes.
        let unset = registry_with("joined", ColumnTypeState::Unset);
        let plan = plan_writes(
            &unset,
            &TypeRegistry::new(),
            &[write("db", "joined", DATETIME)],
        )
        .unwrap();
        assert_eq!(plan[0].ch_type, "DateTime64(3)");
        // A date first value sets Date32; a boolean sets UInt8.
        let plan =
            plan_writes(&unset, &TypeRegistry::new(), &[write("db", "joined", DATE)]).unwrap();
        assert_eq!(plan[0].ch_type, "Date32");
        let err = plan_writes(
            &set_date,
            &TypeRegistry::new(),
            &[write("db", "joined", BOOL)],
        )
        .unwrap_err();
        assert!(err.contains("nothing was written"), "{err}");
        // A boolean first value sets UInt8.
        let plan =
            plan_writes(&unset, &TypeRegistry::new(), &[write("db", "joined", BOOL)]).unwrap();
        assert_eq!(plan[0].ch_type, "UInt8");
    }

    #[test]
    fn declared_types_are_set_from_the_start() {
        let declared = registry_with(
            "age",
            ColumnTypeState::set(PropertyCategory::Integer, "Int64"),
        );
        // A matching write needs no ALTER.
        assert!(
            plan_writes(&TypeRegistry::new(), &declared, &[write("db", "age", INT)])
                .unwrap()
                .is_empty()
        );
        // A mismatched write is the same error as a first-set one
        // (#1665, strict Decision 0.5).
        let err =
            plan_writes(&TypeRegistry::new(), &declared, &[write("db", "age", STR)]).unwrap_err();
        assert!(err.contains("is integer (Int64)"), "{err}");
        assert!(err.contains("has string"), "{err}");
    }

    /// A really-String column and a placeholder column look alike in
    /// the table but not in the registry: after a reopen (rows read
    /// back), an integer into the real String column is an error,
    /// into the placeholder it sets the type.
    #[test]
    fn registry_rows_distinguish_set_string_from_unset_after_reopen() {
        let rows = vec![
            serde_json::json!({"table_name": "persons", "column_name": "name",
                               "state": "set", "category": "string", "ch_type": "String"}),
            serde_json::json!({"table_name": "persons", "column_name": "age",
                               "state": "unset", "category": "", "ch_type": ""}),
            serde_json::json!({"table_name": "other", "column_name": "x",
                               "state": "bogus", "category": "integer", "ch_type": "Int64"}),
        ];
        let registry = rows_to_registry("db", &rows);
        assert_eq!(registry.len(), 2, "{registry:?}");
        assert!(plan_writes(&registry, &TypeRegistry::new(), &[write("db", "name", INT)]).is_err());
        let plan =
            plan_writes(&registry, &TypeRegistry::new(), &[write("db", "age", INT)]).unwrap();
        assert_eq!(plan.len(), 1);
        assert_eq!(plan[0].column, "age");
    }

    #[test]
    fn seed_plan_for_new_and_existing_tables() {
        let cols: Vec<String> = ["name", "age", "score"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let declared = vec![("age".to_string(), SchemaType::Integer)];
        // Just created: declared is set, the rest are placeholders.
        let rows = seed_plan(false, &cols, &declared, &[], &HashSet::new());
        assert_eq!(
            rows,
            vec![
                ("name".to_string(), ColumnTypeState::Unset),
                (
                    "age".to_string(),
                    ColumnTypeState::set(PropertyCategory::Integer, "Int64")
                ),
                ("score".to_string(), ColumnTypeState::Unset),
            ]
        );
        // Already existed: columns keep their current types as set —
        // a really-String `name` is set, unlike the placeholder above.
        let actual = vec![
            ("name".to_string(), "Nullable(String)".to_string()),
            ("age".to_string(), "Nullable(Int64)".to_string()),
            ("score".to_string(), "Nullable(Float64)".to_string()),
        ];
        let rows = seed_plan(true, &cols, &declared, &actual, &HashSet::new());
        assert_eq!(
            rows[0],
            (
                "name".to_string(),
                ColumnTypeState::set(PropertyCategory::String, "String")
            )
        );
        assert_eq!(
            rows[2],
            (
                "score".to_string(),
                ColumnTypeState::set(PropertyCategory::Float, "Float64")
            )
        );
        // Already registered: left alone.
        let known: HashSet<String> = ["name".to_string()].into_iter().collect();
        let rows = seed_plan(true, &cols, &declared, &actual, &known);
        assert!(rows.iter().all(|(c, _)| c != "name"), "{rows:?}");
        // A schema column the existing table lacks gets no row.
        let rows = seed_plan(
            true,
            &["missing".to_string()],
            &[],
            &actual,
            &HashSet::new(),
        );
        assert!(rows.is_empty());
    }

    fn schema(yaml: &str) -> GraphSchema {
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        config.to_graph_schema().expect("valid schema")
    }

    #[test]
    fn declared_states_and_id_columns_from_a_schema() {
        let schema = schema(
            r#"
name: t
graph_schema:
  nodes:
    - label: Person
      database: db
      table: persons
      node_id: person_id
      property_mappings:
        person_id: person_id
        name: full_name
        age: age
        joined: joined
      property_types:
        age: integer
        joined: date
  edges:
    - type: KNOWS
      database: db
      table: knows
      from_node: Person
      to_node: Person
      from_id: from_person_id
      to_id: to_person_id
      property_mappings:
        since: since_year
      property_types:
        since: integer
"#,
        );
        let declared = declared_states(&schema);
        assert_eq!(declared.len(), 3, "{declared:?}");
        assert_eq!(
            declared[&("db".into(), "persons".into(), "age".into())],
            ColumnTypeState::set(PropertyCategory::Integer, "Int64")
        );
        assert_eq!(
            declared[&("db".into(), "persons".into(), "joined".into())],
            ColumnTypeState::set(PropertyCategory::Temporal, "Date32")
        );
        assert_eq!(
            declared[&("db".into(), "knows".into(), "since_year".into())],
            ColumnTypeState::set(PropertyCategory::Integer, "Int64")
        );
        // Undeclared `name` has no declared state.
        assert!(!declared.contains_key(&("db".into(), "persons".into(), "full_name".into())));
        let ids = id_columns(&schema);
        assert!(ids.contains(&("db".into(), "persons".into(), "person_id".into())));
        assert!(ids.contains(&("db".into(), "knows".into(), "from_person_id".into())));
        assert!(ids.contains(&("db".into(), "knows".into(), "to_person_id".into())));
        assert!(!ids.contains(&("db".into(), "persons".into(), "age".into())));
    }

    #[test]
    fn registry_sql_spellings() {
        let ddl = registry_ddl("db");
        assert!(
            ddl.starts_with("CREATE TABLE IF NOT EXISTS `db`.`_cg_property_types`"),
            "{ddl}"
        );
        assert!(ddl.contains("ReplacingMergeTree(_version)"), "{ddl}");
        assert!(ddl.contains("enable_block_number_column = 1"), "{ddl}");
        let select =
            registry_select_sql("db", &["persons".into(), "persons".into(), "knows".into()]);
        assert!(
            select.contains("FROM `db`.`_cg_property_types`"),
            "{select}"
        );
        assert!(select.contains("'knows', 'persons'"), "{select}");
        assert_eq!(
            alter_modify_sql("db", "persons", "age", "Int64"),
            "ALTER TABLE `db`.`persons` MODIFY COLUMN `age` Nullable(Int64)"
        );
        let insert = registry_insert_sql(
            "db",
            "per'sons",
            "age",
            &ColumnTypeState::set(PropertyCategory::Integer, "Int64"),
        );
        assert!(
            insert.contains("VALUES ('per\\'sons', 'age', 'set', 'integer', 'Int64')"),
            "{insert}"
        );
        let del = registry_delete_sql("db", "persons", "age");
        assert!(
            del.contains("WHERE table_name = 'persons' AND column_name = 'age'"),
            "{del}"
        );
        assert_eq!(base_ch_type("Nullable(LowCardinality(String))"), "String");
        assert_eq!(base_ch_type("Nullable(DateTime64(3))"), "DateTime64(3)");
        assert_eq!(base_ch_type("Int64"), "Int64");
    }
}
