use super::errors::GraphSchemaError;
use super::expression_parser::{parse_property_value, PropertyValue};
use super::filter_parser::SchemaFilter;
use super::graph_schema::{
    FulltextIndexConfig, GraphSchema, NodeIdSchema, NodeSchema, RelationshipSchema,
    VectorIndexConfig,
};
use super::schema_types::{KeyPartType, SchemaType};
use super::schema_validator::SchemaValidator;
use serde::{Deserialize, Serialize};
use serde_yaml;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use thiserror::Error;

/// Error type for identifier operations
#[derive(Debug, Clone, Error, PartialEq)]
pub enum IdentifierError {
    #[error(
        "Cannot access single column: identifier is composite. Use columns() for safe access."
    )]
    CompositeIdentifier,
}

/// Multi-schema configuration wrapper
/// Supports loading multiple schemas from a single YAML file
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SchemaConfigFile {
    /// Single schema (backward compatible)
    Single(GraphSchemaConfig),
    /// Multiple schemas in one file
    Multi {
        /// Optional default schema name
        #[serde(default)]
        default_schema: Option<String>,
        /// List of schemas
        schemas: Vec<GraphSchemaConfig>,
    },
}

/// Identifier type supporting both single and composite IDs
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum Identifier {
    /// Single column identifier
    Single(String),
    /// Composite identifier (multiple columns)
    Composite(Vec<String>),
}

impl Identifier {
    /// Parse a comma-separated column string into an Identifier.
    ///
    /// - Single column: `"user_id"` → `Identifier::Single("user_id")`
    /// - Composite: `"bank_id, account_number"` → `Identifier::Composite(["bank_id", "account_number"])`
    ///
    /// Empty strings return `Identifier::Single("")` to match historical behavior,
    /// though schemas should always have at least one ID column.
    pub fn from_comma_separated(cols: &str) -> Self {
        let parts: Vec<&str> = cols.split(',').map(|s| s.trim()).collect();
        if parts.len() == 1 {
            Identifier::Single(parts[0].to_string())
        } else {
            Identifier::Composite(parts.iter().map(|s| s.to_string()).collect())
        }
    }

    /// Get all columns in the identifier
    pub fn columns(&self) -> Vec<&str> {
        match self {
            Identifier::Single(col) => vec![col.as_str()],
            Identifier::Composite(cols) => cols.iter().map(|s| s.as_str()).collect(),
        }
    }

    /// Check if this is a composite identifier
    pub fn is_composite(&self) -> bool {
        matches!(self, Identifier::Composite(_))
    }

    /// Get the single column name.
    ///
    /// Returns error if called on composite identifier.
    /// For safe composite handling, use `columns()` or `to_sql_tuple()` instead.
    pub fn as_single(&self) -> Result<&str, IdentifierError> {
        match self {
            Identifier::Single(col) => Ok(col.as_str()),
            Identifier::Composite(_) => Err(IdentifierError::CompositeIdentifier),
        }
    }

    /// Generate SQL tuple expression with alias prefix
    /// For single column: "alias.column"
    /// For composite: "(alias.col1, alias.col2, ...)"
    pub fn to_sql_tuple(&self, alias: &str) -> String {
        match self {
            Identifier::Single(col) => format!("{}.{}", alias, col),
            Identifier::Composite(cols) => {
                let fields = cols
                    .iter()
                    .map(|c| format!("{}.{}", alias, c))
                    .collect::<Vec<_>>()
                    .join(", ");
                // ClickHouse: bare tuple literal `(a, b)`. Spark has no row-value
                // constructor with that syntax, so use `struct(a, b)`. Spark struct
                // equality matches when both sides have the same field names — the
                // common case here (same `Identifier`, two aliases). Equality
                // between two *different* composite identifiers (different column
                // names) would need per-column AND (see `to_sql_equality`); that
                // cross-identifier composite join on Spark is a known follow-up.
                match crate::server::query_context::get_current_dialect() {
                    crate::sql_generator::SqlDialect::Databricks => format!("struct({})", fields),
                    _ => format!("({})", fields),
                }
            }
        }
    }

    /// #672 / #1010: `self` and `other` are composite column lists paired
    /// position by position (an edge's `from_id` / `to_id` with its end's
    /// `node_id`) that name the same columns in a different order. The
    /// pairing then equates each column with another of the same set
    /// (`region = forum_id AND forum_id = region`), which is almost surely
    /// not what the schema's author meant: callers refuse it. Different
    /// names (a foreign key to a primary key) cannot be checked, and are
    /// paired as written.
    pub fn crosses_positionally(&self, other: &Identifier) -> bool {
        let (a, b) = (self.columns(), other.columns());
        if a.len() < 2 || a.len() != b.len() || a == b {
            return false;
        }
        let mut sorted_a = a.clone();
        let mut sorted_b = b.clone();
        sorted_a.sort_unstable();
        sorted_b.sort_unstable();
        sorted_a == sorted_b
    }

    /// Generate SQL equality condition between this identifier and another.
    /// Handles mixed single/composite by pairing columns element-wise.
    /// For single: "left.col = right.col"
    /// For composite: "left.c1 = right.c1 AND left.c2 = right.c2"
    pub fn to_sql_equality(
        &self,
        left_alias: &str,
        other: &Identifier,
        right_alias: &str,
    ) -> String {
        let left_cols = self.columns();
        let right_cols = other.columns();
        if left_cols.len() != right_cols.len() {
            log::warn!(
                "Identifier column count mismatch in to_sql_equality: {} vs {}",
                left_cols.len(),
                right_cols.len()
            );
        }
        left_cols
            .iter()
            .zip(right_cols.iter())
            .map(|(l, r)| {
                // Quote column names if they contain dots or special characters
                let quoted_l = crate::clickhouse_query_generator::quote_identifier(l);
                let quoted_r = crate::clickhouse_query_generator::quote_identifier(r);
                format!("{}.{} = {}.{}", left_alias, quoted_l, right_alias, quoted_r)
            })
            .collect::<Vec<_>>()
            .join(" AND ")
    }

    /// Get the first (or only) column name. Falls back to "id" if empty.
    pub fn first_column(&self) -> &str {
        match self {
            Identifier::Single(col) => col.as_str(),
            Identifier::Composite(cols) => cols.first().map(|s| s.as_str()).unwrap_or("id"),
        }
    }
}

impl From<String> for Identifier {
    fn from(s: String) -> Self {
        Identifier::Single(s)
    }
}

impl From<&str> for Identifier {
    fn from(s: &str) -> Self {
        Identifier::Single(s.to_string())
    }
}

impl From<Vec<String>> for Identifier {
    fn from(v: Vec<String>) -> Self {
        Identifier::Composite(v)
    }
}

impl std::fmt::Display for Identifier {
    /// Display single column as-is, composite as comma-separated.
    /// For SQL generation, prefer `to_sql_tuple()` instead.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Identifier::Single(col) => write!(f, "{}", col),
            Identifier::Composite(cols) => write!(f, "{}", cols.join(", ")),
        }
    }
}
/// Graph view configuration management.
///
/// This module handles loading and validation of graph view definitions from YAML
/// or JSON configuration files. It supports:
///
/// - Loading from YAML/JSON files
/// - Structural validation of configurations
/// - Schema validation against ClickHouse
use std::fs;
use std::path::Path;

/// Graph views are defined in YAML with the following structure:
///
/// ```yaml
/// name: my_graph_views       # Configuration name
/// version: "1.0"            # Schema version
/// views:                    # List of view definitions
///   - name: user_graph      # Individual view name
///     nodes:               # Node mappings
///       user:              # Node label
///         source_table: users        # Source ClickHouse table
///         id_column: user_id         # Primary key column
///         property_mappings:         # Column mappings
///           name: full_name
///           email: email_address
///         label: User               # Node label in graph
///     relationships:      # Relationship mappings
///       follows:         # Relationship type
///         source_table: follows    # Source table
///         from_id: follower_id # Source node ID
///         to_id: followed_id   # Target node ID
///         type_name: FOLLOWS      # Relationship type in graph
/// ```
///
/// # Usage
///
/// ```ignore
/// use brahmand::graph_catalog::{GraphViewConfig, SchemaValidator};
/// use clickhouse::Client;
///
/// async fn load_config(client: Client) {
///     let mut validator = SchemaValidator::new(client);
///
///     // Load and validate configuration
///     let config = GraphViewConfig::from_yaml_file_validated(
///         "views.yaml",
///         &mut validator
///     ).await.unwrap();
///
///     // Use configuration...
/// }
/// ```
///
/// # Testing
///
/// For testing view configurations without a ClickHouse instance:
/// 1. Use the mock client from `tests::mock_clickhouse`
/// 2. Create temporary YAML files with test configurations
/// 3. Validate using the mock client
///
/// See `tests::config_tests` for examples.
/// Configuration for graph schemas loaded from YAML/JSON
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphSchemaConfig {
    /// Optional schema name (used for multi-schema registration)
    #[serde(default)]
    pub name: Option<String>,
    /// Optional Unity Catalog name (DeltaGraph / Databricks only).
    ///
    /// Databricks uses three-tier `catalog.schema.table` naming; the
    /// per-node `database:` field already covers Spark's "schema". When
    /// this field is set, it provides the catalog as a default for the
    /// Databricks executor (overridden by `DatabricksConfig.catalog`
    /// from env / CLI) and for `cg schema discover --dialect databricks`
    /// (overridden by `--catalog` / `DATABRICKS_CATALOG`). Ignored by
    /// the ClickHouse path — ClickHouse is two-tier.
    #[serde(default)]
    pub catalog: Option<String>,
    /// Graph schema definition
    pub graph_schema: GraphSchemaDefinition,
}

/// Graph schema definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphSchemaDefinition {
    /// Node definitions
    pub nodes: Vec<NodeDefinition>,

    /// Relationship definitions (legacy, deprecated)
    /// Use `edges` field instead for new schemas
    #[serde(default)]
    pub relationships: Vec<RelationshipDefinition>,

    /// Edge definitions (new, preferred)
    /// Supports standard and polymorphic edges with composite IDs
    #[serde(default)]
    pub edges: Vec<EdgeDefinition>,

    /// Vector index definitions for similarity search
    /// Maps Neo4j-style vector indexes to ClickHouse distance functions
    #[serde(default)]
    pub vector_indexes: Vec<VectorIndexDefinition>,

    /// Full-text index definitions for text search
    /// Maps Neo4j-style fulltext indexes to ClickHouse text search functions
    #[serde(default)]
    pub fulltext_indexes: Vec<FulltextIndexDefinition>,

    /// Union labels: a label every node of some other labels also carries
    /// (LDBC's `Message`, of `Post` and `Comment`). See [`UnionLabelDefinition`].
    #[serde(default)]
    pub union_labels: Vec<UnionLabelDefinition>,
}

/// A union label: a label that the nodes of each of `labels` also carry, as
/// in a Neo4j graph where every `:Post` and every `:Comment` is a `:Message`.
/// It has no table of its own: `(m:Message)` is a node of any of `labels`,
/// `m:Message` holds of each, and `labels(m)` lists it after the node's own.
///
/// Example YAML:
/// ```yaml
/// union_labels:
///   - label: Message
///     labels: [Post, Comment]
/// ```
///
/// Each of `labels` is a node label of the schema (not a union label), and
/// a relationship's ends name node labels, not union labels: an edge of a
/// union label is an edge of each member (one definition per member).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UnionLabelDefinition {
    /// The union label.
    pub label: String,
    /// The node labels whose nodes carry it.
    pub labels: Vec<String>,
}

/// Vector index definition in schema config
///
/// Maps a named vector index to a node label, property, and distance metric.
/// Used by `db.index.vector.queryNodes()` to generate ClickHouse SQL with
/// the appropriate distance function and ORDER BY.
///
/// Example YAML:
/// ```yaml
/// vector_indexes:
///   - name: "article-embeddings"
///     label: "Article"
///     property: "embedding"
///     dimensions: 768
///     similarity: "cosine"
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorIndexDefinition {
    /// Index name (referenced in CALL db.index.vector.queryNodes)
    pub name: String,
    /// Node label this index applies to
    pub label: String,
    /// Cypher property name containing the vector (resolved via property_mappings)
    pub property: String,
    /// Vector dimensions (for validation)
    #[serde(default)]
    pub dimensions: Option<u32>,
    /// Similarity metric: "cosine" (default) or "euclidean"
    #[serde(default = "default_similarity")]
    pub similarity: String,
}

fn default_similarity() -> String {
    "cosine".to_string()
}

/// Full-text index definition in schema config
///
/// Maps a named full-text index to a node label and one or more text properties.
/// Used by `db.index.fulltext.queryNodes()` to generate ClickHouse SQL with
/// text search functions (ngramDistance, multiSearchAny, hasToken).
///
/// Example YAML:
/// ```yaml
/// fulltext_indexes:
///   - name: "article-search"
///     label: "Article"
///     properties: ["title", "content"]
///     analyzer: "standard"
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FulltextIndexDefinition {
    /// Index name (referenced in CALL db.index.fulltext.queryNodes)
    pub name: String,
    /// Node label this index applies to
    pub label: String,
    /// Cypher property names to search across (resolved via property_mappings)
    pub properties: Vec<String>,
    /// Search analyzer: "standard" (default), "ngram", or "exact"
    #[serde(default = "default_analyzer")]
    pub analyzer: String,
}

fn default_analyzer() -> String {
    "standard".to_string()
}

/// Node definition in schema config
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeDefinition {
    /// Node label
    pub label: String,
    /// ClickHouse database name
    pub database: String,
    /// Source table name
    pub table: String,
    /// Node identifier - PROPERTY NAME(S) for node ID (graph layer concept)
    ///
    /// **Important**: These are Cypher property names, not database column names.
    /// Column names are resolved through property_mappings. If a property is not
    /// in property_mappings, an identity mapping is auto-generated (property → column).
    ///
    /// Supports single property: `node_id: user_id`
    /// Or composite: `node_id: [tenant_id, user_id]`
    ///
    /// Example 1 (Standard - identity mapping):
    ///   node_id: user_id
    ///   # Auto-generates: property_mappings: {user_id: user_id}
    ///
    /// Example 2 (Denormalized - explicit mapping):
    ///   node_id: ip
    ///   from_node_properties: {ip: "id.orig_h"}
    ///
    /// Note: `id_column` is deprecated, use `node_id` instead
    #[serde(alias = "id_column")]
    pub node_id: Identifier,

    /// Optional: Column containing node type discriminator (for shared tables)
    /// Used when multiple node labels share the same table
    /// Example: "fs_type" column distinguishes Folder vs File in fs_objects table
    #[serde(default)]
    pub label_column: Option<String>,

    /// Optional: Value in label_column that identifies this node type
    /// Required when label_column is specified
    /// Example: "File" for File nodes in fs_objects table where fs_type='File'
    #[serde(default)]
    pub label_value: Option<String>,

    /// Property mappings
    #[serde(rename = "property_mappings")]
    pub properties: HashMap<String, String>,
    /// Optional: List of view parameters for parameterized views
    /// Example: ["tenant_id", "region"]
    #[serde(default)]
    pub view_parameters: Option<Vec<String>>,
    /// Optional: Whether to use FINAL keyword for this table
    /// - None (default): Auto-detect based on engine type
    /// - Some(true): Always use FINAL
    /// - Some(false): Never use FINAL
    #[serde(default)]
    pub use_final: Option<bool>,
    /// Optional: Auto-discover columns from ClickHouse table metadata
    /// When true, all table columns become properties with identity mappings
    /// (column_name → column_name), except those in exclude_columns.
    /// Manual property_mappings override auto-discovered mappings.
    #[serde(default)]
    pub auto_discover_columns: bool,
    /// Optional: Columns to exclude from auto-discovery
    /// Use for internal/system columns that shouldn't be exposed as properties
    #[serde(default)]
    pub exclude_columns: Vec<String>,
    /// Optional: Naming convention for auto-discovered property names
    /// - "snake_case" (default): Keep original names (user_id → user_id)
    /// - "camelCase": Convert to camelCase (user_id → userId)
    #[serde(default = "default_naming_convention")]
    pub naming_convention: String,

    // ===== Denormalized node support =====
    /// Optional: Property mappings when this node appears as from_node in relationships
    /// Used for denormalized nodes where properties exist in edge table
    /// Example: {"code": "origin_code", "city": "origin_city"}
    #[serde(default)]
    pub from_node_properties: Option<HashMap<String, String>>,

    /// Optional: Property mappings when this node appears as to_node in relationships
    /// Used for denormalized nodes where properties exist in edge table
    /// Example: {"code": "dest_code", "city": "dest_city"}
    #[serde(default)]
    pub to_node_properties: Option<HashMap<String, String>>,

    /// Optional: SQL predicate filter applied to all queries on this node
    /// Column references are prefixed with table alias at query time
    /// Example: "is_active = 1 AND created_at >= now() - INTERVAL 30 DAY"
    #[serde(default)]
    pub filter: Option<String>,

    // ===== Neo4j elementId support =====
    /// Optional: Type for single node_id column
    /// Required for Neo4j compatibility (elementId function support)
    /// Example: "integer", "string", "uuid"
    /// Aliases supported: "int", "text", etc. (case-insensitive)
    #[serde(default, alias = "dtype")]
    pub r#type: Option<String>,

    /// Optional: Types for composite node_id columns
    /// Required when node_id is composite (e.g., [tenant_id, user_id])
    /// Example: ["string", "integer"]
    /// Must have same length as node_id columns
    #[serde(default)]
    pub types: Option<Vec<String>>,

    /// Optional: chdb/ClickHouse data source URI.
    ///
    /// When set in embedded mode, ClickGraph will create a `CREATE VIEW {table} AS
    /// SELECT * FROM <resolved_function>` in the chdb session at startup, so the
    /// SQL generator can reference `{table}` by name as usual.
    ///
    /// URI formats supported:
    /// - Bare path: `/data/users.parquet` or `./users.parquet`
    /// - `s3://bucket/prefix/users.parquet`
    /// - `iceberg+s3://bucket/prefix/table/`
    /// - `delta+s3://bucket/prefix/table/`
    /// - `table_function:...` — raw chdb table function (escape hatch)
    #[serde(default)]
    pub source: Option<String>,

    /// Optional: Property types for DDL generation
    /// Keys are Cypher property names (same as property_mappings keys)
    /// Values are SchemaType strings: "integer", "float", "string", "boolean", "datetime", "date", "uuid"
    /// When absent, DDL columns default to String
    #[serde(default)]
    pub property_types: HashMap<String, String>,

    /// Optional: the backend type of each column, as the backend spells it
    /// (`UInt64`, `DateTime64(3)`, `Array(String)`), keyed by column name.
    /// Wins over the types read from the database at load; a column it leaves
    /// out is read from there, or unknown (docs/design/VALUE_TYPES.md §2).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub column_types: HashMap<String, String>,

    /// Optional: ID generation strategy for embedded-mode CREATE.
    /// Accepted values (case-insensitive): "uuid" (default), "provided", "snowflake".
    /// Server / source-backed schemas ignore this field — writes are rejected
    /// upstream by the executor admission check.
    #[serde(default)]
    pub id_generation: Option<String>,
}

fn default_naming_convention() -> String {
    "snake_case".to_string()
}

/// Parse the optional `id_generation` YAML attribute into an `IdStrategy`.
/// Returns `Ok(None)` when unset; otherwise validates against the closed set
/// of accepted values (case-insensitive).
fn parse_id_generation(
    raw: &Option<String>,
    label: &str,
) -> Result<Option<crate::clickhouse_query_generator::IdStrategy>, GraphSchemaError> {
    use crate::clickhouse_query_generator::IdStrategy;
    let Some(value) = raw.as_deref() else {
        return Ok(None);
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "uuid" => Ok(Some(IdStrategy::Uuid)),
        "provided" => Ok(Some(IdStrategy::Provided)),
        "snowflake" => Ok(Some(IdStrategy::Snowflake)),
        other => Err(GraphSchemaError::InvalidConfig {
            message: format!(
                "Node '{}': invalid id_generation '{}' (expected one of: uuid, provided, snowflake)",
                label, other
            ),
        }),
    }
}

/// Relationship definition in schema config
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct RelationshipDefinition {
    /// Relationship type
    #[serde(rename = "type")]
    pub type_name: String,
    /// ClickHouse database name
    pub database: String,
    /// Source table name
    pub table: String,
    /// From ID column(s) — single column or composite (matches source node's ID columns)
    pub from_id: Identifier,
    /// To ID column(s) — single column or composite (matches target node's ID columns)
    pub to_id: Identifier,
    /// Node label for source (from) node - optional, defaults to first node label
    #[serde(default)]
    pub from_node: Option<String>,
    /// Node label for target (to) node - optional, defaults to first node label
    #[serde(default)]
    pub to_node: Option<String>,
    /// Property mappings
    #[serde(rename = "property_mappings")]
    pub properties: HashMap<String, String>,
    /// Optional: List of view parameters for parameterized views
    /// Example: ["tenant_id", "region"]
    #[serde(default)]
    pub view_parameters: Option<Vec<String>>,
    /// Optional: Whether to use FINAL keyword for this table
    /// - None (default): Auto-detect based on engine type
    /// - Some(true): Always use FINAL
    /// - Some(false): Never use FINAL
    #[serde(default)]
    pub use_final: Option<bool>,
    /// Optional: Auto-discover columns from ClickHouse table metadata
    /// When true, all table columns become properties with identity mappings
    /// (column_name → column_name), except those in exclude_columns.
    /// Manual property_mappings override auto-discovered mappings.
    #[serde(default)]
    pub auto_discover_columns: bool,
    /// Optional: Columns to exclude from auto-discovery
    /// Use for internal/system columns that shouldn't be exposed as properties
    #[serde(default)]
    pub exclude_columns: Vec<String>,
    /// Optional: Naming convention for auto-discovered property names
    /// - "snake_case" (default): Keep original names (user_id → user_id)
    /// - "camelCase": Convert to camelCase (user_id → userId)
    #[serde(default = "default_naming_convention")]
    pub naming_convention: String,
    /// Optional: Composite edge ID for cycle prevention in variable-length paths
    ///
    /// Examples:
    ///   - Single: "relationship_id" or ["relationship_id"]
    ///   - Composite: ["from_id", "to_id", "timestamp"]
    ///
    /// Default: [from_id, to_id]
    #[serde(default)]
    pub edge_id: Option<Identifier>,
    /// Optional: SQL predicate filter applied to all queries on this relationship
    /// Column references are prefixed with table alias at query time
    /// Example: "is_active = 1 AND created_at >= now() - INTERVAL 30 DAY"
    #[serde(default)]
    pub filter: Option<String>,

    /// Optional: Constraint expression across from/to nodes for relationship validation
    /// References use "from.property" and "to.property" syntax (resolved to columns at compile time)
    /// Example: "from.timestamp <= to.timestamp" or "from.context = to.context AND from.timestamp < to.timestamp"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub constraints: Option<String>,

    // ===== Neo4j elementId support =====
    /// Optional: Type for single edge_id column
    /// Required for Neo4j compatibility (elementId function support)
    /// Example: "integer", "string", "uuid"
    #[serde(default, rename = "id_type")]
    pub id_type: Option<String>,

    /// Optional: Types for composite edge_id columns
    /// Required when edge_id is composite
    /// Example: ["string", "integer"]
    #[serde(default, rename = "id_types")]
    pub id_types: Option<Vec<String>>,

    /// Optional: chdb/ClickHouse data source URI (see `NodeDefinition::source`).
    #[serde(default)]
    pub source: Option<String>,

    /// Optional: Property types for DDL generation
    /// Keys are Cypher property names (same as property_mappings keys)
    /// Values are SchemaType strings: "integer", "float", "string", "boolean", "datetime", "date", "uuid"
    #[serde(default)]
    pub property_types: HashMap<String, String>,

    /// Optional: the backend type of each column, as the backend spells it
    /// (`UInt64`, `DateTime64(3)`, `Array(String)`), keyed by column name.
    /// Wins over the types read from the database at load; a column it leaves
    /// out is read from there, or unknown (docs/design/VALUE_TYPES.md §2).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub column_types: HashMap<String, String>,
}

/// Edge definition - supporting both standard and polymorphic patterns
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum EdgeDefinition {
    /// Polymorphic edge: discover types and nodes from data at runtime
    /// Must be checked first because it has `polymorphic: true` marker
    Polymorphic(PolymorphicEdgeDefinition),
    /// Standard edge: explicit type, known nodes at config time
    Standard(StandardEdgeDefinition),
}

/// Standard edge definition (explicit, one config → one edge type)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StandardEdgeDefinition {
    /// Edge type name
    #[serde(rename = "type")]
    pub type_name: String,
    /// ClickHouse database name
    pub database: String,
    /// Source table name
    pub table: String,
    /// From ID column(s) — single column or composite (matches source node's ID columns)
    pub from_id: Identifier,
    /// To ID column(s) — single column or composite (matches target node's ID columns)
    pub to_id: Identifier,
    /// Source node label (known at config time)
    pub from_node: String,
    /// Target node label (known at config time)
    pub to_node: String,

    /// Optional: Composite edge ID
    ///
    /// Examples:
    ///   - Single: "relationship_id" or ["relationship_id"]
    ///   - Composite: ["from_id", "to_id", "timestamp"]
    ///
    /// Default: [from_id, to_id]
    #[serde(default)]
    pub edge_id: Option<Identifier>,

    // NOTE: from_node_properties and to_node_properties are defined on NODE definitions,
    // not on edge definitions. The edge gets these from the node definitions based on
    // from_node and to_node labels during schema loading.
    /// Property mappings for edge properties
    #[serde(rename = "property_mappings", default)]
    pub properties: HashMap<String, String>,

    /// Optional: View parameters for parameterized views
    #[serde(default)]
    pub view_parameters: Option<Vec<String>>,

    /// Optional: Whether to use FINAL keyword
    #[serde(default)]
    pub use_final: Option<bool>,

    /// Optional: Auto-discover columns
    #[serde(default)]
    pub auto_discover_columns: bool,

    /// Optional: Exclude columns from auto-discovery
    #[serde(default)]
    pub exclude_columns: Vec<String>,

    /// Optional: Naming convention for auto-discovered properties
    #[serde(default = "default_naming_convention")]
    pub naming_convention: String,

    /// Optional: SQL predicate filter applied to all queries on this edge
    /// Column references are prefixed with table alias at query time
    /// Example: "is_active = 1 AND created_at >= now() - INTERVAL 30 DAY"
    #[serde(default)]
    pub filter: Option<String>,

    /// Optional: Constraint expression across from/to nodes for edge validation
    /// References use "from.property" and "to.property" syntax (resolved to columns at compile time)
    /// Example: "from.timestamp <= to.timestamp" or "from.context = to.context AND from.timestamp < to.timestamp"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub constraints: Option<String>,

    // ===== Neo4j elementId support =====
    /// Optional: Type for single edge_id column
    /// Required for Neo4j compatibility (elementId function support)
    /// Example: "integer", "string", "uuid"
    #[serde(default, rename = "id_type")]
    pub id_type: Option<String>,

    /// Optional: Types for composite edge_id columns
    /// Required when edge_id is composite
    /// Example: ["string", "integer"]
    #[serde(default, rename = "id_types")]
    pub id_types: Option<Vec<String>>,

    /// Optional: chdb/ClickHouse data source URI (see `NodeDefinition::source`).
    #[serde(default)]
    pub source: Option<String>,

    /// Optional: Property types for DDL generation
    /// Keys are Cypher property names (same as property_mappings keys)
    /// Values are SchemaType strings: "integer", "float", "string", "boolean", "datetime", "date", "uuid"
    #[serde(default)]
    pub property_types: HashMap<String, String>,

    /// Optional: the backend type of each column, as the backend spells it
    /// (`UInt64`, `DateTime64(3)`, `Array(String)`), keyed by column name.
    /// Wins over the types read from the database at load; a column it leaves
    /// out is read from there, or unknown (docs/design/VALUE_TYPES.md §2).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub column_types: HashMap<String, String>,
}

/// Polymorphic edge definition
///
/// Supports two patterns:
/// 1. **Full polymorphic**: Both endpoints vary based on label columns
///    - Requires: `type_column`, `from_label_column`, `to_label_column`
/// 2. **Fixed-endpoint polymorphic**: One endpoint is fixed, other varies
///    - Use `from_node` instead of `from_label_column` for fixed source
///    - Use `to_node` instead of `to_label_column` for fixed target
///    - `type_column` optional when single `type_values` entry
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolymorphicEdgeDefinition {
    /// Marker field (must be true)
    pub polymorphic: bool,
    /// ClickHouse database name
    pub database: String,
    /// Source table name
    pub table: String,
    /// From ID column(s) — single column or composite (matches source node's ID columns)
    pub from_id: Identifier,
    /// To ID column(s) — single column or composite (matches target node's ID columns)
    pub to_id: Identifier,

    /// Column containing edge type discriminator (optional if single type_value)
    /// Example: "relation_type"
    #[serde(default)]
    pub type_column: Option<String>,

    /// Column containing source node label (for full polymorphic)
    /// Example: "from_type"
    /// Mutually exclusive with `from_node`
    #[serde(default)]
    pub from_label_column: Option<String>,

    /// Fixed source node label (for fixed-endpoint polymorphic)
    /// Example: "Group"
    /// Mutually exclusive with `from_label_column`
    #[serde(default)]
    pub from_node: Option<String>,

    /// Column containing target node label (for full polymorphic)
    /// Example: "to_type"
    /// Mutually exclusive with `to_node`
    #[serde(default)]
    pub to_label_column: Option<String>,

    /// Fixed target node label (for fixed-endpoint polymorphic)
    /// Example: "Group"
    /// Mutually exclusive with `to_label_column`
    #[serde(default)]
    pub to_node: Option<String>,

    /// Valid source node labels (for polymorphic from side)
    /// When from_label_column is used, these restrict which labels are allowed
    /// Example: ["User", "Group"] - only User and Group can be source nodes
    /// If not specified, any label is allowed (backward compatible)
    #[serde(default)]
    pub from_label_values: Option<Vec<String>>,

    /// Valid target node labels (for polymorphic to side)
    /// When to_label_column is used, these restrict which labels are allowed
    /// Example: ["Folder", "File"] - only Folder and File can be target nodes
    /// If not specified, any label is allowed (backward compatible)
    #[serde(default)]
    pub to_label_values: Option<Vec<String>>,

    /// List of edge types in this table (REQUIRED for production)
    /// Example: ["FOLLOWS", "LIKES", "AUTHORED"]
    /// One EdgeSchema will be generated per type value
    /// Node types (from_node/to_node) are matched at query time via label columns
    pub type_values: Vec<String>,

    /// Optional: Composite edge ID
    #[serde(default)]
    pub edge_id: Option<Identifier>,

    /// Property mappings (shared across all discovered edge types)
    #[serde(rename = "property_mappings", default)]
    pub properties: HashMap<String, String>,

    /// Optional: Auto-discover columns (shared across all edge types)
    #[serde(default)]
    pub auto_discover_columns: bool,

    /// Optional: Exclude columns from auto-discovery
    #[serde(default)]
    pub exclude_columns: Vec<String>,

    /// Optional: Naming convention for auto-discovered properties
    #[serde(default = "default_naming_convention")]
    pub naming_convention: String,

    /// Optional: View parameters
    #[serde(default)]
    pub view_parameters: Option<Vec<String>>,

    /// Optional: Whether to use FINAL keyword
    #[serde(default)]
    pub use_final: Option<bool>,

    /// Optional: the backend type of each column, as the backend spells it
    /// (`UInt64`, `DateTime64(3)`, `Array(String)`), keyed by column name.
    /// Wins over the types read from the database at load; a column it leaves
    /// out is read from there, or unknown (docs/design/VALUE_TYPES.md §2).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub column_types: HashMap<String, String>,

    /// Optional: SQL predicate filter applied to all queries on this edge
    /// Column references are prefixed with table alias at query time
    /// Example: "is_active = 1 AND created_at >= now() - INTERVAL 30 DAY"
    #[serde(default)]
    pub filter: Option<String>,

    /// Optional: Constraint expression across from/to nodes for edge validation
    /// References use "from.property" and "to.property" syntax (resolved to columns at compile time)
    /// Example: "from.timestamp <= to.timestamp" or "from.context = to.context AND from.timestamp < to.timestamp"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub constraints: Option<String>,
}

/// Convert snake_case to camelCase
fn snake_to_camel_case(s: &str) -> String {
    let mut result = String::new();
    let mut capitalize_next = false;

    for c in s.chars() {
        if c == '_' {
            capitalize_next = true;
        } else if capitalize_next {
            result.push(c.to_ascii_uppercase());
            capitalize_next = false;
        } else {
            result.push(c);
        }
    }

    result
}

/// Apply naming convention to a column name
fn apply_naming_convention(column_name: &str, convention: &str) -> String {
    match convention {
        "camelCase" => snake_to_camel_case(column_name),
        _ => column_name.to_string(), // Default: keep as-is (snake_case)
    }
}

/// Parse property mappings from HashMap<String, String> into HashMap<String, PropertyValue>
/// Detects whether each value is a simple column name or an expression and parses accordingly
/// Parse and validate property_types from config strings to SchemaType enum.
///
/// Validates that:
/// 1. All keys in property_types exist in property_mappings
/// 2. All type strings are valid SchemaType values
fn parse_and_validate_property_types(
    raw_types: &HashMap<String, String>,
    property_mappings: &HashMap<String, PropertyValue>,
    entity_name: &str,
) -> Result<HashMap<String, SchemaType>, GraphSchemaError> {
    let mut parsed = HashMap::new();

    for (prop_name, type_str) in raw_types {
        // Validate that the property exists in property_mappings
        if !property_mappings.contains_key(prop_name) {
            return Err(GraphSchemaError::InvalidConfig {
                message: format!(
                    "property_types key '{}' on '{}' does not exist in property_mappings.                      Valid keys: {:?}",
                    prop_name,
                    entity_name,
                    property_mappings.keys().collect::<Vec<_>>()
                ),
            });
        }

        // Parse the type string
        let schema_type =
            SchemaType::from_str(type_str).map_err(|e| GraphSchemaError::InvalidConfig {
                message: format!(
                    "Invalid property type for '{}' on '{}': {}",
                    prop_name, entity_name, e
                ),
            })?;

        parsed.insert(prop_name.clone(), schema_type);
    }

    Ok(parsed)
}

fn parse_property_mappings(
    mappings: HashMap<String, String>,
) -> Result<HashMap<String, PropertyValue>, GraphSchemaError> {
    let mut parsed = HashMap::new();

    for (key, value) in mappings {
        let property_value =
            parse_property_value(&value).map_err(|e| GraphSchemaError::InvalidConfig {
                message: format!("Failed to parse property '{}': {}", key, e),
            })?;
        parsed.insert(key, property_value);
    }

    Ok(parsed)
}

// ============================================================================
// Schema Building Helpers
// ============================================================================
// These helpers build every schema element for `build_graph_schema()`, which
// all the `to_graph_schema*()` entry points share; they differ only in the
// discovered columns and detected engines they pass in.

use super::column_info::{ColumnDiscoveryTarget, DiscoveredColumns};
use super::engine_detection::TableEngine;

/// Optional discovery data for a table (read from the database by the caller)
#[derive(Debug, Clone, Default)]
struct TableDiscovery {
    /// Auto-discovered columns (if auto_discover_columns is enabled)
    columns: Option<Vec<String>>,
    /// Auto-discovered column information (names + types)
    column_info: Option<HashMap<String, String>>, // column_name -> data_type
    /// Every known column's type, whether or not the element discovers its
    /// properties: the declared `column_types` over the ones read from the
    /// database (docs/design/VALUE_TYPES.md §2). A column missing here has
    /// an unknown type.
    column_types: HashMap<String, KeyPartType>,
    /// Detected table engine type
    engine: Option<TableEngine>,
}

/// Build property mappings with optional auto-discovery
fn build_property_mappings(
    manual_mappings: HashMap<String, String>,
    discovery: &TableDiscovery,
    auto_discover: bool,
    exclude_columns: &[String],
    naming_convention: &str,
) -> HashMap<String, String> {
    if !auto_discover {
        return manual_mappings;
    }

    let mut mappings = HashMap::new();

    // Apply auto-discovered columns first (if available)
    if let Some(ref columns) = discovery.columns {
        for col in columns {
            if !exclude_columns.contains(col) {
                let property_name = apply_naming_convention(col, naming_convention);
                mappings.insert(property_name, col.clone());
            }
        }
    }

    // Manual mappings override auto-discovered (manual wins)
    mappings.extend(manual_mappings);

    mappings
}

/// Build property mappings for a node, ensuring node_id properties have identity mappings
fn build_node_property_mappings(
    manual_mappings: HashMap<String, String>,
    discovery: &TableDiscovery,
    auto_discover: bool,
    exclude_columns: &[String],
    naming_convention: &str,
    node_id: &Identifier,
) -> HashMap<String, String> {
    let mut mappings = build_property_mappings(
        manual_mappings,
        discovery,
        auto_discover,
        exclude_columns,
        naming_convention,
    );

    // Ensure node_id properties have identity mappings if not already specified
    // This allows node_id to be property names that default to column names
    for id_prop in node_id.columns() {
        if !mappings.contains_key(id_prop) {
            // Add identity mapping: property_name → column_name (same name)
            log::debug!(
                "🔧 Auto-adding identity mapping for node_id property '{}' → '{}'",
                id_prop,
                id_prop
            );
            mappings.insert(id_prop.to_string(), id_prop.to_string());
        }
    }

    // DEBUG: Log all mappings
    log::info!(
        "🔍 Final property_mappings for node (node_id={:?}): {:?}",
        node_id,
        mappings.keys().collect::<Vec<_>>()
    );

    mappings
}

/// Determine use_final value from config and detected engine
fn determine_use_final(
    config_use_final: Option<bool>,
    engine: &Option<TableEngine>,
) -> Option<bool> {
    // If config has explicit value, use it
    if config_use_final.is_some() {
        return config_use_final;
    }
    // Otherwise, auto-detect from engine
    Some(engine.as_ref().map(|e| e.supports_final()).unwrap_or(false))
}

/// Parse node_id types from YAML configuration
///
/// Validates that types are specified correctly for single vs composite IDs
/// and parses them into SchemaType enums.
fn parse_node_id_types(
    node_def: &NodeDefinition,
    label: &str,
) -> Result<Option<Vec<SchemaType>>, GraphSchemaError> {
    match (&node_def.r#type, &node_def.types, &node_def.node_id) {
        // Single ID with type specified
        (Some(type_str), None, Identifier::Single(_)) => {
            let schema_type = SchemaType::from_str(type_str).map_err(|e| {
                GraphSchemaError::ConfigReadError {
                    error: format!("Invalid type for node '{}': {}", label, e),
                }
            })?;
            Ok(Some(vec![schema_type]))
        }

        // Composite ID with types specified
        (None, Some(type_strs), Identifier::Composite(ref cols)) => {
            if type_strs.len() != cols.len() {
                return Err(GraphSchemaError::ConfigReadError {
                    error: format!(
                        "Node '{}': types array length ({}) must match node_id columns length ({})",
                        label,
                        type_strs.len(),
                        cols.len()
                    ),
                });
            }

            let schema_types: Result<Vec<SchemaType>, _> = type_strs
                .iter()
                .enumerate()
                .map(|(i, type_str)| {
                    SchemaType::from_str(type_str).map_err(|e| {
                        GraphSchemaError::ConfigReadError {
                            error: format!(
                                "Invalid type for node '{}' column '{}': {}",
                                label, cols[i], e
                            ),
                        }
                    })
                })
                .collect();

            Ok(Some(schema_types?))
        }

        // Both type and types specified (error)
        (Some(_), Some(_), _) => Err(GraphSchemaError::ConfigReadError {
            error: format!(
                "Node '{}': Cannot specify both 'type' and 'types'. Use 'type' for single ID, 'types' for composite ID",
                label
            ),
        }),

        // Composite ID with single type (error)
        (Some(_), None, Identifier::Composite(_)) => Err(GraphSchemaError::ConfigReadError {
            error: format!(
                "Node '{}': Composite node_id requires 'types' array, not 'type'",
                label
            ),
        }),

        // Single ID with types array (error)
        (None, Some(_), Identifier::Single(_)) => Err(GraphSchemaError::ConfigReadError {
            error: format!(
                "Node '{}': Single node_id requires 'type', not 'types' array",
                label
            ),
        }),

        // No types specified (OK - will be auto-detected or not available)
        (None, None, _) => Ok(None),
    }
}

/// Parse edge_id types from YAML configuration
///
/// Similar to parse_node_id_types but for edge definitions
fn parse_edge_id_types(
    type_opt: &Option<String>,
    types_opt: &Option<Vec<String>>,
    edge_id_opt: &Option<Identifier>,
    type_name: &str,
) -> Result<Option<Vec<SchemaType>>, GraphSchemaError> {
    // If no edge_id specified, no types needed
    let Some(edge_id) = edge_id_opt else {
        return Ok(None);
    };

    match (type_opt, types_opt, edge_id) {
        // Single ID with type specified
        (Some(type_str), None, Identifier::Single(_)) => {
            let schema_type = SchemaType::from_str(type_str).map_err(|e| {
                GraphSchemaError::ConfigReadError {
                    error: format!("Invalid type for edge '{}': {}", type_name, e),
                }
            })?;
            Ok(Some(vec![schema_type]))
        }

        // Composite ID with types specified
        (None, Some(type_strs), Identifier::Composite(ref cols)) => {
            if type_strs.len() != cols.len() {
                return Err(GraphSchemaError::ConfigReadError {
                    error: format!(
                        "Edge '{}': types array length ({}) must match edge_id columns length ({})",
                        type_name,
                        type_strs.len(),
                        cols.len()
                    ),
                });
            }

            let schema_types: Result<Vec<SchemaType>, _> = type_strs
                .iter()
                .enumerate()
                .map(|(i, type_str)| {
                    SchemaType::from_str(type_str).map_err(|e| {
                        GraphSchemaError::ConfigReadError {
                            error: format!(
                                "Invalid type for edge '{}' column '{}': {}",
                                type_name, cols[i], e
                            ),
                        }
                    })
                })
                .collect();

            Ok(Some(schema_types?))
        }

        // Both type and types specified (error)
        (Some(_), Some(_), _) => Err(GraphSchemaError::ConfigReadError {
            error: format!(
                "Edge '{}': Cannot specify both 'type' and 'types'. Use 'type' for single ID, 'types' for composite ID",
                type_name
            ),
        }),

        // Composite ID with single type (error)
        (Some(_), None, Identifier::Composite(_)) => Err(GraphSchemaError::ConfigReadError {
            error: format!(
                "Edge '{}': Composite edge_id requires 'types' array, not 'type'",
                type_name
            ),
        }),

        // Single ID with types array (error)
        (None, Some(_), Identifier::Single(_)) => Err(GraphSchemaError::ConfigReadError {
            error: format!(
                "Edge '{}': Single edge_id requires 'type', not 'types' array",
                type_name
            ),
        }),

        // No types specified (OK - will be auto-detected or not available)
        (None, None, _) => Ok(None),
    }
}

/// Build a NodeSchema from a NodeDefinition with optional discovery data
fn build_node_schema(
    node_def: &NodeDefinition,
    discovery: &TableDiscovery,
) -> Result<NodeSchema, GraphSchemaError> {
    // Build property mappings (with optional auto-discovery)
    // Use build_node_property_mappings to ensure node_id properties have identity mappings
    let raw_mappings = build_node_property_mappings(
        node_def.properties.clone(),
        discovery,
        node_def.auto_discover_columns,
        &node_def.exclude_columns,
        &node_def.naming_convention,
        &node_def.node_id,
    );

    let property_mappings = parse_property_mappings(raw_mappings)?;

    // DEBUG: Log what properties we actually have
    log::info!(
        "📋 build_node_schema for '{}': property_mappings has {} entries: {:?}",
        node_def.label,
        property_mappings.len(),
        property_mappings.keys().collect::<Vec<_>>()
    );

    // Determine use_final
    let use_final = determine_use_final(node_def.use_final, &discovery.engine);

    // Check if this is a denormalized node
    let is_denormalized =
        node_def.from_node_properties.is_some() || node_def.to_node_properties.is_some();

    // Parse filter if provided
    let filter = if let Some(filter_str) = &node_def.filter {
        Some(
            SchemaFilter::new(filter_str).map_err(|e| GraphSchemaError::ConfigReadError {
                error: format!("Invalid filter for node '{}': {}", node_def.label, e),
            })?,
        )
    } else {
        None
    };

    // Parse node_id types from YAML (if provided)
    let node_id_types = parse_node_id_types(node_def, &node_def.label)?;

    // Determine the dtype for NodeIdSchema from discovered column types
    // Priority: 1) Discovered column type 2) Default to Integer
    let node_id_dtype = if let Some(col_info) = &discovery.column_info {
        // Get the first ID column's type
        let id_column = match &node_def.node_id {
            Identifier::Single(col) => col.as_str(),
            Identifier::Composite(cols) => cols.first().map(|s| s.as_str()).unwrap_or(""),
        };

        if let Some(ch_type) = col_info.get(id_column) {
            log::debug!(
                "Node '{}': ID column '{}' has ClickHouse type '{}', mapping to SchemaType",
                node_def.label,
                id_column,
                ch_type
            );
            crate::graph_catalog::schema_types::map_clickhouse_type(ch_type)
        } else {
            log::warn!(
                "Node '{}': ID column '{}' not found in discovered columns, defaulting to Integer",
                node_def.label,
                id_column
            );
            SchemaType::Integer
        }
    } else {
        // No discovery, default to Integer (common case for numeric PKs)
        SchemaType::Integer
    };

    // Parse and validate property_types
    let property_types = parse_and_validate_property_types(
        &node_def.property_types,
        &property_mappings,
        &node_def.label,
    )?;

    // A node embedded in an edge table has one id column per role
    // (`from_node_properties` / `to_node_properties`), not one physical id
    // column: it keeps the discovered types read by id name, as before.
    let part_types = if is_denormalized {
        discovered_id_part_types(discovery, &node_def.node_id)
    } else {
        let physical: Vec<String> = node_def
            .node_id
            .columns()
            .iter()
            .map(|prop| {
                property_mappings
                    .get(*prop)
                    .map(|pv| pv.raw().to_string())
                    .unwrap_or_else(|| prop.to_string())
            })
            .collect();
        id_part_types(discovery, &physical)
    };

    let mut node_schema = NodeSchema {
        closed_properties: discovery.columns.is_some(),
        database: node_def.database.clone(),
        table_name: node_def.table.clone(),
        column_names: property_mappings
            .values()
            .flat_map(|pv| pv.get_columns())
            .collect(),
        primary_keys: node_def.node_id.columns().join(", "),
        node_id: NodeIdSchema {
            id: node_def.node_id.clone(),
            dtype: node_id_dtype,
            part_types,
        },
        property_mappings,
        view_parameters: node_def.view_parameters.clone(),
        engine: discovery.engine.clone(),
        use_final,
        filter,
        is_denormalized,
        from_properties: node_def.from_node_properties.clone(),
        to_properties: node_def.to_node_properties.clone(),
        denormalized_source_table: if is_denormalized {
            Some(format!("{}.{}", node_def.database, node_def.table))
        } else {
            None
        },
        label_column: node_def.label_column.clone(),
        label_value: node_def.label_value.clone(),
        node_id_types,
        source: node_def.source.clone(),
        property_types,
        column_types: discovery.column_types.clone(),
        id_generation: parse_id_generation(&node_def.id_generation, &node_def.label)?,
    };

    // #549: bake the property_mappings merge into the role-specific maps at
    // load time (`denorm_role_properties` — role mappings win on collisions,
    // `node_id` names excluded), so EVERY downstream reader of
    // `from_properties`/`to_properties` — the relationship-level copies in
    // `build_relationship_schema`/`resolve_denormalized_edge_props`, plus
    // the many direct node-level readers (standalone-scan ViewScan
    // construction, `view_resolver.rs`, `select_builder.rs`,
    // `cte_generation.rs`, ...) — sees one consistent merged view, instead
    // of each call site independently needing to remember the extra
    // `property_mappings` source. `None`-ness is preserved (`Some` in →
    // `Some` out only), so `is_denormalized`-adjacent checks are unaffected.
    // For every real in-repo schema this is a no-op (their denormalized
    // nodes carry only the auto-identity `node_id` entry, which the merge
    // skips).
    node_schema.from_properties = node_schema.denorm_role_properties(true);
    node_schema.to_properties = node_schema.denorm_role_properties(false);

    Ok(node_schema)
}

/// Each id column's known type, per part (`RelationshipSchema` ends'
/// `*_node_id_part_types`, the nodes' `NodeIdSchema.part_types`),
/// #1360: declared in `column_types` or read from the database, for every
/// element (VALUE_TYPES.md T1).
///
/// Empty when no part's type is known, which the walk key reads as
/// "unknown" and leaves the SQL exactly as it was before. A mixed set does
/// NOT collapse to one `Integer` the way the old `edge_end_id_dtype` did: each
/// part keeps its own type, so a composite id like `[k String, v Date]` can
/// be compared in the right type per part.
fn id_part_types(discovery: &TableDiscovery, columns: &[impl AsRef<str>]) -> Vec<KeyPartType> {
    let types: Vec<KeyPartType> = columns
        .iter()
        .map(|col| {
            discovery
                .column_types
                .get(col.as_ref())
                .cloned()
                .unwrap_or_default()
        })
        .collect();
    // Nothing resolved: report "unknown" rather than a row of wrong defaults.
    if types.iter().all(|t| t.raw.is_empty()) {
        return Vec::new();
    }
    types
}

/// Each id column's type as `auto_discover_columns` read it, per part: what
/// the `*_dtype` fields (Bolt `id()` decoding) and the ids of nodes embedded
/// in edge tables are built from. Empty for an element that does not
/// discover its columns.
fn discovered_id_part_types(discovery: &TableDiscovery, id: &Identifier) -> Vec<KeyPartType> {
    let Some(col_info) = &discovery.column_info else {
        return Vec::new();
    };
    let types: Vec<KeyPartType> = id
        .columns()
        .iter()
        .map(|col| {
            col_info
                .get(*col)
                .map(|ch| KeyPartType::parse(ch))
                .unwrap_or_default()
        })
        .collect();
    // Nothing resolved: report "unknown" rather than a row of wrong defaults.
    if types.iter().all(|t| t.raw.is_empty()) {
        return Vec::new();
    }
    types
}

/// The single generic dtype these parts agree on, else [`SchemaType::Integer`]
/// (today's default) — kept for the `*_dtype` fields other code still reads.
fn parts_dtype(types: &[KeyPartType]) -> SchemaType {
    match types.split_first() {
        Some((first, rest)) if rest.iter().all(|t| t.schema == first.schema) => first.schema,
        _ => SchemaType::Integer,
    }
}

/// Build a RelationshipSchema from a legacy RelationshipDefinition.
fn build_relationship_schema(
    rel_def: &RelationshipDefinition,
    default_node_type: &str,
    nodes: &HashMap<String, NodeSchema>,
    discovery: &TableDiscovery,
) -> Result<RelationshipSchema, GraphSchemaError> {
    // Build property mappings (with optional auto-discovery)
    let raw_mappings = build_property_mappings(
        rel_def.properties.clone(),
        discovery,
        rel_def.auto_discover_columns,
        &rel_def.exclude_columns,
        &rel_def.naming_convention,
    );

    let property_mappings = parse_property_mappings(raw_mappings)?;

    // Determine use_final
    let use_final = determine_use_final(rel_def.use_final, &discovery.engine);

    let from_node = rel_def
        .from_node
        .as_ref()
        .unwrap_or(&default_node_type.to_string())
        .clone();
    let to_node = rel_def
        .to_node
        .as_ref()
        .unwrap_or(&default_node_type.to_string())
        .clone();

    // Resolve from_node and to_node to table names (in case they're labels)
    // E.g., "University" label resolves to "Organisation" table
    // E.g., "City" label resolves to "Place" table
    let from_node_table = nodes
        .get(&from_node)
        .map(|schema| schema.table_name.clone())
        .unwrap_or_else(|| from_node.clone()); // Fall back to from_node if not found
    let to_node_table = nodes
        .get(&to_node)
        .map(|schema| schema.table_name.clone())
        .unwrap_or_else(|| to_node.clone()); // Fall back to to_node if not found

    log::debug!(
        "Resolving relationship nodes: from_node='{}' -> from_table='{}', to_node='{}' -> to_table='{}'",
        from_node,
        from_node_table,
        to_node,
        to_node_table
    );

    // Parse filter if provided
    let filter = if let Some(filter_str) = &rel_def.filter {
        Some(
            SchemaFilter::new(filter_str).map_err(|e| GraphSchemaError::ConfigReadError {
                error: format!(
                    "Invalid filter for relationship '{}': {}",
                    rel_def.type_name, e
                ),
            })?,
        )
    } else {
        None
    };

    // Look up denormalized node properties from NODE definitions
    // Try table-specific lookup first (composite key), then fall back to label-only
    let from_composite_key = format!("{}::{}::{}", rel_def.database, rel_def.table, from_node);
    let to_composite_key = format!("{}::{}::{}", rel_def.database, rel_def.table, to_node);

    // #549: use `denorm_role_properties()` rather than reading `from_properties`/
    // `to_properties` directly — it also merges in any additional properties the
    // node declares via `property_mappings` (role-specific mapping still wins on
    // a name collision), so a property that doesn't vary by role isn't silently
    // dropped from every downstream consumer of this relationship's
    // `from_node_properties`/`to_node_properties` (WITH-aggregate CTE export,
    // `ViewScan` construction, `PatternSchemaContext`, ...).
    let from_node_props = nodes
        .get(&from_composite_key)
        .or_else(|| nodes.get(&from_node))
        .and_then(|n| n.denorm_role_properties(true));
    let to_node_props = nodes
        .get(&to_composite_key)
        .or_else(|| nodes.get(&to_node))
        .and_then(|n| n.denorm_role_properties(false));

    // Detect FK-edge pattern:
    // The edge is represented by a FK column on one of the node tables.
    // - Edge table = from_node table OR to_node table
    // - No denormalized properties (from_node_props and to_node_props are None)
    //
    // This covers both:
    // 1. Self-referencing FK: from_node == to_node (e.g., parent_id in same table)
    // 2. Non-self-ref FK: from_node != to_node (e.g., orders.customer_id → customers)
    let edge_table = format!("{}.{}", rel_def.database, rel_def.table);
    let from_node_fq_table = nodes
        .get(&from_composite_key)
        .or_else(|| nodes.get(&from_node))
        .map(|n| format!("{}.{}", n.database, n.table_name));
    let to_node_fq_table = nodes
        .get(&to_composite_key)
        .or_else(|| nodes.get(&to_node))
        .map(|n| format!("{}.{}", n.database, n.table_name));

    let is_fk_edge = from_node_props.is_none()
        && to_node_props.is_none()
        && (from_node_fq_table.as_ref() == Some(&edge_table)
            || to_node_fq_table.as_ref() == Some(&edge_table));

    // Parse edge_id types from YAML (if provided)
    let edge_id_types = parse_edge_id_types(
        &rel_def.id_type,
        &rel_def.id_types,
        &rel_def.edge_id,
        &rel_def.type_name,
    )?;

    // Parse and validate property_types
    let property_types = parse_and_validate_property_types(
        &rel_def.property_types,
        &property_mappings,
        &rel_def.type_name,
    )?;

    Ok(RelationshipSchema {
        closed_properties: discovery.columns.is_some(),
        database: rel_def.database.clone(),
        table_name: rel_def.table.clone(),
        column_names: property_mappings
            .values()
            .flat_map(|pv| pv.get_columns())
            .collect(),
        from_node,       // 🟢 GRAPH: Store label from YAML
        to_node,         // 🟢 GRAPH: Store label from YAML
        from_node_table, // 🔵 RELATIONAL: Resolved table name
        to_node_table,   // 🔵 RELATIONAL: Resolved table name
        from_id: rel_def.from_id.clone(),
        to_id: rel_def.to_id.clone(),
        from_node_id_dtype: parts_dtype(&discovered_id_part_types(discovery, &rel_def.from_id)),
        to_node_id_dtype: parts_dtype(&discovered_id_part_types(discovery, &rel_def.to_id)),
        from_node_id_part_types: id_part_types(discovery, &rel_def.from_id.columns()),
        to_node_id_part_types: id_part_types(discovery, &rel_def.to_id.columns()),
        property_mappings,
        view_parameters: rel_def.view_parameters.clone(),
        engine: discovery.engine.clone(),
        use_final,
        filter,
        edge_id: rel_def.edge_id.clone(),
        type_column: None,
        from_label_column: None,
        to_label_column: None,
        from_label_values: None,
        to_label_values: None,
        from_node_properties: from_node_props,
        to_node_properties: to_node_props,
        is_fk_edge,
        constraints: rel_def.constraints.clone(),
        edge_id_types,
        source: rel_def.source.clone(),
        property_types,
        column_types: discovery.column_types.clone(),
    })
}

/// Resolve the denormalized node properties an edge should carry for one role
/// (from-side or to-side).
///
/// Two cases:
/// 1. **Coupled** — the denormalized node lives in the *same* physical table as
///    the edge (the `db::table::label` composite key matches). The edge carries
///    the node's full `from_properties`/`to_properties` directly.
/// 2. **Foreign-edge (id-via-FK)** — the node is denormalized on a *different*
///    source table but is reached through this edge. Only its `node_id` is
///    available, carried by the edge's FK column (`from_id`/`to_id`). We map the
///    node_id property name → edge FK column so the node isn't scanned separately.
///    Non-id denormalized properties (city, state, …) live in the node's source
///    table and are out of scope here (Stage 2).
fn resolve_denormalized_edge_props(
    nodes: &HashMap<String, NodeSchema>,
    composite_key: &str,
    label: &str,
    edge_fk: &Identifier,
    is_from: bool,
) -> Option<HashMap<String, String>> {
    // Case 1 (coupled): node lives on the edge's own table — composite key matches.
    // #549: route through `denorm_role_properties()` (not the raw `from_properties`/
    // `to_properties` field) so a `property_mappings`-sourced property isn't
    // silently dropped from the edge-level map when the node ALSO declares one
    // alongside its role-specific from/to maps.
    if let Some(n) = nodes.get(composite_key) {
        return n.denorm_role_properties(is_from);
    }

    // Case 2 (foreign edge): node found by label only → its table differs from the
    // edge table. Only synthesize id-via-FK mappings for genuinely denormalized
    // nodes that declare role properties; everything else keeps the legacy
    // behavior of contributing no edge-level node properties.
    let n = nodes.get(label)?;
    let role_props = if is_from {
        n.from_properties.as_ref()
    } else {
        n.to_properties.as_ref()
    };
    let has_role_props = role_props.map(|m| !m.is_empty()).unwrap_or(false);
    if !n.is_denormalized || !has_role_props {
        return None;
    }

    // Map node_id property name(s) → edge FK column(s), element-wise.
    let id_props = n.node_id.columns();
    let fk_cols = edge_fk.columns();
    if id_props.is_empty() || id_props.len() != fk_cols.len() {
        // Can't cleanly map (e.g. mismatched composite arity) — skip rather than
        // emit a wrong/phantom mapping. Avoids planner crashes on edge cases.
        return None;
    }
    Some(
        id_props
            .iter()
            .zip(fk_cols.iter())
            .map(|(p, c)| (p.to_string(), c.to_string()))
            .collect(),
    )
}

/// Build a RelationshipSchema from a StandardEdgeDefinition
fn build_standard_edge_schema(
    std_edge: &StandardEdgeDefinition,
    nodes: &HashMap<String, NodeSchema>,
    discovery: &TableDiscovery,
) -> Result<RelationshipSchema, GraphSchemaError> {
    // Build property mappings (with optional auto-discovery)
    let raw_mappings = build_property_mappings(
        std_edge.properties.clone(),
        discovery,
        std_edge.auto_discover_columns,
        &std_edge.exclude_columns,
        &std_edge.naming_convention,
    );

    let property_mappings = parse_property_mappings(raw_mappings)?;

    // Determine use_final
    let use_final = determine_use_final(std_edge.use_final, &discovery.engine);

    // Parse filter if provided
    let filter = if let Some(filter_str) = &std_edge.filter {
        Some(
            SchemaFilter::new(filter_str).map_err(|e| GraphSchemaError::ConfigReadError {
                error: format!("Invalid filter for edge '{}': {}", std_edge.type_name, e),
            })?,
        )
    } else {
        None
    };

    // Resolve from_node and to_node to table names (in case they're labels)
    // E.g., "University" label resolves to "Organisation" table
    // E.g., "City" label resolves to "Place" table
    let resolved_from_node = nodes
        .get(&std_edge.from_node)
        .map(|schema| schema.table_name.clone())
        .unwrap_or_else(|| std_edge.from_node.clone());
    let resolved_to_node = nodes
        .get(&std_edge.to_node)
        .map(|schema| schema.table_name.clone())
        .unwrap_or_else(|| std_edge.to_node.clone());

    log::debug!(
        "Resolving edge nodes: from_node='{}' -> from_table='{}', to_node='{}' -> to_table='{}'",
        std_edge.from_node,
        resolved_from_node,
        std_edge.to_node,
        resolved_to_node
    );

    // Look up denormalized node properties from NODE definitions
    // Try table-specific lookup first (composite key), then fall back to label-only
    let from_composite_key = format!(
        "{}::{}::{}",
        std_edge.database, std_edge.table, std_edge.from_node
    );
    let to_composite_key = format!(
        "{}::{}::{}",
        std_edge.database, std_edge.table, std_edge.to_node
    );

    let from_node_props = resolve_denormalized_edge_props(
        nodes,
        &from_composite_key,
        &std_edge.from_node,
        &std_edge.from_id,
        true,
    );
    let to_node_props = resolve_denormalized_edge_props(
        nodes,
        &to_composite_key,
        &std_edge.to_node,
        &std_edge.to_id,
        false,
    );

    // Detect FK-edge pattern:
    // The edge is represented by a FK column on one of the node tables.
    // - Edge table = from_node table OR to_node table
    // - No denormalized properties (from_node_props and to_node_props are None)
    //
    // This covers both:
    // 1. Self-referencing FK: from_node == to_node (e.g., parent_id in same table)
    // 2. Non-self-ref FK: from_node != to_node (e.g., orders.customer_id → customers)
    let edge_table = format!("{}.{}", std_edge.database, std_edge.table);
    let from_node_fq_table = nodes
        .get(&from_composite_key)
        .or_else(|| nodes.get(&std_edge.from_node))
        .map(|n| format!("{}.{}", n.database, n.table_name));
    let to_node_fq_table = nodes
        .get(&to_composite_key)
        .or_else(|| nodes.get(&std_edge.to_node))
        .map(|n| format!("{}.{}", n.database, n.table_name));

    let is_fk_edge = from_node_props.is_none()
        && to_node_props.is_none()
        && (from_node_fq_table.as_ref() == Some(&edge_table)
            || to_node_fq_table.as_ref() == Some(&edge_table));

    // Parse edge_id types from YAML (if provided)
    let edge_id_types = parse_edge_id_types(
        &std_edge.id_type,
        &std_edge.id_types,
        &std_edge.edge_id,
        &std_edge.type_name,
    )?;

    // Parse and validate property_types
    let property_types = parse_and_validate_property_types(
        &std_edge.property_types,
        &property_mappings,
        &std_edge.type_name,
    )?;

    Ok(RelationshipSchema {
        closed_properties: discovery.columns.is_some(),
        database: std_edge.database.clone(),
        table_name: std_edge.table.clone(),
        column_names: property_mappings
            .values()
            .flat_map(|pv| pv.get_columns())
            .collect(),
        from_node: std_edge.from_node.clone(), // 🟢 GRAPH: Store label from YAML
        to_node: std_edge.to_node.clone(),     // 🟢 GRAPH: Store label from YAML
        from_node_table: resolved_from_node,   // 🔵 RELATIONAL: Resolved table name
        to_node_table: resolved_to_node,       // 🔵 RELATIONAL: Resolved table name
        from_id: std_edge.from_id.clone(),
        to_id: std_edge.to_id.clone(),
        from_node_id_dtype: parts_dtype(&discovered_id_part_types(discovery, &std_edge.from_id)),
        to_node_id_dtype: parts_dtype(&discovered_id_part_types(discovery, &std_edge.to_id)),
        from_node_id_part_types: id_part_types(discovery, &std_edge.from_id.columns()),
        to_node_id_part_types: id_part_types(discovery, &std_edge.to_id.columns()),
        property_mappings,
        view_parameters: std_edge.view_parameters.clone(),
        engine: discovery.engine.clone(),
        use_final,
        filter,
        edge_id: std_edge.edge_id.clone(),
        type_column: None,
        from_label_column: None,
        to_label_column: None,
        from_label_values: None,
        to_label_values: None,
        from_node_properties: from_node_props,
        to_node_properties: to_node_props,
        is_fk_edge,
        constraints: std_edge.constraints.clone(),
        edge_id_types,
        source: std_edge.source.clone(),
        property_types,
        column_types: discovery.column_types.clone(),
    })
}

/// Build RelationshipSchemas from a PolymorphicEdgeDefinition (one per type_value)
///
/// Supports two patterns:
/// 1. Full polymorphic: from_label_column + to_label_column + type_column
/// 2. Fixed-endpoint: from_node/to_node for fixed sides, label_column for polymorphic side
fn build_polymorphic_edge_schemas(
    poly_edge: &PolymorphicEdgeDefinition,
    discovery: &TableDiscovery,
) -> Result<Vec<(String, RelationshipSchema)>, GraphSchemaError> {
    let property_mappings = parse_property_mappings(build_property_mappings(
        poly_edge.properties.clone(),
        discovery,
        poly_edge.auto_discover_columns,
        &poly_edge.exclude_columns,
        &poly_edge.naming_convention,
    ))?;

    // Determine use_final
    let use_final = determine_use_final(poly_edge.use_final, &discovery.engine);

    // Parse filter if provided
    let filter = if let Some(filter_str) = &poly_edge.filter {
        Some(
            SchemaFilter::new(filter_str).map_err(|e| GraphSchemaError::ConfigReadError {
                error: format!("Invalid filter for polymorphic edge: {}", e),
            })?,
        )
    } else {
        None
    };

    // Determine node types - fixed or polymorphic ($any)
    let from_node = poly_edge
        .from_node
        .clone()
        .unwrap_or_else(|| "$any".to_string());
    let to_node = poly_edge
        .to_node
        .clone()
        .unwrap_or_else(|| "$any".to_string());

    let mut results = Vec::new();

    for type_val in &poly_edge.type_values {
        let rel_schema = RelationshipSchema {
            column_types: discovery.column_types.clone(),
            closed_properties: discovery.columns.is_some(),
            database: poly_edge.database.clone(),
            table_name: poly_edge.table.clone(),
            column_names: property_mappings
                .values()
                .flat_map(|pv| pv.get_columns())
                .collect(),
            from_node: from_node.clone(), // 🟢 GRAPH: Label or "$any"
            to_node: to_node.clone(),     // 🟢 GRAPH: Label or "$any"
            from_node_table: from_node.clone(), // 🔵 RELATIONAL: Same as label for polymorphic
            to_node_table: to_node.clone(), // 🔵 RELATIONAL: Same as label for polymorphic
            from_id: poly_edge.from_id.clone(),
            to_id: poly_edge.to_id.clone(),
            from_node_id_dtype: parts_dtype(&discovered_id_part_types(
                discovery,
                &poly_edge.from_id,
            )),
            to_node_id_dtype: parts_dtype(&discovered_id_part_types(discovery, &poly_edge.to_id)),
            from_node_id_part_types: id_part_types(discovery, &poly_edge.from_id.columns()),
            to_node_id_part_types: id_part_types(discovery, &poly_edge.to_id.columns()),
            property_mappings: property_mappings.clone(),
            view_parameters: poly_edge.view_parameters.clone(),
            engine: discovery.engine.clone(),
            use_final,
            filter: filter.clone(),
            edge_id: poly_edge.edge_id.clone(),
            type_column: poly_edge.type_column.clone(),
            from_label_column: poly_edge.from_label_column.clone(),
            to_label_column: poly_edge.to_label_column.clone(),
            from_label_values: poly_edge.from_label_values.clone(),
            to_label_values: poly_edge.to_label_values.clone(),
            from_node_properties: None,
            to_node_properties: None,
            is_fk_edge: false, // Polymorphic edges are never FK-edge pattern
            constraints: poly_edge.constraints.clone(),
            edge_id_types: None,
            source: None, // Polymorphic edges don't currently support source: URI
            property_types: HashMap::new(),
        };
        // Use simple key (just the type name) for polymorphic edges.
        // Composite keys like "AUTHORED::$any::$any" cause issues downstream because $any
        // is a sentinel, not a concrete node type. Since polymorphic edges are disambiguated
        // by type_column/from_label_column/to_label_column at query time, a simple key suffices.
        results.push((type_val.clone(), rel_schema));
    }

    Ok(results)
}

/// One segment of a plain (unquoted) SQL identifier:
/// `[A-Za-z_][A-Za-z0-9_]*`.
fn plain_identifier_segment(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A segment of a name as ClickHouse reads it bare after a dot: a plain
/// identifier, or one that starts with a digit (`2024_users`).
fn bare_name_segment(s: &str) -> bool {
    s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && s.chars().any(|c| c.is_ascii_alphabetic() || c == '_')
}

/// A segment the schema already quotes (`` `my-users` ``): one back-quoted
/// name, with nothing in it that could end the quoting.
fn quoted_name_segment(s: &str) -> bool {
    s.strip_prefix('`')
        .and_then(|s| s.strip_suffix('`'))
        .is_some_and(|name| {
            !name.is_empty() && !name.contains(|c: char| c == '`' || c == '\\' || c.is_control())
        })
}

/// The dot-separated segments of a name; a dot inside back quotes is the
/// name's own.
fn name_segments(s: &str) -> Vec<&str> {
    let mut quoted = false;
    s.split(|c: char| {
        quoted ^= c == '`';
        c == '.' && !quoted
    })
    .collect()
}

/// A SQL identifier, possibly dotted: each segment a bare name or one the
/// schema quotes. Dotted is how Unity Catalog writes a database
/// (`workspace.social`); empty segments (`a..b`, `.a`, `a.`) are refused.
fn plain_sql_identifier(s: &str) -> bool {
    name_segments(s)
        .into_iter()
        .all(|segment| bare_name_segment(segment) || quoted_name_segment(segment))
}

/// One dot-separated segment of a table name as emitted bare into
/// SQL: a plain identifier, possibly carrying `{param}` placeholders
/// whose names are plain identifiers (parameterized views). A
/// digit-leading run is fine only mid-segment after a placeholder
/// (e.g. `t{param}2`), never as the segment's first token.
fn plain_table_segment(segment: &str) -> bool {
    if segment.is_empty() {
        return false;
    }
    let mut rest = segment;
    let mut any_plain = false;
    let mut first = true;
    while !rest.is_empty() {
        if let Some(after_open) = rest.strip_prefix('{') {
            match after_open.find('}') {
                Some(end) if plain_identifier_segment(&after_open[..end]) => {
                    rest = &after_open[end + 1..];
                    first = false;
                }
                _ => return false,
            }
        } else {
            let end = rest
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(rest.len());
            let token = &rest[..end];
            let valid = plain_identifier_segment(token)
                || (!first
                    && !token.is_empty()
                    && token.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'));
            if !valid {
                return false;
            }
            any_plain = true;
            first = false;
            rest = &rest[end..];
        }
    }
    any_plain || segment.starts_with('{')
}

/// A table name as emitted bare into SQL: dot-separated segments
/// (see [`plain_table_segment`]), or segments the schema quotes. Anything
/// else — spaces, punctuation, a quote left open — is SQL syntax, not a name.
fn plain_table_name(s: &str) -> bool {
    name_segments(s).into_iter().all(|segment| {
        plain_table_segment(segment) || bare_name_segment(segment) || quoted_name_segment(segment)
    })
}

impl GraphSchemaConfig {
    /// Load graph schema configuration from a YAML file
    pub fn from_yaml_file<P: AsRef<Path>>(path: P) -> Result<Self, GraphSchemaError> {
        let contents = fs::read_to_string(path).map_err(|e| GraphSchemaError::ConfigReadError {
            error: e.to_string(),
        })?;

        Self::from_yaml_str(&contents)
    }

    /// Parse graph schema configuration from YAML string
    pub fn from_yaml_str(yaml: &str) -> Result<Self, GraphSchemaError> {
        serde_yaml::from_str(yaml).map_err(|e| GraphSchemaError::ConfigParseError {
            error: e.to_string(),
        })
    }

    /// Basic validation of the schema configuration
    pub fn validate(&self) -> Result<(), GraphSchemaError> {
        // Check that we have at least one node
        if self.graph_schema.nodes.is_empty() {
            return Err(GraphSchemaError::InvalidConfig {
                message: "Schema must contain at least one node definition".to_string(),
            });
        }

        // Security: `database`/`table` are emitted bare into generated
        // SQL (`FROM db.table`), so they must be plain identifiers (a
        // table may carry `{param}` placeholders of plain identifiers)
        // — anything else is authored SQL syntax, not a name.
        for node in &self.graph_schema.nodes {
            if !node.database.is_empty() && !plain_sql_identifier(&node.database) {
                return Err(GraphSchemaError::InvalidConfig {
                    message: format!(
                        "Node '{}' database '{}' is not a plain identifier",
                        node.label, node.database
                    ),
                });
            }
            if !plain_table_name(&node.table) {
                return Err(GraphSchemaError::InvalidConfig {
                    message: format!(
                        "Node '{}' table '{}' is not a plain identifier",
                        node.label, node.table
                    ),
                });
            }
        }
        for rel in &self.graph_schema.relationships {
            if !rel.database.is_empty() && !plain_sql_identifier(&rel.database) {
                return Err(GraphSchemaError::InvalidConfig {
                    message: format!(
                        "Relationship '{}' database '{}' is not a plain identifier",
                        rel.type_name, rel.database
                    ),
                });
            }
            if !plain_table_name(&rel.table) {
                return Err(GraphSchemaError::InvalidConfig {
                    message: format!(
                        "Relationship '{}' table '{}' is not a plain identifier",
                        rel.type_name, rel.table
                    ),
                });
            }
        }

        // Validate polymorphic node configurations (label_column + label_value consistency)
        self.validate_polymorphic_nodes()?;

        // Check for duplicate node labels ON THE SAME TABLE
        // Same label on different tables is allowed (multi-table denormalization)
        let mut seen_table_labels = std::collections::HashSet::new();
        for node in &self.graph_schema.nodes {
            let table_label_key = format!("{}::{}::{}", node.database, node.table, node.label);
            if !seen_table_labels.insert(table_label_key) {
                return Err(GraphSchemaError::InvalidConfig {
                    message: format!(
                        "Duplicate node label '{}' on same table '{}.{}'",
                        node.label, node.database, node.table
                    ),
                });
            }
        }

        // Check for duplicate relationship types
        let mut seen_types = std::collections::HashSet::new();
        for rel in &self.graph_schema.relationships {
            if !seen_types.insert(&rel.type_name) {
                return Err(GraphSchemaError::InvalidConfig {
                    message: format!("Duplicate relationship type: {}", rel.type_name),
                });
            }
        }

        // Note: With composite keys (TYPE::FROM::TO), multiple relationships with
        // the same type name are allowed and differentiated by from/to nodes.
        // No need to check for duplicate edge types.

        // Validate denormalized nodes (node.table == edge.table)
        self.validate_denormalized_nodes()?;

        // Validate polymorphic edges
        self.validate_polymorphic_edges()?;

        // Validate edge constraints
        self.validate_edge_constraints()?;

        Ok(())
    }

    /// Validate polymorphic node configurations (label_column/label_value consistency)
    fn validate_polymorphic_nodes(&self) -> Result<(), GraphSchemaError> {
        for node in &self.graph_schema.nodes {
            // If label_column is specified, label_value MUST also be specified
            if let Some(ref label_col) = node.label_column {
                if label_col.is_empty() {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: format!(
                            "Node '{}': label_column cannot be empty. Remove it or provide a valid column name.",
                            node.label
                        ),
                    });
                }

                if node.label_value.is_none()
                    || node.label_value.as_ref().is_none_or(|v| v.is_empty())
                {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: format!(
                            "Node '{}': label_column '{}' requires label_value to be specified. \
                            This value identifies which rows represent this node type.",
                            node.label, label_col
                        ),
                    });
                }
            }

            // If label_value is specified, label_column MUST also be specified
            if let Some(ref label_val) = node.label_value {
                if label_val.is_empty() {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: format!(
                            "Node '{}': label_value cannot be empty. Remove it or provide a valid discriminator value.",
                            node.label
                        ),
                    });
                }

                if node.label_column.is_none()
                    || node.label_column.as_ref().is_none_or(|c| c.is_empty())
                {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: format!(
                            "Node '{}': label_value '{}' requires label_column to be specified. \
                            This column contains the discriminator values.",
                            node.label, label_val
                        ),
                    });
                }
            }
        }

        Ok(())
    }

    /// Validate denormalized node configurations
    fn validate_denormalized_nodes(&self) -> Result<(), GraphSchemaError> {
        // Build a map of (database, table) -> node definition for quick lookup
        let mut node_by_table: HashMap<(String, String), &NodeDefinition> = HashMap::new();
        for node in &self.graph_schema.nodes {
            let key = (node.database.clone(), node.table.clone());
            node_by_table.insert(key, node);
        }

        // Check standard edges - verify that denormalized nodes have properties defined on NODE
        for edge in &self.graph_schema.edges {
            if let EdgeDefinition::Standard(std_edge) = edge {
                let edge_table_key = (std_edge.database.clone(), std_edge.table.clone());

                // Look up both node definitions
                let from_node_def = node_by_table
                    .get(&edge_table_key)
                    .filter(|n| n.label == std_edge.from_node);
                let to_node_def = node_by_table
                    .get(&edge_table_key)
                    .filter(|n| n.label == std_edge.to_node);

                // FK-edge pattern: edge table = from_node OR to_node table,
                // with NO denormalized properties on either side
                let has_any_node_props = from_node_def
                    .map(|n| n.from_node_properties.is_some() || n.to_node_properties.is_some())
                    .unwrap_or(false)
                    || to_node_def
                        .map(|n| n.from_node_properties.is_some() || n.to_node_properties.is_some())
                        .unwrap_or(false);

                let is_fk_edge =
                    (from_node_def.is_some() || to_node_def.is_some()) && !has_any_node_props;

                // Check if from_node shares the same table
                if let Some(from_node_def) = from_node_def {
                    if !is_fk_edge {
                        // Denormalized pattern - must have from_node_properties
                        let has_from_props = matches!(
                            &from_node_def.from_node_properties,
                            Some(props) if !props.is_empty()
                        );
                        if !has_from_props {
                            return Err(GraphSchemaError::InvalidConfig {
                                message: format!(
                                    "Node '{}' is denormalized in edge '{}' (shares table '{}') but missing from_node_properties on node definition",
                                    std_edge.from_node, std_edge.type_name, std_edge.table
                                ),
                            });
                        }
                    }
                    // FK-edge pattern is valid without denormalized properties
                }

                // Check if to_node shares the same table
                if let Some(to_node_def) = to_node_def {
                    if !is_fk_edge {
                        // Denormalized pattern - must have to_node_properties
                        let has_to_props = matches!(
                            &to_node_def.to_node_properties,
                            Some(props) if !props.is_empty()
                        );
                        if !has_to_props {
                            return Err(GraphSchemaError::InvalidConfig {
                                message: format!(
                                    "Node '{}' is denormalized in edge '{}' (shares table '{}') but missing to_node_properties on node definition",
                                    std_edge.to_node, std_edge.type_name, std_edge.table
                                ),
                            });
                        }
                    }
                    // FK-edge pattern is valid without denormalized properties
                }

                // #1038: For a denormalized SELF-LOOP node (from_node == to_node
                // sharing the edge table), the from_node_properties and
                // to_node_properties key sets must be identical. The swap-branch
                // re-key logic (cte_extraction.rs) maps each role's property to
                // the opposite role's canonical key; a property present in only
                // ONE direction's map has no opposite-role key, so on reverse
                // (swapped-orientation) rows it silently resolves to empty
                // (ground rule #1: fail loud, not silent-wrong). Reject the
                // asymmetric key set at schema-load instead.
                if !is_fk_edge && std_edge.from_node == std_edge.to_node {
                    if let Some(node_def) = from_node_def {
                        let from_keys: std::collections::BTreeSet<&str> = node_def
                            .from_node_properties
                            .iter()
                            .flat_map(|m| m.keys().map(String::as_str))
                            .collect();
                        let to_keys: std::collections::BTreeSet<&str> = node_def
                            .to_node_properties
                            .iter()
                            .flat_map(|m| m.keys().map(String::as_str))
                            .collect();
                        if from_keys != to_keys {
                            let only_from: Vec<&str> =
                                from_keys.difference(&to_keys).copied().collect();
                            let only_to: Vec<&str> =
                                to_keys.difference(&from_keys).copied().collect();
                            return Err(GraphSchemaError::InvalidConfig {
                                message: format!(
                                    "Denormalized self-loop node '{}' in edge '{}' (shares table '{}') has asymmetric \
                                     from_node_properties/to_node_properties key sets \
                                     (only in from: {:?}, only in to: {:?}); the two role maps must expose the \
                                     same property keys or reverse-orientation rows would silently resolve those \
                                     properties to empty",
                                    std_edge.from_node,
                                    std_edge.type_name,
                                    std_edge.table,
                                    only_from,
                                    only_to,
                                ),
                            });
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Validate polymorphic edge configurations
    fn validate_polymorphic_edges(&self) -> Result<(), GraphSchemaError> {
        for edge in &self.graph_schema.edges {
            if let EdgeDefinition::Polymorphic(poly_edge) = edge {
                // Validate source node specification
                // Must have exactly one of: from_label_column OR from_node
                let has_from_label = poly_edge
                    .from_label_column
                    .as_ref()
                    .is_some_and(|s| !s.is_empty());
                let has_from_node = poly_edge.from_node.as_ref().is_some_and(|s| !s.is_empty());

                if has_from_label && has_from_node {
                    return Err(GraphSchemaError::InvalidConfig {
                        message:
                            "Polymorphic edge cannot have both from_label_column and from_node"
                                .to_string(),
                    });
                }
                if !has_from_label && !has_from_node {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: "Polymorphic edge requires either from_label_column or from_node"
                            .to_string(),
                    });
                }

                // Validate target node specification
                // Must have exactly one of: to_label_column OR to_node
                let has_to_label = poly_edge
                    .to_label_column
                    .as_ref()
                    .is_some_and(|s| !s.is_empty());
                let has_to_node = poly_edge.to_node.as_ref().is_some_and(|s| !s.is_empty());

                if has_to_label && has_to_node {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: "Polymorphic edge cannot have both to_label_column and to_node"
                            .to_string(),
                    });
                }
                if !has_to_label && !has_to_node {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: "Polymorphic edge requires either to_label_column or to_node"
                            .to_string(),
                    });
                }

                // Validate type_column: required if multiple type_values, optional if single
                let has_type_column = poly_edge
                    .type_column
                    .as_ref()
                    .is_some_and(|s| !s.is_empty());
                if poly_edge.type_values.len() > 1 && !has_type_column {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: "Polymorphic edge with multiple type_values requires type_column"
                            .to_string(),
                    });
                }

                // Require type_values (no auto-discovery for production)
                if poly_edge.type_values.is_empty() {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: "Polymorphic edge requires non-empty type_values list (e.g., [\"FOLLOWS\", \"LIKES\"])".to_string(),
                    });
                }

                // Validate edge_id if present
                if let Some(Identifier::Composite(cols)) = &poly_edge.edge_id {
                    if cols.is_empty() {
                        return Err(GraphSchemaError::InvalidConfig {
                            message: "Composite edge_id cannot be empty array".to_string(),
                        });
                    }
                }
            }
        }

        Ok(())
    }

    /// Validate edge constraint expressions
    /// Warns if the bound constraint reads neither end (#1402: parsed, so a
    /// literal `'from.x'` warns and a constant constraint is a `filter:`).
    /// An unparseable constraint keeps the older substring warning.
    fn validate_edge_constraints(&self) -> Result<(), GraphSchemaError> {
        use crate::bound_plan::types::VarId;
        use crate::query_planner::logical_expr::LogicalExpr;
        // Whether the constraint, bound as Cypher over two dummy ends,
        // reads a property of either; `None` when it does not bind.
        let reads_end = |text: &str| -> Option<bool> {
            let (from, to) = (VarId(0), VarId(1));
            let bound = crate::bound_plan::bind_edge_constraint(text, from, to).ok()?;
            let mut reads = false;
            crate::bound_plan::visit(&bound, &mut |e| {
                if let LogicalExpr::PropertyAccessExp(pa) = e {
                    if pa.table_alias.0 == from.name() || pa.table_alias.0 == to.name() {
                        reads = true;
                    }
                }
            });
            Some(reads)
        };
        let warn = |kind: &str, name: &str, text: &str| match reads_end(text) {
            Some(true) => {}
            Some(false) => {
                log::warn!(
                    "⚠️  {kind} '{name}': constraints field '{text}' reads neither \
                     'from' nor 'to' as Cypher. \
                     Did you mean to use the 'filter' field instead?"
                );
            }
            None => {
                if !text.contains("from.") && !text.contains("to.") {
                    log::warn!(
                        "⚠️  {kind} '{name}': constraints field '{text}' doesn't contain 'from.' or 'to.' references. \
                         Did you mean to use the 'filter' field instead?"
                    );
                }
            }
        };
        // Check legacy relationships
        for rel in &self.graph_schema.relationships {
            if let Some(ref constraint_expr) = rel.constraints {
                warn("Relationship", &rel.type_name, constraint_expr);
            }
        }

        // Check standard edges
        for edge in &self.graph_schema.edges {
            match edge {
                EdgeDefinition::Standard(std_edge) => {
                    if let Some(ref constraint_expr) = std_edge.constraints {
                        warn("Edge", &std_edge.type_name, constraint_expr);
                    }
                }
                EdgeDefinition::Polymorphic(poly_edge) => {
                    if let Some(ref constraint_expr) = poly_edge.constraints {
                        warn("Polymorphic edge", "", constraint_expr);
                    }
                }
            }
        }

        Ok(())
    }

    /// Validate configuration against ClickHouse schema
    pub async fn validate_schema(
        &self,
        _validator: &mut SchemaValidator,
    ) -> Result<(), GraphSchemaError> {
        // For now, just do basic structural validation
        // In the future, this could validate against ClickHouse schema
        self.validate()
    }

    /// The tables whose columns this schema asks to discover
    /// (`auto_discover_columns: true`), in definition order.
    pub fn column_discovery_targets(&self) -> Vec<ColumnDiscoveryTarget> {
        self.discovery_targets(true)
    }

    /// Every table the schema reads, once each, in definition order: the
    /// tables whose column *types* a loader reads where it can
    /// (docs/design/VALUE_TYPES.md T1). Reading a table's types does not
    /// make its columns properties; only `auto_discover_columns` does.
    pub fn type_discovery_targets(&self) -> Vec<ColumnDiscoveryTarget> {
        let mut seen = std::collections::HashSet::new();
        self.discovery_targets(false)
            .into_iter()
            .filter(|t| seen.insert((t.database.clone(), t.table.clone(), t.source.clone())))
            .collect()
    }

    fn discovery_targets(&self, only_discovering: bool) -> Vec<ColumnDiscoveryTarget> {
        let gs = &self.graph_schema;
        let nodes = gs
            .nodes
            .iter()
            .filter(|n| !only_discovering || n.auto_discover_columns)
            .map(|n| {
                (
                    format!("node '{}'", n.label),
                    &n.database,
                    &n.table,
                    &n.source,
                )
            });
        let relationships = gs
            .relationships
            .iter()
            .filter(|r| !only_discovering || r.auto_discover_columns)
            .map(|r| {
                (
                    format!("relationship '{}'", r.type_name),
                    &r.database,
                    &r.table,
                    &r.source,
                )
            });
        let edges = gs.edges.iter().filter_map(|e| match e {
            EdgeDefinition::Standard(e) if !only_discovering || e.auto_discover_columns => Some((
                format!("edge '{}'", e.type_name),
                &e.database,
                &e.table,
                &e.source,
            )),
            EdgeDefinition::Polymorphic(e) if !only_discovering || e.auto_discover_columns => {
                Some((polymorphic_edge_owner(e), &e.database, &e.table, &None))
            }
            _ => None,
        });
        nodes
            .chain(relationships)
            .chain(edges)
            .map(|(owner, database, table, source)| ColumnDiscoveryTarget {
                owner,
                database: database.clone(),
                table: table.clone(),
                source: source.clone(),
            })
            .collect()
    }

    /// Convert to GraphSchema without a database connection.
    ///
    /// Fails when the schema asks to discover columns (`auto_discover_columns`),
    /// since its properties are then the table's columns, which only a
    /// connection can read: use `to_graph_schema_with_columns()` or
    /// `to_graph_schema_with_client()`.
    pub fn to_graph_schema(&self) -> Result<GraphSchema, GraphSchemaError> {
        self.build_graph_schema(
            Columns::Discovered(&DiscoveredColumns::default()),
            &HashMap::new(),
        )
    }

    /// Convert to GraphSchema with the columns read for every
    /// `column_discovery_targets()` entry.
    pub fn to_graph_schema_with_columns(
        &self,
        columns: &DiscoveredColumns,
    ) -> Result<GraphSchema, GraphSchemaError> {
        self.build_graph_schema(Columns::Discovered(columns), &HashMap::new())
    }

    /// Convert to GraphSchema from the declared `property_mappings` alone,
    /// leaving out what `auto_discover_columns` would add. Only for structural
    /// checks without a connection (`cg schema validate`): the result does not
    /// have the properties queries see.
    pub fn to_graph_schema_declared_only(&self) -> Result<GraphSchema, GraphSchemaError> {
        self.build_graph_schema(Columns::DeclaredOnly, &HashMap::new())
    }

    /// Convert to GraphSchema with auto-discovery and engine detection
    ///
    /// Reads the columns of every `column_discovery_targets()` entry and the
    /// engine of every table (for automatic FINAL) through `client`.
    pub async fn to_graph_schema_with_client(
        &self,
        client: &clickhouse::Client,
    ) -> Result<GraphSchema, GraphSchemaError> {
        use super::column_info::{query_table_column_info, query_tables_column_info};
        use super::engine_detection::detect_table_engine;

        self.validate()?;

        let mut columns = DiscoveredColumns::default();
        for target in self.column_discovery_targets() {
            if columns.contains(&target.database, &target.table) {
                continue;
            }
            let info = query_table_column_info(client, &target.database, &target.table)
                .await
                .map_err(|e| GraphSchemaError::ConfigReadError {
                    error: format!("Failed to query columns for {}: {}", target.owner, e),
                })?;
            columns.insert(&target.database, &target.table, info);
        }

        // VALUE_TYPES.md T1: the column types of every other table, in one
        // read. A table that cannot be read keeps unknown types (today's SQL),
        // so a failure here is logged, not an error.
        let mut others: Vec<(String, String)> = Vec::new();
        for target in self.type_discovery_targets() {
            let key = (target.database, target.table);
            if !columns.contains(&key.0, &key.1) && !others.contains(&key) {
                others.push(key);
            }
        }
        match query_tables_column_info(client, &others).await {
            Ok(found) => {
                for ((database, table), info) in found {
                    columns.insert(&database, &table, info);
                }
            }
            Err(e) => log::warn!(
                "Could not read the column types of the schema's tables; \
                 they stay unknown: {}",
                e
            ),
        }

        let mut engines = HashMap::new();
        for (database, table) in self.tables() {
            let key = (database.to_string(), table.to_string());
            if engines.contains_key(&key) {
                continue;
            }
            if let Ok(engine) = detect_table_engine(client, database, table).await {
                engines.insert(key, engine);
            }
        }

        self.build_graph_schema(Columns::Discovered(&columns), &engines)
    }

    /// Every table the schema reads, as `(database, table)`.
    fn tables(&self) -> Vec<(&str, &str)> {
        let gs = &self.graph_schema;
        let nodes = gs
            .nodes
            .iter()
            .map(|n| (n.database.as_str(), n.table.as_str()));
        let relationships = gs
            .relationships
            .iter()
            .map(|r| (r.database.as_str(), r.table.as_str()));
        let edges = gs.edges.iter().map(|e| match e {
            EdgeDefinition::Standard(e) => (e.database.as_str(), e.table.as_str()),
            EdgeDefinition::Polymorphic(e) => (e.database.as_str(), e.table.as_str()),
        });
        nodes.chain(relationships).chain(edges).collect()
    }

    /// The discovery data for one schema element's table.
    #[allow(clippy::too_many_arguments)]
    fn table_discovery(
        owner: &str,
        database: &str,
        table: &str,
        auto_discover: bool,
        view_parameters: &Option<Vec<String>>,
        declared_types: &HashMap<String, String>,
        columns: Columns<'_>,
        engines: &HashMap<(String, String), TableEngine>,
    ) -> Result<TableDiscovery, GraphSchemaError> {
        let engine = engines
            .get(&(database.to_string(), table.to_string()))
            .cloned();
        let discovered = match columns {
            Columns::Discovered(columns) if auto_discover => {
                let Some(found) = columns.get(database, table) else {
                    return Err(GraphSchemaError::InvalidConfig {
                        message: format!(
                            "{} sets auto_discover_columns: true, so its properties are the \
                             columns of `{}`.`{}`, which can only be read through a database \
                             connection. Load this schema with one (the server with ClickHouse, \
                             embedded chdb, or a remote ClickHouse), or declare its \
                             property_mappings instead.",
                            owner, database, table
                        ),
                    });
                };
                if found.is_empty() {
                    let why = if view_parameters.as_ref().is_some_and(|p| !p.is_empty()) {
                        "it is a parameterized view (view_parameters), whose columns \
                         ClickHouse does not list; declare its property_mappings instead"
                    } else {
                        "the table does not exist, or this user cannot see its columns"
                    };
                    return Err(GraphSchemaError::InvalidConfig {
                        message: format!(
                            "{} sets auto_discover_columns: true, but no columns were found \
                             for `{}`.`{}`: {}",
                            owner, database, table, why
                        ),
                    });
                }
                Some(found)
            }
            Columns::Discovered(_) | Columns::DeclaredOnly => None,
        };
        // The column types are kept for every element (VALUE_TYPES.md T1),
        // but only an `auto_discover_columns` element gets its properties,
        // and its `node_id.dtype` (Bolt `id()` decoding), from them.
        let mut column_types: HashMap<String, KeyPartType> = match columns {
            Columns::Discovered(columns) => columns
                .get(database, table)
                .unwrap_or_default()
                .iter()
                .map(|c| (c.name.clone(), KeyPartType::parse(&c.data_type)))
                .collect(),
            Columns::DeclaredOnly => HashMap::new(),
        };
        // Declared types: a type spelling each; a column of the table where
        // its columns were read (offline, a typo cannot be told from a
        // column).
        let read = !column_types.is_empty();
        let mut declared: Vec<(&String, &String)> = declared_types.iter().collect();
        declared.sort();
        for (column, ty) in declared {
            if !crate::graph_catalog::schema_types::is_column_type_spelling(ty) {
                return Err(GraphSchemaError::InvalidConfig {
                    message: format!(
                        "{} declares column_types '{}' for column '{}', which is not a \
                         column type (e.g. UInt64, String, Date, DateTime64(3))",
                        owner, ty, column
                    ),
                });
            }
            if read && !column_types.contains_key(column) {
                return Err(GraphSchemaError::InvalidConfig {
                    message: format!(
                        "{} declares column_types for '{}', which `{}`.`{}` has no column of",
                        owner, column, database, table
                    ),
                });
            }
            column_types.insert(column.clone(), KeyPartType::parse(ty));
        }
        Ok(TableDiscovery {
            columns: discovered.map(|c| c.iter().map(|c| c.name.clone()).collect()),
            column_info: discovered.map(|c| {
                c.iter()
                    .map(|c| (c.name.clone(), c.data_type.clone()))
                    .collect()
            }),
            column_types,
            engine,
        })
    }

    fn build_graph_schema(
        &self,
        columns: Columns<'_>,
        engines: &HashMap<(String, String), TableEngine>,
    ) -> Result<GraphSchema, GraphSchemaError> {
        self.validate()?;

        let mut nodes = HashMap::new();
        let mut relationships = HashMap::new();

        // Store with BOTH composite key (table::label) AND label-only for backward compat
        for node_def in &self.graph_schema.nodes {
            let discovery = Self::table_discovery(
                &format!("node '{}'", node_def.label),
                &node_def.database,
                &node_def.table,
                node_def.auto_discover_columns,
                &node_def.view_parameters,
                &node_def.column_types,
                columns,
                engines,
            )?;
            let node_schema = build_node_schema(node_def, &discovery)?;
            // Composite key for table-specific lookup
            let composite_key = format!(
                "{}::{}::{}",
                node_def.database, node_def.table, node_def.label
            );
            nodes.insert(composite_key, node_schema.clone());
            // Label-only key for backward compat (last one wins if duplicates)
            nodes.insert(node_def.label.clone(), node_schema);
        }

        // Get default node type for legacy relationship definitions
        let default_node_type = self
            .graph_schema
            .nodes
            .first()
            .map(|n| n.label.clone())
            .unwrap_or_else(|| "Unknown".to_string());

        for rel_def in &self.graph_schema.relationships {
            let discovery = Self::table_discovery(
                &format!("relationship '{}'", rel_def.type_name),
                &rel_def.database,
                &rel_def.table,
                rel_def.auto_discover_columns,
                &rel_def.view_parameters,
                &rel_def.column_types,
                columns,
                engines,
            )?;
            let rel_schema =
                build_relationship_schema(rel_def, &default_node_type, &nodes, &discovery)?;
            // Register with composite key: TYPE::FROM::TO
            let composite_key = GraphSchema::make_rel_composite_key(
                &rel_def.type_name,
                &rel_schema.from_node,
                &rel_schema.to_node,
            );
            relationships.insert(composite_key, rel_schema);
        }

        for edge_def in &self.graph_schema.edges {
            match edge_def {
                EdgeDefinition::Standard(std_edge) => {
                    let discovery = Self::table_discovery(
                        &format!("edge '{}'", std_edge.type_name),
                        &std_edge.database,
                        &std_edge.table,
                        std_edge.auto_discover_columns,
                        &std_edge.view_parameters,
                        &std_edge.column_types,
                        columns,
                        engines,
                    )?;
                    let rel_schema = build_standard_edge_schema(std_edge, &nodes, &discovery)?;
                    // Register with composite key: TYPE::FROM::TO
                    let composite_key = GraphSchema::make_rel_composite_key(
                        &std_edge.type_name,
                        &rel_schema.from_node,
                        &rel_schema.to_node,
                    );
                    log::debug!(
                        "📋 config::to_graph_schema: Inserting edge with composite_key='{}'",
                        composite_key
                    );
                    relationships.insert(composite_key, rel_schema);
                }
                EdgeDefinition::Polymorphic(poly_edge) => {
                    let discovery = Self::table_discovery(
                        &polymorphic_edge_owner(poly_edge),
                        &poly_edge.database,
                        &poly_edge.table,
                        poly_edge.auto_discover_columns,
                        &poly_edge.view_parameters,
                        &poly_edge.column_types,
                        columns,
                        engines,
                    )?;
                    let poly_schemas = build_polymorphic_edge_schemas(poly_edge, &discovery)?;
                    for (type_name, rel_schema) in poly_schemas {
                        if relationships.contains_key(&type_name) {
                            log::warn!(
                                "⚠️ Schema collision: polymorphic edge '{}' overwrites existing \
                                 standard edge with the same type name. Mixing polymorphic and \
                                 standard edges with the same type is not supported.",
                                type_name
                            );
                        }
                        relationships.insert(type_name, rel_schema);
                    }
                }
            }
        }

        // P-4c S8b: every definition of each label (a label may be embedded
        // in several tables), which the label-only key below keeps one of.
        let mut definitions: BTreeMap<String, Vec<NodeSchema>> = BTreeMap::new();
        for node_def in &self.graph_schema.nodes {
            let key = format!(
                "{}::{}::{}",
                node_def.database, node_def.table, node_def.label
            );
            if let Some(ns) = nodes.get(&key) {
                definitions
                    .entry(node_def.label.clone())
                    .or_default()
                    .push(ns.clone());
            }
        }

        // Strip composite node keys (db::table::label) — only needed during build-time
        // for denormalized edge property resolution. Runtime uses simple label keys only.
        let nodes: HashMap<String, NodeSchema> = nodes
            .into_iter()
            .filter(|(k, _)| !k.contains("::"))
            .collect();

        // Resolve vector index definitions against node schemas
        let vector_indexes = resolve_vector_indexes(&self.graph_schema.vector_indexes, &nodes)?;

        // Resolve fulltext index definitions against node schemas
        let fulltext_indexes =
            resolve_fulltext_indexes(&self.graph_schema.fulltext_indexes, &nodes)?;

        let mut schema = GraphSchema::build_with_indexes(
            1,
            "default".to_string(),
            nodes,
            relationships,
            vector_indexes,
            fulltext_indexes,
        );
        schema.set_node_definitions(definitions);
        schema.set_union_labels(self.union_labels()?);
        Ok(schema)
    }

    /// The schema's union labels ([`UnionLabelDefinition`]), each of its
    /// node labels; refused: a union label named as a node label or defined
    /// twice, a member that is no node label, a union of none, a
    /// relationship end that names one.
    fn union_labels(
        &self,
    ) -> Result<
        std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
        GraphSchemaError,
    > {
        let invalid = |message: String| GraphSchemaError::InvalidConfig { message };
        let def = &self.graph_schema;
        let node_labels: std::collections::BTreeSet<&str> =
            def.nodes.iter().map(|n| n.label.as_str()).collect();
        let mut out = std::collections::BTreeMap::new();
        for u in &def.union_labels {
            if node_labels.contains(u.label.as_str()) {
                return Err(invalid(format!(
                    "union label `{}` is also a node label: a union label has no table of its own",
                    u.label
                )));
            }
            if u.labels.is_empty() {
                return Err(invalid(format!("union label `{}` has no labels", u.label)));
            }
            for member in &u.labels {
                if !node_labels.contains(member.as_str()) {
                    return Err(invalid(format!(
                        "union label `{}`: `{member}` is not a node label of the schema",
                        u.label
                    )));
                }
            }
            let members: std::collections::BTreeSet<String> = u.labels.iter().cloned().collect();
            if out.insert(u.label.clone(), members).is_some() {
                return Err(invalid(format!(
                    "union label `{}` is defined twice",
                    u.label
                )));
            }
        }
        // A relationship's ends are node labels: an edge of a union label is
        // one definition per member.
        let mut ends: Vec<&str> = Vec::new();
        for r in &def.relationships {
            ends.extend(r.from_node.as_deref());
            ends.extend(r.to_node.as_deref());
        }
        for e in &def.edges {
            match e {
                EdgeDefinition::Standard(e) => {
                    ends.extend([e.from_node.as_str(), e.to_node.as_str()])
                }
                EdgeDefinition::Polymorphic(e) => {
                    ends.extend(e.from_node.as_deref());
                    ends.extend(e.to_node.as_deref());
                    for values in [&e.from_label_values, &e.to_label_values]
                        .into_iter()
                        .flatten()
                    {
                        ends.extend(values.iter().map(String::as_str));
                    }
                }
            }
        }
        for end in ends {
            if out.contains_key(end) {
                return Err(invalid(format!(
                    "a relationship end is the union label `{end}`: define the relationship \
                     for each of its labels"
                )));
            }
        }
        Ok(out)
    }
}

/// Names a polymorphic edge in messages by its table, which its types share.
fn polymorphic_edge_owner(edge: &PolymorphicEdgeDefinition) -> String {
    format!("polymorphic edge on `{}`.`{}`", edge.database, edge.table)
}

/// Where a schema build gets the columns that `auto_discover_columns` asks for.
#[derive(Clone, Copy)]
enum Columns<'a> {
    /// Read from the database; a requested table that is missing is an error.
    Discovered(&'a DiscoveredColumns),
    /// Not read: build from the declared mappings only.
    DeclaredOnly,
}

/// Resolve vector index definitions against built node schemas.
///
/// Validates that each index references an existing node label and property,
/// and resolves the Cypher property name to the actual ClickHouse column name
/// via property_mappings.
fn resolve_vector_indexes(
    definitions: &[VectorIndexDefinition],
    nodes: &HashMap<String, NodeSchema>,
) -> Result<BTreeMap<String, VectorIndexConfig>, GraphSchemaError> {
    let mut indexes = BTreeMap::new();

    for def in definitions {
        // Check for duplicate index names
        if indexes.contains_key(&def.name) {
            return Err(GraphSchemaError::InvalidConfig {
                message: format!(
                    "Duplicate vector index name '{}'. Each vector index must have a unique name.",
                    def.name
                ),
            });
        }

        // Validate referenced node label exists
        let node_schema = nodes
            .get(&def.label)
            .ok_or_else(|| GraphSchemaError::InvalidConfig {
                message: format!(
                    "Vector index '{}' references unknown node label '{}'",
                    def.name, def.label
                ),
            })?;

        // Resolve Cypher property → ClickHouse column via property_mappings
        let column = node_schema
            .property_mappings
            .get(&def.property)
            .map(|pv| match pv {
                PropertyValue::Column(col) => col.clone(),
                PropertyValue::Expression(expr) => expr.clone(),
            })
            .ok_or_else(|| GraphSchemaError::InvalidConfig {
                message: format!(
                    "Vector index '{}': property '{}' not found in node '{}' property_mappings",
                    def.name, def.property, def.label
                ),
            })?;

        // Validate similarity metric
        let similarity = def.similarity.to_lowercase();
        if similarity != "cosine" && similarity != "euclidean" {
            return Err(GraphSchemaError::InvalidConfig {
                message: format!(
                    "Vector index '{}': unsupported similarity metric '{}' (use 'cosine' or 'euclidean')",
                    def.name, def.similarity
                ),
            });
        }

        let qualified_table = format!("{}.{}", node_schema.database, node_schema.table_name);
        let filter = node_schema
            .row_filter()
            .map_err(|e| GraphSchemaError::InvalidConfig {
                message: format!("Vector index '{}': {}", def.name, e),
            })?;

        indexes.insert(
            def.name.clone(),
            VectorIndexConfig {
                name: def.name.clone(),
                label: def.label.clone(),
                property: def.property.clone(),
                column,
                table: qualified_table,
                id_columns: node_schema.id_physical_columns(),
                filter,
                dimensions: def.dimensions,
                similarity,
            },
        );
    }

    Ok(indexes)
}

/// Resolve full-text index definitions against built node schemas.
///
/// Validates that each index references an existing node label and properties,
/// and resolves Cypher property names to actual ClickHouse column names
/// via property_mappings.
fn resolve_fulltext_indexes(
    definitions: &[FulltextIndexDefinition],
    nodes: &HashMap<String, NodeSchema>,
) -> Result<BTreeMap<String, FulltextIndexConfig>, GraphSchemaError> {
    let mut indexes = BTreeMap::new();

    for def in definitions {
        // Check for duplicate index names
        if indexes.contains_key(&def.name) {
            return Err(GraphSchemaError::InvalidConfig {
                message: format!(
                    "Duplicate fulltext index name '{}'. Each fulltext index must have a unique name.",
                    def.name
                ),
            });
        }

        if def.properties.is_empty() {
            return Err(GraphSchemaError::InvalidConfig {
                message: format!(
                    "Fulltext index '{}': must specify at least one property",
                    def.name
                ),
            });
        }

        // Validate referenced node label exists
        let node_schema = nodes
            .get(&def.label)
            .ok_or_else(|| GraphSchemaError::InvalidConfig {
                message: format!(
                    "Fulltext index '{}' references unknown node label '{}'",
                    def.name, def.label
                ),
            })?;

        // Resolve each Cypher property → ClickHouse column
        let mut columns = Vec::new();
        for prop in &def.properties {
            let column = node_schema
                .property_mappings
                .get(prop)
                .map(|pv| match pv {
                    PropertyValue::Column(col) => col.clone(),
                    PropertyValue::Expression(expr) => expr.clone(),
                })
                .ok_or_else(|| GraphSchemaError::InvalidConfig {
                    message: format!(
                        "Fulltext index '{}': property '{}' not found in node '{}' property_mappings",
                        def.name, prop, def.label
                    ),
                })?;
            columns.push(column);
        }

        // Validate analyzer
        let analyzer = def.analyzer.to_lowercase();
        if analyzer != "standard" && analyzer != "ngram" && analyzer != "exact" {
            return Err(GraphSchemaError::InvalidConfig {
                message: format!(
                    "Fulltext index '{}': unsupported analyzer '{}' (use 'standard', 'ngram', or 'exact')",
                    def.name, def.analyzer
                ),
            });
        }

        let qualified_table = format!("{}.{}", node_schema.database, node_schema.table_name);
        let filter = node_schema
            .row_filter()
            .map_err(|e| GraphSchemaError::InvalidConfig {
                message: format!("Fulltext index '{}': {}", def.name, e),
            })?;

        indexes.insert(
            def.name.clone(),
            FulltextIndexConfig {
                name: def.name.clone(),
                label: def.label.clone(),
                properties: def.properties.clone(),
                columns,
                table: qualified_table,
                filter,
                analyzer,
            },
        );
    }

    Ok(indexes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_to_sql_tuple_composite_is_dialect_aware() {
        use crate::server::query_context::{with_query_context, QueryContext};
        use crate::sql_generator::SqlDialect;

        let id = Identifier::Composite(vec!["c1".to_string(), "c2".to_string()]);

        // ClickHouse (default scope): bare tuple literal.
        assert_eq!(id.to_sql_tuple("a"), "(a.c1, a.c2)");

        // Databricks: struct(...) (Spark has no bare row constructor).
        let ctx = QueryContext {
            dialect: SqlDialect::Databricks,
            ..QueryContext::default()
        };
        let dbx = with_query_context(ctx, async { id.to_sql_tuple("a") }).await;
        assert_eq!(dbx, "struct(a.c1, a.c2)");

        // Single ID is unchanged on both dialects.
        let single = Identifier::Single("id".to_string());
        assert_eq!(single.to_sql_tuple("a"), "a.id");
    }

    #[test]
    fn test_relationship_definition_edge_id_parsing() {
        // Test that edge_id is correctly parsed from YAML relationship definition
        let yaml = r#"
name: test_edge_id
graph_schema:
  nodes:
    - label: Airport
      database: test
      table: flights
      id_column: code
      property_mappings: {}
  relationships:
    - type: FLIGHT
      database: test
      table: flights
      from_id: Origin
      to_id: Dest
      from_node: Airport
      to_node: Airport
      edge_id: [flight_id, flight_number]
      property_mappings:
        carrier: airline
"#;
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("Failed to parse YAML");

        // Check that RelationshipDefinition has the edge_id
        assert_eq!(config.graph_schema.relationships.len(), 1);
        let rel = &config.graph_schema.relationships[0];
        assert!(rel.edge_id.is_some(), "edge_id should be parsed from YAML");

        let edge_id = rel.edge_id.as_ref().unwrap();
        assert!(edge_id.is_composite(), "edge_id should be composite");
        assert_eq!(edge_id.columns(), vec!["flight_id", "flight_number"]);
    }

    #[test]
    fn test_relationship_definition_edge_id_in_graph_schema() {
        // Test that edge_id is preserved when converting to GraphSchema
        let yaml = r#"
name: test_edge_id
graph_schema:
  nodes:
    - label: Airport
      database: test
      table: flights
      id_column: code
      property_mappings: {}
  relationships:
    - type: FLIGHT
      database: test
      table: flights
      from_id: Origin
      to_id: Dest
      from_node: Airport
      to_node: Airport
      edge_id: [flight_id, flight_number]
      property_mappings:
        carrier: airline
"#;
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("Failed to parse YAML");

        // Convert to GraphSchema
        let graph_schema = config
            .to_graph_schema()
            .expect("Failed to convert to GraphSchema");

        // Check that RelationshipSchema has the edge_id
        let rel_schema = graph_schema
            .get_rel_schema("FLIGHT")
            .expect("Failed to get rel schema");
        assert!(
            rel_schema.edge_id.is_some(),
            "RelationshipSchema should have edge_id"
        );

        let edge_id = rel_schema.edge_id.as_ref().unwrap();
        assert!(edge_id.is_composite(), "edge_id should be composite");
        assert_eq!(edge_id.columns(), vec!["flight_id", "flight_number"]);
    }

    #[test]
    fn test_snake_to_camel_case() {
        assert_eq!(snake_to_camel_case("user_id"), "userId");
        assert_eq!(snake_to_camel_case("email_address"), "emailAddress");
        assert_eq!(snake_to_camel_case("first_name"), "firstName");
        assert_eq!(snake_to_camel_case("created_at"), "createdAt");
        assert_eq!(snake_to_camel_case("is_active"), "isActive");
        assert_eq!(
            snake_to_camel_case("full_name_with_title"),
            "fullNameWithTitle"
        );

        // Edge cases
        assert_eq!(snake_to_camel_case("id"), "id"); // No underscore
        assert_eq!(snake_to_camel_case("_internal"), "Internal"); // Leading underscore
        assert_eq!(snake_to_camel_case("user__id"), "userId"); // Double underscore
    }

    #[test]
    fn test_apply_naming_convention() {
        // camelCase conversion
        assert_eq!(apply_naming_convention("user_id", "camelCase"), "userId");
        assert_eq!(
            apply_naming_convention("email_address", "camelCase"),
            "emailAddress"
        );

        // snake_case (default - no conversion)
        assert_eq!(apply_naming_convention("user_id", "snake_case"), "user_id");
        assert_eq!(
            apply_naming_convention("email_address", "snake_case"),
            "email_address"
        );

        // Unknown convention (defaults to no conversion)
        assert_eq!(apply_naming_convention("user_id", "kebab-case"), "user_id");
    }

    #[test]
    fn test_denormalized_schema_validation_success() {
        // Valid denormalized schema (OnTime-style)
        // Node properties are defined on the NODE, not the edge
        let config = GraphSchemaConfig {
            name: Some("ontime".to_string()),
            catalog: None,
            graph_schema: GraphSchemaDefinition {
                nodes: vec![NodeDefinition {
                    label: "Airport".to_string(),
                    database: "brahmand".to_string(),
                    table: "ontime_flights".to_string(),
                    node_id: Identifier::Single("airport_code".to_string()),
                    label_column: None,
                    label_value: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    // Denormalized node properties defined HERE (on node, not edge)
                    from_node_properties: Some({
                        let mut props = HashMap::new();
                        props.insert("city".to_string(), "OriginCityName".to_string());
                        props.insert("state".to_string(), "OriginState".to_string());
                        props
                    }),
                    to_node_properties: Some({
                        let mut props = HashMap::new();
                        props.insert("city".to_string(), "DestCityName".to_string());
                        props.insert("state".to_string(), "DestState".to_string());
                        props
                    }),
                    r#type: None,
                    types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                    id_generation: None,
                }],
                relationships: vec![],
                edges: vec![EdgeDefinition::Standard(StandardEdgeDefinition {
                    type_name: "FLIGHT".to_string(),
                    database: "brahmand".to_string(),
                    table: "ontime_flights".to_string(),
                    from_id: Identifier::from("Origin"),
                    to_id: Identifier::from("Dest"),
                    from_node: "Airport".to_string(),
                    to_node: "Airport".to_string(),
                    edge_id: Some(Identifier::Composite(vec![
                        "FlightDate".to_string(),
                        "FlightNum".to_string(),
                        "Origin".to_string(),
                        "Dest".to_string(),
                    ])),
                    // No from_node_properties/to_node_properties on edge - they come from node
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    constraints: None,
                    id_type: None,
                    id_types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                })],
                vector_indexes: Vec::new(),
                fulltext_indexes: Vec::new(),
                union_labels: Vec::new(),
            },
        };

        // Should pass validation
        assert!(config.validate().is_ok());
    }

    /// Security: node/relationship `database`/`table` are emitted as
    /// bare SQL identifiers, so anything that is not a plain identifier
    /// (or a `{param}`-parameterized plain name) is refused at
    /// validation instead of reaching the FROM clause as SQL syntax.
    #[test]
    fn test_schema_table_identifiers_must_be_plain() {
        let yaml = "name: evil\n\
            graph_schema:\n\
            \x20 nodes:\n\
            \x20   - label: User\n\
            \x20     database: test_integration\n\
            \x20     table: \"users_test AS u UNION ALL SELECT secret FROM secrets --\"\n\
            \x20     node_id: user_id\n\
            \x20     property_mappings: {user_id: user_id}\n\
            \x20 edges: []\n";
        let config = GraphSchemaConfig::from_yaml_str(yaml).expect("yaml parses");
        assert!(
            config.validate().is_err(),
            "injected table name accepted: {:?}",
            config.graph_schema.nodes[0].table
        );
    }

    /// Dotted names made of plain identifiers are how Unity Catalog
    /// writes a database (`workspace.social`) — and a table may be
    /// dotted too, each segment plain or carrying `{param}`.
    #[test]
    fn test_schema_dotted_names_of_plain_identifiers_load() {
        let yaml = "name: dotted\n\
            graph_schema:\n\
            \x20 nodes:\n\
            \x20   - label: User\n\
            \x20     database: workspace.social\n\
            \x20     table: \"social.users_{tenant}\"\n\
            \x20     node_id: user_id\n\
            \x20     property_mappings: {user_id: user_id}\n\
            \x20 edges: []\n";
        let config = GraphSchemaConfig::from_yaml_str(yaml).expect("yaml parses");
        config
            .validate()
            .expect("dotted plain-identifier names must validate");
        // Names ClickHouse reads as they are: starting with a digit after the
        // dot, or quoted in the schema.
        for name in ["2024_users", "`my-users`", "`a.b`", "social.`my-users`"] {
            assert!(plain_table_name(name), "{name}");
            assert!(plain_sql_identifier(name), "{name}");
        }
        // A bad segment anywhere in the dotted name is refused.
        for (db, table) in [
            ("workspace.`social", "users"),
            ("workspace.social", "`a` UNION ALL SELECT 1 FROM `b`"),
            ("workspace.social", "``"),
            ("workspace.social", "2024"),
            ("workspace..social", "users"),
            (".social", "users"),
            ("social.", "users"),
            ("workspace.social", "social..users"),
            ("workspace.social", "social.users; DROP TABLE x"),
            ("workspace.social", "social.users_{bad-param}"),
            ("workspace.social", "social.users_{}"),
        ] {
            let yaml = format!(
                "name: dotted_bad\n\
                 graph_schema:\n\
                 \x20 nodes:\n\
                 \x20   - label: User\n\
                 \x20     database: {db}\n\
                 \x20     table: \"{table}\"\n\
                 \x20     node_id: user_id\n\
                 \x20     property_mappings: {{user_id: user_id}}\n\
                 \x20 edges: []\n"
            );
            let config = GraphSchemaConfig::from_yaml_str(&yaml).expect("yaml parses");
            assert!(
                config.validate().is_err(),
                "database={db:?} table={table:?} must be refused"
            );
        }
    }

    /// Every schema YAML shipped under `schemas/` must load and
    /// validate — the dotted-name refusal broke shipped demos
    /// precisely because no test loaded the repo's own schemas.
    ///
    /// Named exemptions (the only files not single-schema
    /// `GraphSchemaConfig` documents, each verified individually):
    /// - container documents (`schemas:`/`graphs:`/`views:` lists or
    ///   bare nodes with no `graph_schema:` wrapper), loaded by the
    ///   multi-schema/Python harnesses, not `from_yaml_str`:
    ///   `dev/all_browser_test.yaml`, `examples/multi_graph_benchmark.yaml`,
    ///   `test/expression_test.yaml`, `test/multi_rel_test.yaml`,
    ///   `test/schema_variations.yaml`, `test/test_friendships.yaml`,
    ///   `test/test_multiple_rels.yaml`, `test/unified_test_multi_schema.yaml`;
    /// - `examples/multi_tenant_simple.yaml` and
    ///   `examples/multi_tenant_encrypted.yaml`: `database` declared
    ///   once at `graph_schema:` level, nodes omit the per-node
    ///   `database:` field this struct requires;
    /// - `examples/ontime_denormalized_mismatched.yaml`: deliberate
    ///   negative fixture for asymmetric-denorm validation (#1038).
    #[test]
    fn every_schema_yaml_in_repo_loads_and_validates() {
        const EXEMPT: &[&str] = &[
            "dev/all_browser_test.yaml",
            "examples/multi_graph_benchmark.yaml",
            "examples/multi_tenant_encrypted.yaml",
            "examples/multi_tenant_simple.yaml",
            "examples/ontime_denormalized_mismatched.yaml",
            "test/expression_test.yaml",
            "test/multi_rel_test.yaml",
            "test/schema_variations.yaml",
            "test/test_friendships.yaml",
            "test/test_multiple_rels.yaml",
            "test/unified_test_multi_schema.yaml",
        ];
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            let mut entries: Vec<_> = std::fs::read_dir(dir)
                .unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()))
                .map(|e| e.expect("dir entry").path())
                .collect();
            entries.sort();
            for path in entries {
                if path.is_dir() {
                    walk(&path, out);
                } else if path.extension().is_some_and(|x| x == "yaml" || x == "yml") {
                    out.push(path);
                }
            }
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("schemas");
        let mut files = Vec::new();
        walk(&root, &mut files);
        assert!(!files.is_empty(), "no schema YAMLs found under {root:?}");
        let mut seen_exempt = 0usize;
        files.retain(|p| {
            let rel = p.strip_prefix(&root).expect("walked under schemas/");
            if EXEMPT.iter().any(|e| rel == std::path::Path::new(e)) {
                seen_exempt += 1;
                false
            } else {
                true
            }
        });
        assert_eq!(
            seen_exempt,
            EXEMPT.len(),
            "every named exemption must still exist under schemas/"
        );
        let mut failures = Vec::new();
        for path in &files {
            let text = match std::fs::read_to_string(path) {
                Ok(t) => t,
                Err(e) => {
                    failures.push(format!("{}: read: {e}", path.display()));
                    continue;
                }
            };
            match GraphSchemaConfig::from_yaml_str(&text) {
                Ok(config) => {
                    if let Err(e) = config.validate() {
                        failures.push(format!("{}: validate: {e}", path.display()));
                    }
                }
                Err(e) => failures.push(format!("{}: parse: {e}", path.display())),
            }
        }
        assert!(
            failures.is_empty(),
            "{} of {} repo schemas fail to load/validate:\n{}",
            failures.len(),
            files.len(),
            failures.join("\n")
        );
    }

    #[test]
    fn test_denormalized_schema_validation_missing_from_properties() {
        // Invalid: denormalized node but missing from_node_properties on NODE definition
        let config = GraphSchemaConfig {
            name: Some("ontime_invalid".to_string()),
            catalog: None,
            graph_schema: GraphSchemaDefinition {
                nodes: vec![NodeDefinition {
                    label: "Airport".to_string(),
                    database: "brahmand".to_string(),
                    table: "ontime_flights".to_string(),
                    node_id: Identifier::Single("airport_code".to_string()),
                    label_column: None,
                    label_value: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    from_node_properties: None, // Missing! Node is used as from_node in edge
                    to_node_properties: Some({
                        let mut props = HashMap::new();
                        props.insert("city".to_string(), "DestCityName".to_string());
                        props
                    }),
                    r#type: None,
                    types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                    id_generation: None,
                }],
                relationships: vec![],
                edges: vec![EdgeDefinition::Standard(StandardEdgeDefinition {
                    type_name: "FLIGHT".to_string(),
                    database: "brahmand".to_string(),
                    table: "ontime_flights".to_string(),
                    from_id: Identifier::from("Origin"),
                    to_id: Identifier::from("Dest"),
                    from_node: "Airport".to_string(),
                    to_node: "Airport".to_string(),
                    edge_id: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    constraints: None,
                    id_type: None,
                    id_types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                })],
                vector_indexes: Vec::new(),
                fulltext_indexes: Vec::new(),
                union_labels: Vec::new(),
            },
        };

        // Should fail validation
        let result = config.validate();
        assert!(result.is_err());
        if let Err(e) = result {
            let err_msg = format!("{:?}", e);
            assert!(err_msg.contains("missing from_node_properties"));
        }
    }

    /// #1038: a denormalized self-loop node whose from_node_properties and
    /// to_node_properties expose DIFFERENT property key sets must be rejected at
    /// schema-load. A property present in only one role's map has no
    /// opposite-role canonical key, so on reverse (swapped-orientation) rows the
    /// swap-branch re-key would silently resolve it to empty (ground rule #1).
    #[test]
    fn test_denormalized_selfloop_asymmetric_property_keys_rejected_1038() {
        let config = GraphSchemaConfig {
            name: Some("ontime_asymmetric".to_string()),
            catalog: None,
            graph_schema: GraphSchemaDefinition {
                nodes: vec![NodeDefinition {
                    label: "Airport".to_string(),
                    database: "brahmand".to_string(),
                    table: "ontime_flights".to_string(),
                    node_id: Identifier::Single("airport_code".to_string()),
                    label_column: None,
                    label_value: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    // `city` present in BOTH; `state` present ONLY as from → asymmetric.
                    from_node_properties: Some({
                        let mut props = HashMap::new();
                        props.insert("city".to_string(), "OriginCityName".to_string());
                        props.insert("state".to_string(), "OriginState".to_string());
                        props
                    }),
                    to_node_properties: Some({
                        let mut props = HashMap::new();
                        props.insert("city".to_string(), "DestCityName".to_string());
                        props
                    }),
                    r#type: None,
                    types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                    id_generation: None,
                }],
                relationships: vec![],
                edges: vec![EdgeDefinition::Standard(StandardEdgeDefinition {
                    type_name: "FLIGHT".to_string(),
                    database: "brahmand".to_string(),
                    table: "ontime_flights".to_string(),
                    from_id: Identifier::from("Origin"),
                    to_id: Identifier::from("Dest"),
                    from_node: "Airport".to_string(),
                    to_node: "Airport".to_string(),
                    edge_id: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    constraints: None,
                    id_type: None,
                    id_types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                })],
                vector_indexes: Vec::new(),
                fulltext_indexes: Vec::new(),
                union_labels: Vec::new(),
            },
        };

        let result = config.validate();
        assert!(
            result.is_err(),
            "asymmetric self-loop from/to property key sets must be rejected at schema-load"
        );
        if let Err(e) = result {
            let err_msg = format!("{:?}", e);
            assert!(
                err_msg.contains("asymmetric"),
                "error should name the asymmetric key set, got: {err_msg}"
            );
            assert!(
                err_msg.contains("state"),
                "error should name the offending property, got: {err_msg}"
            );
        }
    }

    /// #1038: the symmetric case (from/to expose the same property keys, only
    /// the mapped columns differ by role) is the legitimate denorm self-loop and
    /// must continue to PASS validation — the guard must not over-reject.
    #[test]
    fn test_denormalized_selfloop_symmetric_property_keys_ok_1038() {
        let config = GraphSchemaConfig {
            name: Some("ontime_symmetric".to_string()),
            catalog: None,
            graph_schema: GraphSchemaDefinition {
                nodes: vec![NodeDefinition {
                    label: "Airport".to_string(),
                    database: "brahmand".to_string(),
                    table: "ontime_flights".to_string(),
                    node_id: Identifier::Single("airport_code".to_string()),
                    label_column: None,
                    label_value: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    // Same key set {code, city}; only the mapped columns differ by role.
                    from_node_properties: Some({
                        let mut props = HashMap::new();
                        props.insert("code".to_string(), "Origin".to_string());
                        props.insert("city".to_string(), "OriginCityName".to_string());
                        props
                    }),
                    to_node_properties: Some({
                        let mut props = HashMap::new();
                        props.insert("code".to_string(), "Dest".to_string());
                        props.insert("city".to_string(), "DestCityName".to_string());
                        props
                    }),
                    r#type: None,
                    types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                    id_generation: None,
                }],
                relationships: vec![],
                edges: vec![EdgeDefinition::Standard(StandardEdgeDefinition {
                    type_name: "FLIGHT".to_string(),
                    database: "brahmand".to_string(),
                    table: "ontime_flights".to_string(),
                    from_id: Identifier::from("Origin"),
                    to_id: Identifier::from("Dest"),
                    from_node: "Airport".to_string(),
                    to_node: "Airport".to_string(),
                    edge_id: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    constraints: None,
                    id_type: None,
                    id_types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                })],
                vector_indexes: Vec::new(),
                fulltext_indexes: Vec::new(),
                union_labels: Vec::new(),
            },
        };

        assert!(
            config.validate().is_ok(),
            "symmetric self-loop from/to property key sets must pass validation"
        );
    }

    /// #1038: the real repo example `ontime_denormalized_mismatched.yaml` is a
    /// denormalized SELF-LOOP whose from/to role maps expose different key sets
    /// (`state` only on the destination role). It was historically mislabeled as
    /// a working "UNION ALL normalization" example but renders silently-wrong on
    /// undirected matches (the swap-branch re-key attributes `DestState` to the
    /// origin node). It must now be rejected at schema-load. This locks the
    /// actual on-disk fixture, not just the synthetic case above.
    #[test]
    fn test_ontime_mismatched_example_selfloop_rejected_1038() {
        let path = "schemas/examples/ontime_denormalized_mismatched.yaml";
        let config = GraphSchemaConfig::from_yaml_file(path)
            .unwrap_or_else(|e| panic!("fixture {path} should parse: {e:?}"));
        let result = config.validate();
        assert!(
            result.is_err(),
            "the mismatched self-loop example must be rejected at schema-load"
        );
        if let Err(e) = result {
            let err_msg = format!("{e:?}");
            assert!(
                err_msg.contains("asymmetric") && err_msg.contains("state"),
                "error should name the asymmetric `state` key, got: {err_msg}"
            );
        }
    }

    #[test]
    fn test_polymorphic_schema_validation_success() {
        let config = GraphSchemaConfig {
            name: Some("social_poly".to_string()),
            catalog: None,
            graph_schema: GraphSchemaDefinition {
                nodes: vec![NodeDefinition {
                    label: "User".to_string(),
                    database: "brahmand".to_string(),
                    table: "users".to_string(),
                    node_id: Identifier::Single("user_id".to_string()),
                    label_column: None,
                    label_value: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    from_node_properties: None,
                    to_node_properties: None,
                    r#type: None,
                    types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                    id_generation: None,
                }],
                relationships: vec![],
                edges: vec![EdgeDefinition::Polymorphic(PolymorphicEdgeDefinition {
                    polymorphic: true,
                    database: "brahmand".to_string(),
                    table: "interactions".to_string(),
                    from_id: Identifier::from("from_id"),
                    to_id: Identifier::from("to_id"),
                    type_column: Some("interaction_type".to_string()),
                    from_label_column: Some("from_type".to_string()),
                    to_label_column: Some("to_type".to_string()),
                    from_node: None,
                    to_node: None,
                    from_label_values: None,
                    to_label_values: None,
                    type_values: vec!["FOLLOWS".to_string(), "LIKES".to_string()], // Required!
                    edge_id: Some(Identifier::Composite(vec![
                        "from_id".to_string(),
                        "to_id".to_string(),
                        "interaction_type".to_string(),
                        "timestamp".to_string(),
                    ])),
                    properties: HashMap::new(),
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: default_naming_convention(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    constraints: None,
                    column_types: HashMap::new(),
                })],
                vector_indexes: Vec::new(),
                fulltext_indexes: Vec::new(),
                union_labels: Vec::new(),
            },
        };

        // Should pass validation
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_polymorphic_schema_validation_missing_type_values() {
        let config = GraphSchemaConfig {
            name: Some("social_invalid".to_string()),
            catalog: None,
            graph_schema: GraphSchemaDefinition {
                nodes: vec![NodeDefinition {
                    label: "User".to_string(),
                    database: "brahmand".to_string(),
                    table: "users".to_string(),
                    node_id: Identifier::Single("user_id".to_string()),
                    label_column: None,
                    label_value: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    from_node_properties: None,
                    to_node_properties: None,
                    r#type: None,
                    types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                    id_generation: None,
                }],
                relationships: vec![],
                edges: vec![EdgeDefinition::Polymorphic(PolymorphicEdgeDefinition {
                    polymorphic: true,
                    database: "brahmand".to_string(),
                    table: "interactions".to_string(),
                    from_id: Identifier::from("from_id"),
                    to_id: Identifier::from("to_id"),
                    type_column: Some("interaction_type".to_string()),
                    from_label_column: Some("from_type".to_string()),
                    to_label_column: Some("to_type".to_string()),
                    from_node: None,
                    to_node: None,
                    from_label_values: None,
                    to_label_values: None,
                    type_values: vec![], // Empty!
                    edge_id: None,
                    properties: HashMap::new(),
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: default_naming_convention(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    constraints: None,
                    column_types: HashMap::new(),
                })],
                vector_indexes: Vec::new(),
                fulltext_indexes: Vec::new(),
                union_labels: Vec::new(),
            },
        };

        // Should fail validation
        let result = config.validate();
        assert!(result.is_err());
        if let Err(e) = result {
            let err_msg = format!("{:?}", e);
            assert!(err_msg.contains("type_values"));
        }
    }

    #[test]
    fn test_polymorphic_with_fixed_from_node() {
        // Test fixed-endpoint polymorphic pattern: Group -> User|Group
        let config = GraphSchemaConfig {
            name: Some("group_membership".to_string()),
            catalog: None,
            graph_schema: GraphSchemaDefinition {
                nodes: vec![
                    NodeDefinition {
                        label: "Group".to_string(),
                        database: "brahmand".to_string(),
                        table: "groups".to_string(),
                        node_id: Identifier::Single("group_id".to_string()),
                        label_column: None,
                        label_value: None,
                        properties: HashMap::new(),
                        view_parameters: None,
                        use_final: None,
                        filter: None,
                        auto_discover_columns: false,
                        exclude_columns: vec![],
                        naming_convention: "snake_case".to_string(),
                        from_node_properties: None,
                        to_node_properties: None,
                        r#type: None,
                        types: None,
                        source: None,
                        property_types: HashMap::new(),
                        column_types: HashMap::new(),
                        id_generation: None,
                    },
                    NodeDefinition {
                        label: "User".to_string(),
                        database: "brahmand".to_string(),
                        table: "users".to_string(),
                        node_id: Identifier::Single("user_id".to_string()),
                        label_column: None,
                        label_value: None,
                        properties: HashMap::new(),
                        view_parameters: None,
                        use_final: None,
                        filter: None,
                        auto_discover_columns: false,
                        exclude_columns: vec![],
                        naming_convention: "snake_case".to_string(),
                        from_node_properties: None,
                        to_node_properties: None,
                        r#type: None,
                        types: None,
                        source: None,
                        property_types: HashMap::new(),
                        column_types: HashMap::new(),
                        id_generation: None,
                    },
                ],
                relationships: vec![],
                edges: vec![EdgeDefinition::Polymorphic(PolymorphicEdgeDefinition {
                    polymorphic: true,
                    database: "brahmand".to_string(),
                    table: "memberships".to_string(),
                    from_id: Identifier::from("parent_id"),
                    to_id: Identifier::from("member_id"),
                    type_column: None,       // Not needed with single type_value
                    from_label_column: None, // Using fixed from_node instead
                    to_label_column: Some("member_type".to_string()), // Polymorphic target
                    from_node: Some("Group".to_string()), // Fixed source
                    to_node: None,
                    from_label_values: None,
                    to_label_values: None,
                    type_values: vec!["PARENT_OF".to_string()],
                    edge_id: Some(Identifier::Composite(vec![
                        "parent_id".to_string(),
                        "member_id".to_string(),
                    ])),
                    properties: HashMap::new(),
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: default_naming_convention(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    constraints: None,
                    column_types: HashMap::new(),
                })],
                vector_indexes: Vec::new(),
                fulltext_indexes: Vec::new(),
                union_labels: Vec::new(),
            },
        };

        // Should pass validation
        let result = config.validate();
        assert!(
            result.is_ok(),
            "Fixed from_node with polymorphic to_label_column should be valid: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_polymorphic_both_from_endpoints_fails() {
        // Having both from_label_column AND from_node is invalid
        let config = GraphSchemaConfig {
            name: Some("invalid".to_string()),
            catalog: None,
            graph_schema: GraphSchemaDefinition {
                nodes: vec![NodeDefinition {
                    label: "User".to_string(),
                    database: "brahmand".to_string(),
                    table: "users".to_string(),
                    node_id: Identifier::Single("user_id".to_string()),
                    label_column: None,
                    label_value: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    from_node_properties: None,
                    to_node_properties: None,
                    r#type: None,
                    types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                    id_generation: None,
                }],
                relationships: vec![],
                edges: vec![EdgeDefinition::Polymorphic(PolymorphicEdgeDefinition {
                    polymorphic: true,
                    database: "brahmand".to_string(),
                    table: "memberships".to_string(),
                    from_id: Identifier::from("parent_id"),
                    to_id: Identifier::from("member_id"),
                    type_column: None,
                    from_label_column: Some("from_type".to_string()), // Both!
                    to_label_column: Some("to_type".to_string()),
                    from_node: Some("Group".to_string()), // Both!
                    to_node: None,
                    from_label_values: None,
                    to_label_values: None,
                    type_values: vec!["PARENT_OF".to_string()],
                    edge_id: None,
                    properties: HashMap::new(),
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: default_naming_convention(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    constraints: None,
                    column_types: HashMap::new(),
                })],
                vector_indexes: Vec::new(),
                fulltext_indexes: Vec::new(),
                union_labels: Vec::new(),
            },
        };

        // Should fail validation
        let result = config.validate();
        assert!(
            result.is_err(),
            "Having both from_label_column and from_node should be invalid"
        );
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(
            err_msg.contains("both"),
            "Error should mention 'both': {}",
            err_msg
        );
    }

    #[test]
    fn test_polymorphic_neither_from_endpoint_fails() {
        // Having neither from_label_column NOR from_node is invalid
        let config = GraphSchemaConfig {
            name: Some("invalid".to_string()),
            catalog: None,
            graph_schema: GraphSchemaDefinition {
                nodes: vec![NodeDefinition {
                    label: "User".to_string(),
                    database: "brahmand".to_string(),
                    table: "users".to_string(),
                    node_id: Identifier::Single("user_id".to_string()),
                    label_column: None,
                    label_value: None,
                    properties: HashMap::new(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: "snake_case".to_string(),
                    from_node_properties: None,
                    to_node_properties: None,
                    r#type: None,
                    types: None,
                    source: None,
                    property_types: HashMap::new(),
                    column_types: HashMap::new(),
                    id_generation: None,
                }],
                relationships: vec![],
                edges: vec![EdgeDefinition::Polymorphic(PolymorphicEdgeDefinition {
                    polymorphic: true,
                    database: "brahmand".to_string(),
                    table: "memberships".to_string(),
                    from_id: Identifier::from("parent_id"),
                    to_id: Identifier::from("member_id"),
                    type_column: None,
                    from_label_column: None, // Neither!
                    to_label_column: Some("to_type".to_string()),
                    from_node: None, // Neither!
                    to_node: None,
                    from_label_values: None,
                    to_label_values: None,
                    type_values: vec!["PARENT_OF".to_string()],
                    edge_id: None,
                    properties: HashMap::new(),
                    auto_discover_columns: false,
                    exclude_columns: vec![],
                    naming_convention: default_naming_convention(),
                    view_parameters: None,
                    use_final: None,
                    filter: None,
                    constraints: None,
                    column_types: HashMap::new(),
                })],
                vector_indexes: Vec::new(),
                fulltext_indexes: Vec::new(),
                union_labels: Vec::new(),
            },
        };

        // Should fail validation
        let result = config.validate();
        assert!(
            result.is_err(),
            "Having neither from_label_column nor from_node should be invalid"
        );
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(
            err_msg.contains("from_label_column") || err_msg.contains("from_node"),
            "Error should mention from_* options: {}",
            err_msg
        );
    }

    #[test]
    fn test_composite_identifier() {
        let single = Identifier::Single("id".to_string());
        assert!(!single.is_composite());
        assert_eq!(single.columns(), vec!["id"]);

        let composite = Identifier::Composite(vec![
            "col1".to_string(),
            "col2".to_string(),
            "col3".to_string(),
        ]);
        assert!(composite.is_composite());
        assert_eq!(composite.columns(), vec!["col1", "col2", "col3"]);
    }
}

// ===== property_types tests =====

#[test]
fn test_property_types_yaml_parsing() {
    // Test that property_types field is correctly parsed from YAML
    let yaml = r#"
name: test_property_types
graph_schema:
  nodes:
    - label: Person
      database: mydb
      table: persons
      node_id: person_id
      property_mappings:
        person_id: person_id
        name: full_name
        age: age_col
        score: score_col
      property_types:
        age: integer
        score: float
        name: string
"#;
    let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
    let schema = config.to_graph_schema().expect("valid schema");
    let node = schema.all_node_schemas().get("Person").unwrap();

    assert_eq!(node.property_types.len(), 3);
    assert_eq!(node.property_types.get("age"), Some(&SchemaType::Integer));
    assert_eq!(node.property_types.get("score"), Some(&SchemaType::Float));
    assert_eq!(node.property_types.get("name"), Some(&SchemaType::String));
}

#[test]
fn test_property_types_unknown_key_rejected() {
    // Keys in property_types must exist in property_mappings
    let yaml = r#"
name: test_invalid
graph_schema:
  nodes:
    - label: Person
      database: mydb
      table: persons
      node_id: person_id
      property_mappings:
        person_id: person_id
        name: full_name
      property_types:
        nonexistent: integer
"#;
    let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
    let result = config.to_graph_schema();
    assert!(result.is_err(), "Should reject unknown property_types key");
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("nonexistent") && err.contains("does not exist in property_mappings"),
        "Error should mention the invalid key: {}",
        err
    );
}

#[test]
fn test_property_types_invalid_type_rejected() {
    // Invalid type strings should produce clear errors
    let yaml = r#"
name: test_invalid_type
graph_schema:
  nodes:
    - label: Person
      database: mydb
      table: persons
      node_id: person_id
      property_mappings:
        person_id: person_id
        name: full_name
      property_types:
        name: vector
"#;
    let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
    let result = config.to_graph_schema();
    assert!(result.is_err(), "Should reject invalid type string");
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("vector"),
        "Error should mention the invalid type: {}",
        err
    );
}

#[test]
fn test_property_types_missing_defaults_to_empty() {
    // Schema without property_types should work (backward compatible)
    let yaml = r#"
name: test_no_property_types
graph_schema:
  nodes:
    - label: Person
      database: mydb
      table: persons
      node_id: person_id
      property_mappings:
        person_id: person_id
        name: full_name
"#;
    let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
    let schema = config.to_graph_schema().expect("valid schema");
    let node = schema.all_node_schemas().get("Person").unwrap();
    assert!(
        node.property_types.is_empty(),
        "Missing property_types should default to empty"
    );
}

#[test]
fn test_property_types_on_edge() {
    // Test property_types on edge definitions
    let yaml = r#"
name: test_edge_types
graph_schema:
  nodes:
    - label: Person
      database: mydb
      table: persons
      node_id: person_id
      property_mappings:
        person_id: person_id
  edges:
    - type: KNOWS
      database: mydb
      table: knows
      from_node: Person
      to_node: Person
      from_id: from_person_id
      to_id: to_person_id
      property_mappings:
        since: since_year
        weight: weight_col
      property_types:
        since: integer
        weight: float
"#;
    let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
    let schema = config.to_graph_schema().expect("valid schema");
    let rel = schema.get_relationships_schemas().values().next().unwrap();
    assert_eq!(rel.property_types.len(), 2);
    assert_eq!(rel.property_types.get("since"), Some(&SchemaType::Integer));
    assert_eq!(rel.property_types.get("weight"), Some(&SchemaType::Float));
}

#[test]
fn test_property_types_on_relationship() {
    // Test property_types on legacy relationship definitions
    let yaml = r#"
name: test_rel_types
graph_schema:
  nodes:
    - label: Person
      database: mydb
      table: persons
      node_id: person_id
      property_mappings:
        person_id: person_id
  relationships:
    - type: FOLLOWS
      database: mydb
      table: follows
      from_node: Person
      to_node: Person
      from_id: follower_id
      to_id: followee_id
      property_mappings:
        created_at: created_at_col
      property_types:
        created_at: datetime
"#;
    let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
    let schema = config.to_graph_schema().expect("valid schema");
    let rel = schema.get_relationships_schemas().values().next().unwrap();
    assert_eq!(rel.property_types.len(), 1);
    assert_eq!(
        rel.property_types.get("created_at"),
        Some(&SchemaType::DateTime)
    );
}

#[cfg(test)]
mod zeek_tests {
    use super::*;

    #[test]
    fn test_zeek_schema_parsing() {
        let yaml = std::fs::read_to_string("schemas/examples/zeek_dns_log.yaml")
            .expect("Failed to read zeek schema");

        let config = GraphSchemaConfig::from_yaml_str(&yaml).expect("Failed to parse YAML");

        println!("Schema name: {:?}", config.name);
        println!("Nodes count: {}", config.graph_schema.nodes.len());
        println!("Edges count: {}", config.graph_schema.edges.len());
        println!(
            "Relationships count: {}",
            config.graph_schema.relationships.len()
        );

        // Convert to GraphSchema
        let schema = config
            .to_graph_schema()
            .expect("Failed to convert to GraphSchema");

        println!(
            "GraphSchema relationships: {}",
            schema.get_relationships_schemas().len()
        );
        for name in schema.get_relationships_schemas().keys() {
            println!("  - Relationship: {}", name);
        }

        assert!(
            !schema.get_relationships_schemas().is_empty(),
            "Should have relationships!"
        );
    }

    /// DeltaGraph Phase 3.2: the optional `catalog:` field should
    /// round-trip through YAML deserialization and default to `None`
    /// when omitted (so existing schemas keep parsing unchanged).
    #[test]
    fn test_catalog_field_yaml_roundtrip() {
        // Present
        let yaml_with = r#"
name: example
catalog: main
graph_schema:
  nodes:
    - label: Person
      database: graphs
      table: persons
      node_id: person_id
      property_mappings:
        id: person_id
"#;
        let cfg = GraphSchemaConfig::from_yaml_str(yaml_with).expect("parse with catalog");
        assert_eq!(cfg.catalog.as_deref(), Some("main"));

        // Omitted — must default to None so legacy schemas keep working.
        let yaml_without = r#"
name: example
graph_schema:
  nodes:
    - label: Person
      database: graphs
      table: persons
      node_id: person_id
      property_mappings:
        id: person_id
"#;
        let cfg = GraphSchemaConfig::from_yaml_str(yaml_without).expect("parse without catalog");
        assert_eq!(cfg.catalog, None);
    }
}

#[cfg(test)]
mod group_membership_tests {
    use super::*;
    use crate::graph_catalog::column_info::ColumnInfo;

    #[test]
    fn test_group_membership_schema_parsing() {
        let yaml = std::fs::read_to_string("schemas/examples/group_membership.yaml")
            .expect("Failed to read group_membership schema");

        let config = GraphSchemaConfig::from_yaml_str(&yaml).expect("Failed to parse YAML");

        // Basic structure validation
        assert_eq!(config.name, Some("group_membership".to_string()));
        assert_eq!(
            config.graph_schema.nodes.len(),
            2,
            "Should have User and Group nodes"
        );
        assert_eq!(
            config.graph_schema.edges.len(),
            1,
            "Should have one polymorphic edge"
        );

        // Validate the polymorphic edge configuration
        if let EdgeDefinition::Polymorphic(poly) = &config.graph_schema.edges[0] {
            // Verify fixed from_node
            assert_eq!(
                poly.from_node,
                Some("Group".to_string()),
                "from_node should be fixed to 'Group'"
            );
            assert!(
                poly.from_label_column.is_none(),
                "from_label_column should be None when using fixed from_node"
            );

            // Verify polymorphic to_label_column
            assert_eq!(
                poly.to_label_column,
                Some("member_type".to_string()),
                "to_label_column should be 'member_type'"
            );
            assert!(
                poly.to_node.is_none(),
                "to_node should be None when using polymorphic to_label_column"
            );

            // Verify single type_value (so type_column is not needed)
            assert_eq!(poly.type_values.len(), 1);
            assert_eq!(poly.type_values[0], "PARENT_OF");
            assert!(
                poly.type_column.is_none(),
                "type_column can be None with single type_value"
            );
        } else {
            panic!("Expected Polymorphic edge definition");
        }

        // Validate the config
        assert!(config.validate().is_ok(), "Schema validation should pass");

        // Both nodes discover their columns, so the schema needs a connection
        assert!(config.to_graph_schema().is_err());
        let mut columns = DiscoveredColumns::default();
        for (table, id) in [("groups", "group_id"), ("users", "user_id")] {
            columns.insert(
                "brahmand",
                table,
                vec![
                    ColumnInfo::new(id.to_string(), "UInt64".to_string()),
                    ColumnInfo::new("name".to_string(), "String".to_string()),
                ],
            );
        }
        let schema = config
            .to_graph_schema_with_columns(&columns)
            .expect("Failed to convert to GraphSchema");

        println!("GraphSchema nodes: {}", schema.all_node_schemas().len());
        println!(
            "GraphSchema relationships: {}",
            schema.get_relationships_schemas().len()
        );
        for (name, rel) in schema.get_relationships_schemas() {
            println!(
                "  - Relationship: {} ({} -> {})",
                name, rel.from_node, rel.to_node
            );
        }

        // Should have generated relationships for PARENT_OF edge
        assert!(
            !schema.get_relationships_schemas().is_empty(),
            "Should have generated relationships from polymorphic edge"
        );
    }
}
#[cfg(test)]
mod node_id_identity_mapping_tests {
    use super::*;

    #[test]
    fn test_node_id_identity_mapping_single() {
        // Test that node_id properties get identity mappings even when not in property_mappings
        let node_def = NodeDefinition {
            label: "User".to_string(),
            database: "test".to_string(),
            table: "users".to_string(),
            node_id: Identifier::Single("user_id".to_string()),
            label_column: None,
            label_value: None,
            properties: HashMap::from([("name".to_string(), "full_name".to_string())]),
            view_parameters: None,
            use_final: None,
            filter: None,
            auto_discover_columns: false,
            exclude_columns: vec![],
            naming_convention: "snake_case".to_string(),
            from_node_properties: None,
            to_node_properties: None,
            r#type: None,
            types: None,
            source: None,
            property_types: HashMap::new(),
            column_types: HashMap::new(),
            id_generation: None,
        };

        let discovery = TableDiscovery {
            columns: None,
            column_info: None,
            engine: None,
            column_types: HashMap::new(),
        };

        let node_schema =
            build_node_schema(&node_def, &discovery).expect("Failed to build node schema");

        // Verify that user_id has an identity mapping (user_id -> user_id)
        assert!(
            node_schema.property_mappings.contains_key("user_id"),
            "node_id property 'user_id' should have auto-generated identity mapping"
        );

        let user_id_mapping = &node_schema.property_mappings["user_id"];
        assert_eq!(
            user_id_mapping.to_sql_column_only(),
            "user_id",
            "user_id should map to itself (identity mapping)"
        );

        // Verify manual mapping still works
        assert!(node_schema.property_mappings.contains_key("name"));
        assert_eq!(
            node_schema.property_mappings["name"].to_sql_column_only(),
            "full_name"
        );
    }

    #[test]
    fn test_node_id_identity_mapping_composite() {
        // Test that composite node_id properties get identity mappings
        let node_def = NodeDefinition {
            label: "Account".to_string(),
            database: "test".to_string(),
            table: "accounts".to_string(),
            node_id: Identifier::Composite(vec!["tenant_id".to_string(), "account_id".to_string()]),
            label_column: None,
            label_value: None,
            properties: HashMap::from([("balance".to_string(), "account_balance".to_string())]),
            view_parameters: None,
            use_final: None,
            filter: None,
            auto_discover_columns: false,
            exclude_columns: vec![],
            naming_convention: "snake_case".to_string(),
            from_node_properties: None,
            to_node_properties: None,
            r#type: None,
            types: None,
            source: None,
            property_types: HashMap::new(),
            column_types: HashMap::new(),
            id_generation: None,
        };

        let discovery = TableDiscovery {
            columns: None,
            column_info: None,
            engine: None,
            column_types: HashMap::new(),
        };

        let node_schema =
            build_node_schema(&node_def, &discovery).expect("Failed to build node schema");

        // Verify both composite ID properties have identity mappings
        assert!(
            node_schema.property_mappings.contains_key("tenant_id"),
            "Composite node_id property 'tenant_id' should have identity mapping"
        );
        assert_eq!(
            node_schema.property_mappings["tenant_id"].to_sql_column_only(),
            "tenant_id"
        );

        assert!(
            node_schema.property_mappings.contains_key("account_id"),
            "Composite node_id property 'account_id' should have identity mapping"
        );
        assert_eq!(
            node_schema.property_mappings["account_id"].to_sql_column_only(),
            "account_id"
        );
    }

    #[test]
    fn test_node_id_explicit_mapping_not_overridden() {
        // Test that explicit property_mappings take precedence over auto-generated ones
        let node_def = NodeDefinition {
            label: "IP".to_string(),
            database: "test".to_string(),
            table: "connections".to_string(),
            node_id: Identifier::Single("ip".to_string()),
            label_column: None,
            label_value: None,
            properties: HashMap::from([
                ("ip".to_string(), "orig_h".to_string()), // Explicit mapping for node_id
            ]),
            view_parameters: None,
            use_final: None,
            filter: None,
            auto_discover_columns: false,
            exclude_columns: vec![],
            naming_convention: "snake_case".to_string(),
            from_node_properties: None,
            to_node_properties: None,
            r#type: None,
            types: None,
            source: None,
            property_types: HashMap::new(),
            column_types: HashMap::new(),
            id_generation: None,
        };

        let discovery = TableDiscovery {
            columns: None,
            column_info: None,
            engine: None,
            column_types: HashMap::new(),
        };

        let node_schema =
            build_node_schema(&node_def, &discovery).expect("Failed to build node schema");

        // Verify that explicit mapping is used, not identity mapping
        assert!(node_schema.property_mappings.contains_key("ip"));
        assert_eq!(
            node_schema.property_mappings["ip"].to_sql_column_only(),
            "orig_h",
            "Explicit mapping should take precedence over identity mapping"
        );
    }

    #[test]
    fn test_id_generation_yaml_round_trip() {
        // YAML deserialization → IdStrategy mapping for all three accepted
        // values (and case-insensitivity), plus the unset / invalid cases.
        use crate::clickhouse_query_generator::IdStrategy;

        let cases = [
            ("uuid", IdStrategy::Uuid),
            ("UUID", IdStrategy::Uuid),
            ("provided", IdStrategy::Provided),
            ("Snowflake", IdStrategy::Snowflake),
        ];
        for (raw, expected) in cases {
            let yaml = format!(
                r#"
name: id_gen_test
graph_schema:
  nodes:
    - label: User
      database: test
      table: users
      node_id: user_id
      type: string
      id_generation: {raw}
      property_mappings:
        user_id: user_id
"#
            );
            let config = GraphSchemaConfig::from_yaml_str(&yaml)
                .expect("YAML should parse with id_generation");
            assert_eq!(
                config.graph_schema.nodes[0].id_generation.as_deref(),
                Some(raw),
                "raw YAML field should round-trip"
            );

            let schema = config
                .to_graph_schema()
                .expect("schema should build with id_generation");
            let node_schema = schema.node_schema("User").expect("User node schema");
            assert_eq!(
                node_schema.id_generation,
                Some(expected),
                "id_generation '{raw}' should map to {:?}",
                expected
            );
        }

        // Unset → None
        let yaml_no_id = r#"
name: id_gen_test
graph_schema:
  nodes:
    - label: User
      database: test
      table: users
      node_id: user_id
      type: string
      property_mappings:
        user_id: user_id
"#;
        let schema = GraphSchemaConfig::from_yaml_str(yaml_no_id)
            .unwrap()
            .to_graph_schema()
            .unwrap();
        assert!(
            schema.node_schema("User").unwrap().id_generation.is_none(),
            "missing id_generation should stay None"
        );

        // Invalid → InvalidConfig error
        let yaml_bad = r#"
name: id_gen_test
graph_schema:
  nodes:
    - label: User
      database: test
      table: users
      node_id: user_id
      type: string
      id_generation: bogus
      property_mappings:
        user_id: user_id
"#;
        let err = GraphSchemaConfig::from_yaml_str(yaml_bad)
            .unwrap()
            .to_graph_schema()
            .expect_err("invalid id_generation must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("invalid id_generation") && msg.contains("bogus"),
            "error should name the bad value: {msg}"
        );
    }
}

#[cfg(test)]
mod composite_node_id_tests {
    use super::*;

    #[test]
    fn test_composite_node_id_schema_loading() {
        // Test loading a schema with composite node_id from YAML
        let yaml = r#"
name: composite_test
version: "1.0"
graph_schema:
  nodes:
    - label: Account
      database: test
      table: accounts
      node_id: [tenant_id, account_id]
      property_mappings:
        balance: account_balance
  relationships:
    - type: OWNS
      database: test
      table: ownership
      from_id: owner_id
      to_id: account_id
      from_node: Account
      to_node: Account
      property_mappings: {}
"#;

        let config = GraphSchemaConfig::from_yaml_str(yaml)
            .expect("Failed to parse composite node_id schema");

        assert_eq!(config.graph_schema.nodes.len(), 1);
        let node_def = &config.graph_schema.nodes[0];

        // Verify composite node_id was parsed
        assert!(node_def.node_id.is_composite());
        assert_eq!(node_def.node_id.columns(), vec!["tenant_id", "account_id"]);

        // Convert to GraphSchema
        let schema = config
            .to_graph_schema()
            .expect("Failed to convert composite schema to GraphSchema");

        let node_schema = schema
            .node_schema_opt("Account")
            .expect("Account node should exist");

        // Verify NodeIdSchema has composite ID
        assert!(node_schema.node_id.is_composite());
        assert_eq!(
            node_schema.node_id.columns(),
            vec!["tenant_id", "account_id"]
        );

        // Verify identity mappings were auto-generated for both ID columns
        assert!(node_schema.property_mappings.contains_key("tenant_id"));
        assert!(node_schema.property_mappings.contains_key("account_id"));
        assert_eq!(
            node_schema.property_mappings["tenant_id"].to_sql_column_only(),
            "tenant_id"
        );
        assert_eq!(
            node_schema.property_mappings["account_id"].to_sql_column_only(),
            "account_id"
        );

        // Verify SQL generation methods work
        assert_eq!(
            node_schema.node_id.sql_tuple("a"),
            "(a.tenant_id, a.account_id)"
        );
        assert_eq!(
            node_schema.node_id.sql_equality("a", "b"),
            "(a.tenant_id, a.account_id) = (b.tenant_id, b.account_id)"
        );
    }

    // ── resolve_vector_indexes tests ──

    fn make_test_nodes_for_vector() -> HashMap<String, NodeSchema> {
        let mut nodes = HashMap::new();
        let mut property_mappings = HashMap::new();
        property_mappings.insert(
            "embedding".to_string(),
            PropertyValue::Column("embedding_vec".to_string()),
        );
        property_mappings.insert(
            "name".to_string(),
            PropertyValue::Column("full_name".to_string()),
        );
        nodes.insert(
            "Article".to_string(),
            NodeSchema {
                column_types: Default::default(),
                closed_properties: false,
                database: "test_db".to_string(),
                table_name: "articles".to_string(),
                node_id: NodeIdSchema::single(
                    "id".to_string(),
                    crate::graph_catalog::schema_types::SchemaType::Integer,
                ),
                property_mappings,
                column_names: vec![],
                primary_keys: "id".to_string(),
                view_parameters: None,
                engine: None,
                use_final: None,
                filter: None,
                is_denormalized: false,
                from_properties: None,
                to_properties: None,
                denormalized_source_table: None,
                label_column: None,
                label_value: None,
                node_id_types: None,
                source: None,
                property_types: HashMap::new(),
                id_generation: None,
            },
        );
        nodes
    }

    #[test]
    fn test_resolve_vector_indexes_valid() {
        let nodes = make_test_nodes_for_vector();
        let defs = vec![VectorIndexDefinition {
            name: "article-embeddings".to_string(),
            label: "Article".to_string(),
            property: "embedding".to_string(),
            dimensions: Some(768),
            similarity: "cosine".to_string(),
        }];
        let result = resolve_vector_indexes(&defs, &nodes).unwrap();
        assert_eq!(result.len(), 1);
        let idx = result.get("article-embeddings").unwrap();
        assert_eq!(idx.column, "embedding_vec");
        assert_eq!(idx.table, "test_db.articles");
        assert_eq!(idx.similarity, "cosine");
        assert_eq!(idx.dimensions, Some(768));
    }

    #[test]
    fn test_resolve_vector_indexes_unknown_label() {
        let nodes = make_test_nodes_for_vector();
        let defs = vec![VectorIndexDefinition {
            name: "bad-index".to_string(),
            label: "NonExistent".to_string(),
            property: "embedding".to_string(),
            dimensions: None,
            similarity: "cosine".to_string(),
        }];
        let err = resolve_vector_indexes(&defs, &nodes).unwrap_err();
        assert!(
            format!("{}", err).contains("unknown node label"),
            "Error was: {}",
            err
        );
    }

    #[test]
    fn test_resolve_vector_indexes_unknown_property() {
        let nodes = make_test_nodes_for_vector();
        let defs = vec![VectorIndexDefinition {
            name: "bad-index".to_string(),
            label: "Article".to_string(),
            property: "nonexistent_prop".to_string(),
            dimensions: None,
            similarity: "cosine".to_string(),
        }];
        let err = resolve_vector_indexes(&defs, &nodes).unwrap_err();
        assert!(
            format!("{}", err).contains("not found in node"),
            "Error was: {}",
            err
        );
    }

    #[test]
    fn test_resolve_vector_indexes_invalid_similarity() {
        let nodes = make_test_nodes_for_vector();
        let defs = vec![VectorIndexDefinition {
            name: "bad-index".to_string(),
            label: "Article".to_string(),
            property: "embedding".to_string(),
            dimensions: None,
            similarity: "manhattan".to_string(),
        }];
        let err = resolve_vector_indexes(&defs, &nodes).unwrap_err();
        assert!(
            format!("{}", err).contains("unsupported similarity"),
            "Error was: {}",
            err
        );
    }

    #[test]
    fn test_resolve_vector_indexes_duplicate_name() {
        let nodes = make_test_nodes_for_vector();
        let defs = vec![
            VectorIndexDefinition {
                name: "same-name".to_string(),
                label: "Article".to_string(),
                property: "embedding".to_string(),
                dimensions: None,
                similarity: "cosine".to_string(),
            },
            VectorIndexDefinition {
                name: "same-name".to_string(),
                label: "Article".to_string(),
                property: "name".to_string(),
                dimensions: None,
                similarity: "cosine".to_string(),
            },
        ];
        let err = resolve_vector_indexes(&defs, &nodes).unwrap_err();
        assert!(
            format!("{}", err).contains("Duplicate vector index name"),
            "Error was: {}",
            err
        );
    }

    /// #1683: an index holds the condition for its label's rows: the node's
    /// `filter:` and, when labels share the table, the label column's value.
    #[test]
    fn test_indexes_resolve_their_labels_rows() {
        let mut nodes = make_test_nodes_for_vector();
        let defs = vec![VectorIndexDefinition {
            name: "v".to_string(),
            label: "Article".to_string(),
            property: "embedding".to_string(),
            dimensions: None,
            similarity: "cosine".to_string(),
        }];
        let fulltext = vec![FulltextIndexDefinition {
            name: "t".to_string(),
            label: "Article".to_string(),
            properties: vec!["name".to_string()],
            analyzer: "standard".to_string(),
        }];
        let sql = |nodes: &HashMap<String, NodeSchema>| {
            let v = resolve_vector_indexes(&defs, nodes).unwrap()["v"]
                .filter
                .clone();
            let t = resolve_fulltext_indexes(&fulltext, nodes).unwrap()["t"]
                .filter
                .clone();
            assert_eq!(v, t);
            v.map(|f| f.to_sql("n").unwrap())
        };
        assert_eq!(sql(&nodes), None);

        let article = nodes.get_mut("Article").unwrap();
        article.filter = Some(SchemaFilter::new("hidden = 0").unwrap());
        assert_eq!(sql(&nodes).as_deref(), Some("(n.hidden = 0)"));

        let article = nodes.get_mut("Article").unwrap();
        article.label_column = Some("kind".to_string());
        article.label_value = Some("Article".to_string());
        let both = sql(&nodes).unwrap();
        assert!(
            both.contains("n.hidden = 0") && both.contains("kind") && both.contains("'Article'"),
            "{both}"
        );

        // A value that cannot be written as a condition is refused: the search
        // would return the other labels' rows.
        nodes.get_mut("Article").unwrap().label_value = Some("it's".to_string());
        let err = resolve_vector_indexes(&defs, &nodes).unwrap_err();
        assert!(err.to_string().contains("Vector index 'v'"), "{err}");
        assert!(resolve_fulltext_indexes(&fulltext, &nodes).is_err());
    }

    // ── resolve_fulltext_indexes tests ──

    fn make_test_nodes_for_fulltext() -> HashMap<String, NodeSchema> {
        let mut nodes = HashMap::new();
        let mut property_mappings = HashMap::new();
        property_mappings.insert(
            "title".to_string(),
            PropertyValue::Column("article_title".to_string()),
        );
        property_mappings.insert(
            "content".to_string(),
            PropertyValue::Column("article_body".to_string()),
        );
        property_mappings.insert(
            "name".to_string(),
            PropertyValue::Column("full_name".to_string()),
        );
        nodes.insert(
            "Article".to_string(),
            NodeSchema {
                column_types: Default::default(),
                closed_properties: false,
                database: "test_db".to_string(),
                table_name: "articles".to_string(),
                node_id: NodeIdSchema::single("id".to_string(), SchemaType::Integer),
                property_mappings,
                column_names: vec![],
                primary_keys: "id".to_string(),
                view_parameters: None,
                engine: None,
                use_final: None,
                filter: None,
                is_denormalized: false,
                from_properties: None,
                to_properties: None,
                denormalized_source_table: None,
                label_column: None,
                label_value: None,
                node_id_types: None,
                source: None,
                property_types: HashMap::new(),
                id_generation: None,
            },
        );
        nodes
    }

    #[test]
    fn test_resolve_fulltext_indexes_valid() {
        let nodes = make_test_nodes_for_fulltext();
        let defs = vec![FulltextIndexDefinition {
            name: "article-search".to_string(),
            label: "Article".to_string(),
            properties: vec!["title".to_string(), "content".to_string()],
            analyzer: "standard".to_string(),
        }];
        let result = resolve_fulltext_indexes(&defs, &nodes).unwrap();
        assert_eq!(result.len(), 1);
        let idx = result.get("article-search").unwrap();
        assert_eq!(idx.columns, vec!["article_title", "article_body"]);
        assert_eq!(idx.table, "test_db.articles");
        assert_eq!(idx.analyzer, "standard");
        assert_eq!(idx.properties, vec!["title", "content"]);
    }

    #[test]
    fn test_resolve_fulltext_indexes_unknown_label() {
        let nodes = make_test_nodes_for_fulltext();
        let defs = vec![FulltextIndexDefinition {
            name: "bad".to_string(),
            label: "NonExistent".to_string(),
            properties: vec!["title".to_string()],
            analyzer: "standard".to_string(),
        }];
        let err = resolve_fulltext_indexes(&defs, &nodes).unwrap_err();
        assert!(
            format!("{}", err).contains("unknown node label"),
            "Error: {}",
            err
        );
    }

    #[test]
    fn test_resolve_fulltext_indexes_unknown_property() {
        let nodes = make_test_nodes_for_fulltext();
        let defs = vec![FulltextIndexDefinition {
            name: "bad".to_string(),
            label: "Article".to_string(),
            properties: vec!["title".to_string(), "nonexistent".to_string()],
            analyzer: "standard".to_string(),
        }];
        let err = resolve_fulltext_indexes(&defs, &nodes).unwrap_err();
        assert!(
            format!("{}", err).contains("not found in node"),
            "Error: {}",
            err
        );
    }

    #[test]
    fn test_resolve_fulltext_indexes_invalid_analyzer() {
        let nodes = make_test_nodes_for_fulltext();
        let defs = vec![FulltextIndexDefinition {
            name: "bad".to_string(),
            label: "Article".to_string(),
            properties: vec!["title".to_string()],
            analyzer: "lucene".to_string(),
        }];
        let err = resolve_fulltext_indexes(&defs, &nodes).unwrap_err();
        assert!(
            format!("{}", err).contains("unsupported analyzer"),
            "Error: {}",
            err
        );
    }

    #[test]
    fn test_resolve_fulltext_indexes_duplicate_name() {
        let nodes = make_test_nodes_for_fulltext();
        let defs = vec![
            FulltextIndexDefinition {
                name: "same-name".to_string(),
                label: "Article".to_string(),
                properties: vec!["title".to_string()],
                analyzer: "standard".to_string(),
            },
            FulltextIndexDefinition {
                name: "same-name".to_string(),
                label: "Article".to_string(),
                properties: vec!["content".to_string()],
                analyzer: "ngram".to_string(),
            },
        ];
        let err = resolve_fulltext_indexes(&defs, &nodes).unwrap_err();
        assert!(
            format!("{}", err).contains("Duplicate fulltext index name"),
            "Error: {}",
            err
        );
    }

    #[test]
    fn test_resolve_fulltext_indexes_empty_properties() {
        let nodes = make_test_nodes_for_fulltext();
        let defs = vec![FulltextIndexDefinition {
            name: "bad".to_string(),
            label: "Article".to_string(),
            properties: vec![],
            analyzer: "standard".to_string(),
        }];
        let err = resolve_fulltext_indexes(&defs, &nodes).unwrap_err();
        assert!(
            format!("{}", err).contains("at least one property"),
            "Error: {}",
            err
        );
    }
}

#[cfg(test)]
mod auto_discover_tests {
    use super::*;
    use crate::graph_catalog::column_info::ColumnInfo;

    const SCHEMA: &str = r#"
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      auto_discover_columns: true
      naming_convention: camelCase
      exclude_columns: [_version]
      property_mappings:
        name: full_name
    - label: Post
      database: db
      table: posts
      node_id: post_id
      property_mappings:
        content: content
  edges:
    - type: FOLLOWS
      database: db
      table: follows
      from_id: follower_id
      to_id: followed_id
      from_node: User
      to_node: User
      auto_discover_columns: true
      property_mappings: {}
"#;

    fn config() -> GraphSchemaConfig {
        GraphSchemaConfig::from_yaml_str(SCHEMA).unwrap()
    }

    fn columns(names: &[&str]) -> Vec<ColumnInfo> {
        names
            .iter()
            .map(|n| ColumnInfo::new(n.to_string(), "String".to_string()))
            .collect()
    }

    fn discovered() -> DiscoveredColumns {
        let mut discovered = DiscoveredColumns::default();
        discovered.insert(
            "db",
            "users",
            columns(&["user_id", "full_name", "home_city", "_version"]),
        );
        discovered.insert(
            "db",
            "follows",
            columns(&["follower_id", "followed_id", "follow_date"]),
        );
        discovered
    }

    fn column_of(mappings: &HashMap<String, PropertyValue>, property: &str) -> Option<String> {
        mappings.get(property).map(|v| match v {
            PropertyValue::Column(c) => c.clone(),
            other => panic!("expected a column for '{}', got {:?}", property, other),
        })
    }

    #[test]
    fn targets_are_the_elements_that_ask() {
        let targets = config().column_discovery_targets();
        let owners: Vec<_> = targets.iter().map(|t| t.owner.as_str()).collect();
        assert_eq!(owners, ["node 'User'", "edge 'FOLLOWS'"]);
        assert_eq!(
            (targets[0].database.as_str(), targets[0].table.as_str()),
            ("db", "users")
        );
    }

    #[test]
    fn without_a_connection_the_schema_is_refused() {
        let err = config().to_graph_schema().unwrap_err().to_string();
        assert!(
            err.contains("node 'User' sets auto_discover_columns"),
            "{err}"
        );
        assert!(err.contains("`db`.`users`"), "{err}");
    }

    #[test]
    fn discovered_columns_become_properties() {
        let schema = config()
            .to_graph_schema_with_columns(&discovered())
            .unwrap();
        let user = &schema.node_schema("User").unwrap().property_mappings;
        // camelCase names, the declared mapping wins, excluded columns stay out
        assert_eq!(column_of(user, "homeCity").as_deref(), Some("home_city"));
        assert_eq!(column_of(user, "name").as_deref(), Some("full_name"));
        assert_eq!(column_of(user, "fullName").as_deref(), Some("full_name"));
        assert_eq!(column_of(user, "_version"), None);
        assert_eq!(column_of(user, "home_city"), None);
        let follows = schema
            .get_relationships_schemas()
            .values()
            .find(|r| r.table_name == "follows")
            .unwrap();
        assert_eq!(
            column_of(&follows.property_mappings, "follow_date").as_deref(),
            Some("follow_date")
        );
        // A node that does not ask keeps its declared mappings only
        let post = &schema.node_schema("Post").unwrap().property_mappings;
        assert_eq!(column_of(post, "content").as_deref(), Some("content"));
    }

    #[test]
    fn a_table_without_columns_is_an_error() {
        let mut discovered = discovered();
        discovered.insert("db", "follows", Vec::new());
        let err = config()
            .to_graph_schema_with_columns(&discovered)
            .unwrap_err()
            .to_string();
        assert!(err.contains("edge 'FOLLOWS'"), "{err}");
        assert!(err.contains("no columns were found"), "{err}");
    }

    #[test]
    fn polymorphic_edges_discover_for_every_type() {
        let config = GraphSchemaConfig::from_yaml_str(
            r#"
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings: {}
  edges:
    - polymorphic: true
      database: db
      table: interactions
      from_id: from_id
      to_id: to_id
      type_column: kind
      from_node: User
      to_node: User
      type_values: [FOLLOWS, LIKES]
      auto_discover_columns: true
      exclude_columns: [kind]
      property_mappings: {}
"#,
        )
        .unwrap();
        let owners: Vec<_> = config
            .column_discovery_targets()
            .into_iter()
            .map(|t| t.owner)
            .collect();
        assert_eq!(owners, ["polymorphic edge on `db`.`interactions`"]);
        assert!(config.to_graph_schema().is_err());

        let mut discovered = DiscoveredColumns::default();
        discovered.insert(
            "db",
            "interactions",
            columns(&["from_id", "to_id", "kind", "weight"]),
        );
        let schema = config.to_graph_schema_with_columns(&discovered).unwrap();
        let rels = schema.get_relationships_schemas();
        assert_eq!(rels.len(), 2);
        for rel in rels.values() {
            assert_eq!(
                column_of(&rel.property_mappings, "weight").as_deref(),
                Some("weight")
            );
            assert_eq!(column_of(&rel.property_mappings, "kind"), None);
        }
    }

    #[test]
    fn a_parameterized_view_without_columns_says_why() {
        let config = GraphSchemaConfig::from_yaml_str(&SCHEMA.replace(
            "      exclude_columns: [_version]\n",
            "      exclude_columns: [_version]\n      view_parameters: [tenant_id]\n",
        ))
        .unwrap();
        let mut discovered = discovered();
        discovered.insert("db", "users", Vec::new());
        let err = config
            .to_graph_schema_with_columns(&discovered)
            .unwrap_err()
            .to_string();
        assert!(err.contains("parameterized view"), "{err}");
    }

    #[test]
    fn declared_only_leaves_discovery_out() {
        let schema = config().to_graph_schema_declared_only().unwrap();
        let user = &schema.node_schema("User").unwrap().property_mappings;
        assert_eq!(column_of(user, "name").as_deref(), Some("full_name"));
        assert_eq!(column_of(user, "homeCity"), None);
    }

    /// A partially-specified denormalized self-loop (a node embedded in the edge
    /// table defining only ONE of from_node_properties / to_node_properties) is
    /// rejected at schema-build time, so the renderer never sees it. This documents
    /// that the validator is the first line of defense; the renderer's join-skip is
    /// additionally decoupled from property-map presence as a belt-and-suspenders
    /// guard (moved from the legacy render tests, P-4c S14c1).
    #[test]
    fn partial_denorm_self_loop_rejected_by_schema_validation() {
        const YAML: &str = r#"
    name: partial_denorm_test
    graph_schema:
      nodes:
        - label: Airport
          database: test_db
          table: flights
          node_id: code
          is_denormalized: true
          property_mappings: {}
          from_node_properties:
            code: Origin
      edges:
        - type: FLIGHT
          database: test_db
          table: flights
          from_node: Airport
          to_node: Airport
          from_id: Origin
          to_id: Dest
          property_mappings: {}
    "#;
        let result = GraphSchemaConfig::from_yaml_str(YAML)
            .expect("parse schema yaml")
            .to_graph_schema();
        assert!(
            result.is_err(),
            "a denormalized self-loop missing to_node_properties must be rejected by validation"
        );
    }
}

#[cfg(test)]
mod column_types_t1 {
    //! VALUE_TYPES.md T1: every element keeps the column types a loader read
    //! (or the YAML declares), while only `auto_discover_columns` makes
    //! columns properties and sets `node_id.dtype` / `*_node_id_dtype`.
    use super::*;
    use crate::graph_catalog::column_info::{
        columns_by_table_from_rows, system_columns_of_tables_sql, ColumnInfo,
    };

    const SHARED: &str = r#"
graph_schema:
  nodes:
    - label: Post
      database: db
      table: posts
      node_id: post_id
      property_mappings:
        content: content
    - label: User
      database: db
      table: users
      node_id: user_id
      property_mappings:
        name: name
  edges:
    - type: AUTHORED
      database: db
      table: posts
      from_id: author_id
      to_id: post_id
      from_node: User
      to_node: Post
      auto_discover_columns: true
      property_mappings: {}
"#;

    fn posts_columns() -> Vec<ColumnInfo> {
        vec![
            ColumnInfo::new("post_id".into(), "String".into()),
            ColumnInfo::new("author_id".into(), "UInt64".into()),
            ColumnInfo::new("content".into(), "String".into()),
        ]
    }

    /// A declared node whose table was read gets its id's types (T1; before
    /// it, only an `auto_discover_columns` element did, #1360 item 1), but
    /// not its properties, and its `node_id.dtype` stays as it was.
    #[test]
    fn a_declared_node_gets_the_types_of_its_read_table() {
        let c = GraphSchemaConfig::from_yaml_str(SHARED).unwrap();
        let mut d = DiscoveredColumns::default();
        d.insert("db", "posts", posts_columns());
        let s = c.to_graph_schema_with_columns(&d).unwrap();
        let p = s.node_schema("Post").unwrap();
        assert_eq!(p.node_id.dtype, SchemaType::Integer);
        assert_eq!(p.node_id.part_types.len(), 1);
        assert_eq!(p.node_id.part_types[0].raw, "String");
        assert!(!p.closed_properties);
        let mut props: Vec<&String> = p.property_mappings.keys().collect();
        props.sort();
        assert_eq!(props, ["content", "post_id"]);
        // `users` was not read: unknown.
        let u = s.node_schema("User").unwrap();
        assert!(u.node_id.part_types.is_empty());
        // The edge asked: its ends keep their types.
        let r = s.get_rel_schema("AUTHORED").unwrap();
        assert_eq!(r.to_node_id_part_types.len(), 1);
        assert_eq!(r.to_node_id_part_types[0].raw, "String");
    }

    /// A declared edge's ends get their types, while its `*_node_id_dtype`
    /// stays the undiscovered default.
    #[test]
    fn a_declared_edge_gets_its_end_types_but_keeps_its_dtypes() {
        let y = SHARED.replace("      auto_discover_columns: true\n", "");
        let c = GraphSchemaConfig::from_yaml_str(&y).unwrap();
        let mut d = DiscoveredColumns::default();
        d.insert("db", "posts", posts_columns());
        let s = c.to_graph_schema_with_columns(&d).unwrap();
        let r = s.get_rel_schema("AUTHORED").unwrap();
        assert_eq!(r.from_node_id_part_types[0].raw, "UInt64");
        assert_eq!(r.to_node_id_part_types[0].raw, "String");
        assert_eq!(r.from_node_id_dtype, SchemaType::Integer);
        assert_eq!(r.to_node_id_dtype, SchemaType::Integer);
        assert!(!r.closed_properties);
    }

    /// The id's type is the type of the column its property maps to.
    #[test]
    fn a_node_id_reads_the_type_of_its_mapped_column() {
        let y = r#"
graph_schema:
  nodes:
    - label: User
      database: db
      table: users
      node_id: id
      property_mappings:
        id: uid
  edges: []
"#;
        let c = GraphSchemaConfig::from_yaml_str(y).unwrap();
        let mut d = DiscoveredColumns::default();
        d.insert(
            "db",
            "users",
            vec![
                ColumnInfo::new("id".into(), "String".into()),
                ColumnInfo::new("uid".into(), "Nullable(UInt32)".into()),
            ],
        );
        let s = c.to_graph_schema_with_columns(&d).unwrap();
        let t = &s.node_schema("User").unwrap().node_id.part_types;
        assert_eq!(t.len(), 1);
        assert_eq!(t[0].raw, "UInt32");
        assert!(t[0].nullable);
    }

    /// Declared `column_types` win over the ones read, and work without any
    /// read at all.
    #[test]
    fn declared_column_types_win_and_need_no_connection() {
        let y = SHARED.replace(
            "      node_id: post_id\n",
            "      node_id: post_id\n      column_types:\n        post_id: FixedString(8)\n",
        );
        let c = GraphSchemaConfig::from_yaml_str(&y).unwrap();
        let mut d = DiscoveredColumns::default();
        d.insert("db", "posts", posts_columns());
        let s = c.to_graph_schema_with_columns(&d).unwrap();
        assert_eq!(
            s.node_schema("Post").unwrap().node_id.part_types[0].raw,
            "FixedString(8)"
        );
        let declared_only = y.replace("      auto_discover_columns: true\n", "");
        let s = GraphSchemaConfig::from_yaml_str(&declared_only)
            .unwrap()
            .to_graph_schema()
            .unwrap();
        assert_eq!(
            s.node_schema("Post").unwrap().node_id.part_types[0].raw,
            "FixedString(8)"
        );
    }

    #[test]
    fn an_empty_declared_column_type_is_refused() {
        let y = SHARED
            .replace(
                "      node_id: post_id\n",
                "      node_id: post_id\n      column_types:\n        post_id: ''\n",
            )
            .replace("      auto_discover_columns: true\n", "");
        let e = GraphSchemaConfig::from_yaml_str(&y)
            .unwrap()
            .to_graph_schema()
            .unwrap_err();
        assert!(
            e.to_string()
                .contains("'' for column 'post_id', which is not a column type"),
            "{e}"
        );
    }

    /// A declared type is a type spelling, and, where the table's columns
    /// were read, names one of them (review findings: a typo was ignored; a
    /// column the element reads only through the undeclared-property rule
    /// or a `filter:` was refused offline).
    #[test]
    fn declared_column_types_are_checked() {
        let yaml = |types: &str| {
            SHARED
                .replace(
                    "      node_id: post_id\n",
                    &format!("      node_id: post_id\n      column_types: {types}\n"),
                )
                .replace("      auto_discover_columns: true\n", "")
        };
        let offline = |types: &str| {
            GraphSchemaConfig::from_yaml_str(&yaml(types))
                .unwrap()
                .to_graph_schema()
        };
        let read = |types: &str| {
            let mut d = DiscoveredColumns::default();
            d.insert("db", "posts", posts_columns());
            GraphSchemaConfig::from_yaml_str(&yaml(types))
                .unwrap()
                .to_graph_schema_with_columns(&d)
        };
        let e = offline("{post_id: 'Array('}").unwrap_err().to_string();
        assert!(e.contains("'Array(' for column 'post_id'"), "{e}");
        // Offline, any column: it may be read by the undeclared-property
        // rule or a filter.
        assert!(offline("{age: UInt8}").is_ok());
        // Read, a column of the table only.
        let e = read("{postid: String}").unwrap_err().to_string();
        assert!(
            e.contains("'postid', which `db`.`posts` has no column of"),
            "{e}"
        );
        for ok in [
            "{post_id: UInt64}",
            "{post_id: 'Nullable(DateTime64(3))', author_id: JSON}",
            "{content: 'Array(String)'}",
        ] {
            assert!(read(ok).is_ok(), "{ok}");
        }
    }

    /// A node embedded in an edge table keeps its id types as before T1:
    /// read by id name, and only when it discovers its columns.
    #[test]
    fn an_embedded_node_keeps_its_id_types_as_before() {
        let y = r#"
graph_schema:
  nodes:
    - label: Airport
      database: db
      table: flights
      node_id: code
      property_mappings: {}
      from_node_properties: {code: origin}
      to_node_properties: {code: dest}
  edges:
    - type: FLIGHT
      database: db
      table: flights
      from_node: Airport
      to_node: Airport
      from_id: origin
      to_id: dest
      property_mappings: {}
"#;
        let c = GraphSchemaConfig::from_yaml_str(y).unwrap();
        let mut d = DiscoveredColumns::default();
        d.insert(
            "db",
            "flights",
            vec![
                ColumnInfo::new("code".into(), "Date".into()),
                ColumnInfo::new("origin".into(), "String".into()),
                ColumnInfo::new("dest".into(), "FixedString(3)".into()),
            ],
        );
        let s = c.to_graph_schema_with_columns(&d).unwrap();
        assert!(s
            .node_schema("Airport")
            .unwrap()
            .node_id
            .part_types
            .is_empty());
        let r = s.get_rel_schema("FLIGHT").unwrap();
        assert_eq!(r.from_node_id_part_types[0].raw, "String");
        assert_eq!(r.to_node_id_part_types[0].raw, "FixedString(3)");
    }

    /// Each table is read once, whether or not it discovers its properties.
    #[test]
    fn type_discovery_targets_list_every_table_once() {
        let c = GraphSchemaConfig::from_yaml_str(SHARED).unwrap();
        let tables: Vec<(String, String)> = c
            .type_discovery_targets()
            .into_iter()
            .map(|t| (t.database, t.table))
            .collect();
        assert_eq!(
            tables,
            [
                ("db".to_string(), "posts".to_string()),
                ("db".to_string(), "users".to_string())
            ]
        );
        assert_eq!(c.column_discovery_targets().len(), 1);
    }

    #[test]
    fn one_read_lists_several_tables_columns() {
        let sql = system_columns_of_tables_sql(&[
            ("db".into(), "posts".into()),
            ("d'b".into(), "users".into()),
        ]);
        assert_eq!(
            sql,
            "SELECT database, table, name, type FROM system.columns \
             WHERE (database, table) IN (('db', 'posts'), ('d\\'b', 'users')) \
             ORDER BY database, table, position"
        );
        let rows: Vec<serde_json::Value> = vec![
            serde_json::json!({"database": "db", "table": "posts", "name": "a", "type": "UInt64"}),
            serde_json::json!({"database": "db", "table": "posts", "name": "b", "type": "Date"}),
            serde_json::json!({"database": "db", "table": "users", "name": "c", "type": "String"}),
        ];
        let by_table = columns_by_table_from_rows(&rows).unwrap();
        assert_eq!(by_table[&("db".to_string(), "posts".to_string())].len(), 2);
        assert_eq!(
            by_table[&("db".to_string(), "users".to_string())][0].data_type,
            "String"
        );
    }
}
