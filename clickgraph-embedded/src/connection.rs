//! `Connection` — executes Cypher queries against a `Database`.
//!
//! Analogous to `kuzu::Connection`. Multiple connections can share one `Database`.
//! Each `Connection` holds a reference to the `Database`'s executor and schema.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use clickgraph::executor::property_types::{self, ColumnTypeState, ColumnWrite, PropertyCategory};
use clickgraph::executor::QueryExecutor;
use clickgraph::graph_catalog::graph_schema::GraphSchema;

use super::database::Database;
use super::error::EmbeddedError;
use super::export::{build_export_sql, ExportOptions};
use super::graph_result::{parse_element_id, transform_rows_to_graph, GraphResult, StoreStats};
use super::query_result::QueryResult;
use super::value::Value;
use super::write_helpers;

/// One pending edge insertion: `(from_raw_id, to_raw_id, properties)`.
type PendingEdge = (String, String, HashMap<String, Value>);

/// A result cell as an embedded [`Value`]: declared-`Float` whole-number
/// properties inside a graph value (an object with `properties` plus
/// `labels` or `type`, or a list thereof) are coerced to `f64` first, so
/// they read back as `Value::Float64` rather than `Value::Int64` (#1474).
/// Flat scalar columns are untouched (a named follow-up in the spec).
fn graph_value_cell(schema: &GraphSchema, v: serde_json::Value) -> Value {
    let mut v = v;
    clickgraph::graph_catalog::graph_value_floats::coerce_graph_value_floats(&mut v, schema);
    Value::from(v)
}

/// A host segment's result as a [`QueryResult`]: column order and names
/// come from the result shape's flattened columns (RETURN order), and
/// each cell is read by its SQL column, falling back to the shape key
/// and item name (the shapes host-produced rows are keyed by). An
/// `id(r)`-number item is converted as on the read path.
fn segmented_to_query_result(
    schema: &GraphSchema,
    segmented: clickgraph::executor::host_segment::SegmentedResult,
    compile_time_ms: f64,
    execution_time_ms: f64,
) -> QueryResult {
    use clickgraph::bound_plan::lower::ResultKind;
    use clickgraph::server::bolt_protocol::result_transformer::element_id_number;
    // (display/SQL column, shape key, item name, is an id() number)
    let mut cols: Vec<(String, String, String, bool)> = Vec::new();
    for col in &segmented.shape {
        let id_number = matches!(col.kind, ResultKind::ElementIdNumber);
        for (key, sql_col) in &col.columns {
            cols.push((sql_col.clone(), key.clone(), col.name.clone(), id_number));
        }
    }
    if cols.is_empty() {
        if let Some(serde_json::Value::Object(obj)) = segmented.rows.first() {
            for key in obj.keys() {
                cols.push((key.clone(), key.clone(), key.clone(), false));
            }
        }
    }
    let column_names: Vec<String> = cols.iter().map(|c| c.0.clone()).collect();
    let mut rows: Vec<Vec<Value>> = Vec::new();
    for row in segmented.rows {
        let serde_json::Value::Object(obj) = row else {
            continue;
        };
        let row_vals: Vec<Value> = cols
            .iter()
            .map(|(sql_col, key, name, id_number)| {
                let v = obj
                    .get(sql_col)
                    .or_else(|| obj.get(key))
                    .or_else(|| obj.get(name))
                    .cloned();
                match v {
                    Some(v) => {
                        let v = if *id_number { element_id_number(v) } else { v };
                        graph_value_cell(schema, v)
                    }
                    None => Value::Null,
                }
            })
            .collect();
        rows.push(row_vals);
    }
    QueryResult::with_timing(column_names, rows, compile_time_ms, execution_time_ms)
}

/// A connection to an embedded ClickGraph database.
///
/// # Example
///
/// ```no_run
/// use clickgraph_embedded::{Database, Connection, SystemConfig};
///
/// let db = Database::new("schema.yaml", SystemConfig::default()).unwrap();
/// let conn = Connection::new(&db).unwrap();
///
/// let mut result = conn.query("MATCH (u:User) RETURN u.name LIMIT 10").unwrap();
/// for row in result {
///     println!("{}", row[0]);
/// }
/// ```
pub struct Connection<'db> {
    executor: Arc<dyn QueryExecutor>,
    remote_executor: Option<Arc<dyn QueryExecutor>>,
    schema: Arc<GraphSchema>,
    db: &'db Database,
    /// Query timeout in milliseconds. 0 = no timeout (default).
    query_timeout_ms: u64,
}

impl<'db> Connection<'db> {
    /// Create a new connection to `db`.
    pub fn new(db: &'db Database) -> Result<Self, EmbeddedError> {
        Ok(Connection {
            executor: Arc::clone(&db.executor),
            remote_executor: db.remote_executor.as_ref().map(Arc::clone),
            schema: Arc::clone(&db.schema),
            db,
            query_timeout_ms: 0,
        })
    }

    /// Set the query timeout in milliseconds. 0 = no timeout (default).
    ///
    /// Mirrors `kuzu::Connection::set_query_timeout()`. Applies to
    /// `query()`, `query_remote()`, `query_graph()`, and `query_remote_graph()`.
    pub fn set_query_timeout(&mut self, timeout_ms: u64) {
        self.query_timeout_ms = timeout_ms;
    }

    /// Get the current query timeout in milliseconds. 0 = no timeout.
    pub fn get_query_timeout(&self) -> u64 {
        self.query_timeout_ms
    }

    /// Execute a Cypher query and return an iterator over the result rows.
    ///
    /// This is synchronous — it blocks until the query completes.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use clickgraph_embedded::{Database, Connection, SystemConfig};
    /// # let db = Database::new("schema.yaml", SystemConfig::default()).unwrap();
    /// # let conn = Connection::new(&db).unwrap();
    /// let mut result = conn.query("MATCH (u:User) RETURN u.name").unwrap();
    /// while let Some(row) = result.next() {
    ///     println!("{}", row[0]);
    /// }
    /// ```
    pub fn query(&self, cypher: &str) -> Result<QueryResult, EmbeddedError> {
        self.on_query_thread(cypher, || {
            self.db
                .runtime
                .block_on(self.with_timeout(self.query_async(cypher)))
        })
    }

    /// Execute a Cypher query and return the generated SQL without executing it.
    ///
    /// Useful for debugging and understanding what SQL ClickGraph generates.
    pub fn query_to_sql(&self, cypher: &str) -> Result<String, EmbeddedError> {
        use clickgraph::clickhouse_query_generator::cypher_to_sql;
        use clickgraph::server::query_context::{
            set_current_dialect, set_current_schema, with_query_context, QueryContext,
        };
        let schema = Arc::clone(&self.schema);
        let text = cypher.to_string();
        let dialect = self.db.dialect;
        self.on_translation_stack(cypher, || {
            self.db.runtime.block_on(async move {
                let context = QueryContext::new(None);
                with_query_context(context, async move {
                    set_current_dialect(dialect);
                    set_current_schema(Arc::clone(&schema));
                    // #1314: SQL handed to the caller (for running elsewhere)
                    // carries the semantic session settings in the statement.
                    cypher_to_sql(&text, &schema)
                        .map(|sql| clickgraph::sql_generator::portable_sql(&sql, dialect))
                        .map_err(EmbeddedError::Query)
                })
                .await
            })
        })
    }

    /// Export Cypher query results to a file.
    ///
    /// Translates the Cypher query to SQL, wraps it in
    /// `INSERT INTO FUNCTION file(...)`, and executes via chdb.
    /// The file is written directly by chdb — results are streamed to disk
    /// without buffering the full result set in memory.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use clickgraph_embedded::{Database, Connection, SystemConfig, ExportOptions};
    /// # let db = Database::new("schema.yaml", SystemConfig::default()).unwrap();
    /// # let conn = Connection::new(&db).unwrap();
    /// // Auto-detect format from extension
    /// conn.export("MATCH (u:User) RETURN u.name", "users.parquet", ExportOptions::default()).unwrap();
    ///
    /// // CSV with explicit options
    /// conn.export("MATCH (u:User) RETURN u.name", "users.csv", ExportOptions::default()).unwrap();
    /// ```
    pub fn export(
        &self,
        cypher: &str,
        output_path: &str,
        options: ExportOptions,
    ) -> Result<(), EmbeddedError> {
        self.on_query_thread(cypher, || {
            self.db
                .runtime
                .block_on(self.export_async(cypher, output_path, options))
        })
    }

    /// Generate the export SQL without executing it (for debugging).
    pub fn export_to_sql(
        &self,
        cypher: &str,
        output_path: &str,
        options: ExportOptions,
    ) -> Result<String, EmbeddedError> {
        let select_sql = self.query_to_sql(cypher)?;
        build_export_sql(&select_sql, output_path, &options).map_err(EmbeddedError::Query)
    }

    /// Execute a raw SQL statement (DDL, DML, or administrative command).
    pub fn execute_sql(&self, sql: &str) -> Result<(), EmbeddedError> {
        self.db.runtime.block_on(async {
            self.executor
                .execute_text(sql, "TabSeparated", None)
                .await
                .map_err(EmbeddedError::from)?;
            Ok(())
        })
    }

    /// Validate `writes` against the first-value type registry and
    /// alter/record newly set columns before the caller's INSERT
    /// runs (#1436). A mismatch is an error and nothing is written.
    fn prepare_property_types(&self, writes: &[ColumnWrite]) -> Result<(), EmbeddedError> {
        self.db.runtime.block_on(apply_first_value_types(
            &self.schema,
            &self.executor,
            writes,
            &[],
            &[],
        ))
    }

    /// Execute a Cypher query against the remote ClickHouse cluster.
    ///
    /// Requires `RemoteConfig` to have been provided when opening the database.
    /// Returns an error if no remote executor is configured.
    pub fn query_remote(&self, cypher: &str) -> Result<QueryResult, EmbeddedError> {
        let remote = self.get_remote_executor()?;
        self.on_query_thread(cypher, || {
            self.db
                .runtime
                .block_on(self.with_timeout(self.query_with_executor_async(cypher, remote)))
        })
    }

    /// Execute a Cypher query locally and return a structured graph result.
    ///
    /// Uses `cypher_to_sql_with_metadata()` to get plan metadata, then
    /// transforms the result rows into `GraphNode`s and `GraphEdge`s.
    pub fn query_graph(&self, cypher: &str) -> Result<GraphResult, EmbeddedError> {
        self.on_query_thread(cypher, || {
            self.db
                .runtime
                .block_on(self.with_timeout(self.query_graph_async(cypher, &self.executor)))
        })
    }

    /// Execute a Cypher query on the remote cluster and return a structured graph result.
    ///
    /// Combines remote execution with graph decomposition. The returned
    /// `GraphResult` can be passed to `store_subgraph()` to persist locally.
    pub fn query_remote_graph(&self, cypher: &str) -> Result<GraphResult, EmbeddedError> {
        let remote = self.get_remote_executor()?;
        self.on_query_thread(cypher, || {
            self.db
                .runtime
                .block_on(self.with_timeout(self.query_graph_async(cypher, remote)))
        })
    }

    /// Store a `GraphResult` (from `query_graph` or `query_remote_graph`) into
    /// local writable tables.
    ///
    /// Decomposes the graph into nodes grouped by label and edges grouped by
    /// type, then batch-inserts each group via `create_nodes()` / `create_edges()`.
    ///
    /// **Note**: Multi-labeled nodes are stored under their first label only.
    /// This matches ClickGraph's schema model where each node belongs to exactly
    /// one label (table).
    pub fn store_subgraph(&self, graph: &GraphResult) -> Result<StoreStats, EmbeddedError> {
        let mut nodes_stored = 0usize;
        let mut edges_stored = 0usize;

        // Group nodes by label
        let mut nodes_by_label: HashMap<String, Vec<HashMap<String, Value>>> = HashMap::new();
        for node in graph.nodes() {
            let label = node
                .labels
                .first()
                .ok_or_else(|| EmbeddedError::Validation("Node has no labels".to_string()))?;
            nodes_by_label
                .entry(label.clone())
                .or_default()
                .push(node.properties.clone());
        }

        // Group edges by type, extracting raw IDs from element_id strings
        let mut edges_by_type: HashMap<String, Vec<PendingEdge>> = HashMap::new();
        for edge in graph.edges() {
            let (_, from_raw_id) = parse_element_id(&edge.from_id).ok_or_else(|| {
                EmbeddedError::Validation(format!("Invalid from element_id: {}", edge.from_id))
            })?;
            let (_, to_raw_id) = parse_element_id(&edge.to_id).ok_or_else(|| {
                EmbeddedError::Validation(format!("Invalid to element_id: {}", edge.to_id))
            })?;
            edges_by_type
                .entry(edge.type_name.clone())
                .or_default()
                .push((
                    from_raw_id.to_string(),
                    to_raw_id.to_string(),
                    edge.properties.clone(),
                ));
        }

        // Batch-insert nodes
        for (label, batch) in nodes_by_label {
            nodes_stored += batch.len();
            self.create_nodes(&label, batch)?;
        }

        // Batch-insert edges
        for (edge_type, batch) in edges_by_type {
            edges_stored += batch.len();
            self.create_edges(&edge_type, batch)?;
        }

        Ok(StoreStats {
            nodes_stored,
            edges_stored,
        })
    }

    /// Create a node with the given label and properties.
    pub fn create_node(
        &self,
        label: &str,
        properties: HashMap<String, Value>,
    ) -> Result<String, EmbeddedError> {
        let node_schema = self.get_node_schema(label)?;
        let id_columns = node_schema.node_id.id.columns();
        let id_col_strs: Vec<&str> = id_columns.to_vec();
        let property_mappings =
            write_helpers::extract_property_mappings(&node_schema.property_mappings);
        write_helpers::validate_properties(&properties, &property_mappings, &id_col_strs)?;
        let id_key = id_columns.first().copied().unwrap_or("id");
        let node_id = if let Some(v) = properties.get(id_key) {
            match v {
                Value::String(s) => s.clone(),
                other => other
                    .to_sql_literal()
                    .map_err(EmbeddedError::Validation)?
                    .trim_matches('\'')
                    .to_string(),
            }
        } else {
            uuid::Uuid::new_v4().to_string()
        };
        // First value sets an undeclared property's type (#1436):
        // validate the whole write and alter newly set columns
        // before the INSERT below runs.
        let mut type_writes: Vec<ColumnWrite> = Vec::new();
        for (cypher_name, value) in &properties {
            if cypher_name == id_key {
                continue;
            }
            let col_name = property_mappings
                .get(cypher_name.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| cypher_name.clone());
            if let Some((category, ch_type)) = write_helpers::value_category(value) {
                type_writes.push(ColumnWrite::typed(
                    &node_schema.database,
                    &node_schema.table_name,
                    col_name,
                    category,
                    ch_type,
                ));
            }
        }
        self.prepare_property_types(&type_writes)?;
        let mut columns = vec![id_key.to_string()];
        let mut values = vec![Value::String(node_id.clone())
            .to_sql_literal()
            .map_err(EmbeddedError::Validation)?];
        for (cypher_name, value) in &properties {
            if cypher_name == id_key {
                continue;
            }
            let col_name = property_mappings
                .get(cypher_name.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| cypher_name.clone());
            columns.push(col_name);
            values.push(value.to_sql_literal().map_err(EmbeddedError::Validation)?);
        }
        let sql = write_helpers::build_insert_sql(
            &node_schema.database,
            &node_schema.table_name,
            &columns,
            &[values],
        );
        self.execute_sql(&sql)?;
        Ok(node_id)
    }

    /// Create an edge between two nodes.
    pub fn create_edge(
        &self,
        edge_type: &str,
        from_id: &str,
        to_id: &str,
        properties: HashMap<String, Value>,
    ) -> Result<(), EmbeddedError> {
        let rel_schema = self.get_rel_schema(edge_type)?;
        let from_id_cols = rel_schema.from_id.columns();
        let to_id_cols = rel_schema.to_id.columns();
        let mut id_col_strs: Vec<&str> = Vec::new();
        id_col_strs.extend(from_id_cols.iter().copied());
        id_col_strs.extend(to_id_cols.iter().copied());
        let property_mappings =
            write_helpers::extract_property_mappings(&rel_schema.property_mappings);
        write_helpers::validate_properties(&properties, &property_mappings, &id_col_strs)?;
        let mut columns = Vec::new();
        let mut values = Vec::new();
        let from_col = from_id_cols.first().copied().unwrap_or("from_id");
        let to_col = to_id_cols.first().copied().unwrap_or("to_id");
        columns.push(from_col.to_string());
        values.push(
            Value::String(from_id.to_string())
                .to_sql_literal()
                .map_err(EmbeddedError::Validation)?,
        );
        columns.push(to_col.to_string());
        values.push(
            Value::String(to_id.to_string())
                .to_sql_literal()
                .map_err(EmbeddedError::Validation)?,
        );
        // First value sets an undeclared edge property's type (#1436).
        let mut type_writes: Vec<ColumnWrite> = Vec::new();
        for (cypher_name, value) in &properties {
            let col_name = property_mappings
                .get(cypher_name.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| cypher_name.clone());
            if !id_col_strs.contains(&col_name.as_str()) {
                if let Some((category, ch_type)) = write_helpers::value_category(value) {
                    type_writes.push(ColumnWrite::typed(
                        &rel_schema.database,
                        &rel_schema.table_name,
                        col_name,
                        category,
                        ch_type,
                    ));
                }
            }
        }
        self.prepare_property_types(&type_writes)?;
        for (cypher_name, value) in &properties {
            let col_name = property_mappings
                .get(cypher_name.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| cypher_name.clone());
            columns.push(col_name);
            values.push(value.to_sql_literal().map_err(EmbeddedError::Validation)?);
        }
        let sql = write_helpers::build_insert_sql(
            &rel_schema.database,
            &rel_schema.table_name,
            &columns,
            &[values],
        );
        self.execute_sql(&sql)
    }

    /// Parse and load graph data from a Cypher CREATE block.
    ///
    /// Handles the subset of CREATE syntax used in test fixtures and data loading:
    /// - Labeled nodes with properties: `(n:Person {name: 'Alice', age: 30})`
    /// - Directed edges: `(n)-[:KNOWS {since: 2020}]->(m)`
    /// - Multi-statement blocks (multiple CREATE statements in one string)
    ///
    /// Returns [`LoadStats`](crate::cypher_loader::LoadStats) with counts of nodes and edges inserted.
    ///
    /// # Notes
    ///
    /// Edges whose endpoint variables are not defined in the same CREATE block
    /// are silently skipped (no error is returned). Ensure all referenced node
    /// variables appear earlier in the same block.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use clickgraph_embedded::{Database, Connection, SystemConfig};
    /// # let db = Database::new("schema.yaml", SystemConfig::default()).unwrap();
    /// # let conn = Connection::new(&db).unwrap();
    /// let stats = conn.load_cypher_create(
    ///     "CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})"
    /// ).unwrap();
    /// assert_eq!(stats.nodes_loaded, 2);
    /// assert_eq!(stats.edges_loaded, 1);
    /// ```
    pub fn load_cypher_create(
        &self,
        cypher: &str,
    ) -> Result<crate::cypher_loader::LoadStats, EmbeddedError> {
        use crate::cypher_loader::{parse_create_block, LoadStats};
        let mut var_map = std::collections::HashMap::new();
        let parsed = parse_create_block(cypher, &mut var_map);

        let mut stats = LoadStats::default();

        // Insert nodes; track var → assigned ID for edge resolution.
        let mut node_ids: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        for node in &parsed.nodes {
            let label = node.label.as_deref().unwrap_or("__Unlabeled");
            let var = node.var.as_deref().unwrap_or("").to_string();
            let props: HashMap<String, Value> = node
                .props
                .iter()
                .map(|(k, v)| (k.clone(), v.to_value()))
                .collect();
            let node_id = self.create_node(label, props)?;
            if !var.is_empty() {
                node_ids.insert(var, node_id);
            }
            stats.nodes_loaded += 1;
        }

        // Insert edges using the resolved node IDs.
        for edge in &parsed.edges {
            let from_id = match node_ids.get(&edge.from_var) {
                Some(id) => id.clone(),
                None => continue, // unresolved variable — skip
            };
            let to_id = match node_ids.get(&edge.to_var) {
                Some(id) => id.clone(),
                None => continue,
            };
            let props: HashMap<String, Value> = edge
                .props
                .iter()
                .map(|(k, v)| (k.clone(), v.to_value()))
                .collect();
            self.create_edge(&edge.rel_type, &from_id, &to_id, props)?;
            stats.edges_loaded += 1;
        }

        Ok(stats)
    }

    /// Upsert a node (INSERT with ReplacingMergeTree deduplication).
    pub fn upsert_node(
        &self,
        label: &str,
        properties: HashMap<String, Value>,
    ) -> Result<String, EmbeddedError> {
        let node_schema = self.get_node_schema(label)?;
        let id_columns = node_schema.node_id.id.columns();
        let id_key = id_columns.first().copied().unwrap_or("id");
        if !properties.contains_key(id_key) {
            return Err(EmbeddedError::Validation(format!(
                "Missing required node_id property '{}' for upsert",
                id_key
            )));
        }
        self.create_node(label, properties)
    }

    /// Upsert an edge (INSERT with ReplacingMergeTree deduplication).
    pub fn upsert_edge(
        &self,
        edge_type: &str,
        from_id: &str,
        to_id: &str,
        properties: HashMap<String, Value>,
    ) -> Result<(), EmbeddedError> {
        self.create_edge(edge_type, from_id, to_id, properties)
    }

    /// Create multiple nodes in a single batch INSERT.
    pub fn create_nodes(
        &self,
        label: &str,
        batch: Vec<HashMap<String, Value>>,
    ) -> Result<Vec<String>, EmbeddedError> {
        if batch.is_empty() {
            return Ok(vec![]);
        }
        let node_schema = self.get_node_schema(label)?;
        let id_columns = node_schema.node_id.id.columns();
        let id_col_strs: Vec<&str> = id_columns.to_vec();
        let id_key = id_columns.first().copied().unwrap_or("id");
        let property_mappings =
            write_helpers::extract_property_mappings(&node_schema.property_mappings);
        for row_props in &batch {
            write_helpers::validate_properties(row_props, &property_mappings, &id_col_strs)?;
        }
        // First value sets an undeclared property's type (#1436):
        // the whole batch is validated before its INSERT runs.
        let mut type_writes: Vec<ColumnWrite> = Vec::new();
        for row_props in &batch {
            for (cypher_name, value) in row_props {
                if cypher_name == id_key {
                    continue;
                }
                let col_name = property_mappings
                    .get(cypher_name.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| cypher_name.clone());
                if let Some((category, ch_type)) = write_helpers::value_category(value) {
                    type_writes.push(ColumnWrite::typed(
                        &node_schema.database,
                        &node_schema.table_name,
                        col_name,
                        category,
                        ch_type,
                    ));
                }
            }
        }
        self.prepare_property_types(&type_writes)?;
        let mut all_columns: Vec<String> = Vec::new();
        let mut seen_columns = std::collections::HashSet::new();
        for row_props in &batch {
            if row_props.contains_key(id_key) && !seen_columns.contains(id_key) {
                all_columns.push(id_key.to_string());
                seen_columns.insert(id_key.to_string());
            }
            for cypher_name in row_props.keys() {
                if cypher_name == id_key {
                    continue;
                }
                let col_name = property_mappings
                    .get(cypher_name.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| cypher_name.clone());
                if !seen_columns.contains(&col_name) {
                    all_columns.push(col_name.clone());
                    seen_columns.insert(col_name);
                }
            }
        }
        let mut reverse_map: HashMap<String, String> = HashMap::new();
        for (cypher_name, ch_col) in &property_mappings {
            reverse_map.insert(ch_col.to_string(), cypher_name.to_string());
        }
        let mut all_values_rows = Vec::new();
        let mut ids = Vec::new();
        for row_props in &batch {
            let node_id = if let Some(v) = row_props.get(id_key) {
                match v {
                    Value::String(s) => s.clone(),
                    other => other
                        .to_sql_literal()
                        .map_err(EmbeddedError::Validation)?
                        .trim_matches('\'')
                        .to_string(),
                }
            } else {
                uuid::Uuid::new_v4().to_string()
            };
            ids.push(node_id.clone());
            let mut row_values = Vec::new();
            for col in &all_columns {
                if col == id_key {
                    row_values.push(
                        Value::String(node_id.clone())
                            .to_sql_literal()
                            .map_err(EmbeddedError::Validation)?,
                    );
                } else {
                    let cypher_name = reverse_map.get(col).unwrap_or(col);
                    if let Some(val) = row_props.get(cypher_name) {
                        row_values.push(val.to_sql_literal().map_err(EmbeddedError::Validation)?);
                    } else {
                        row_values.push("DEFAULT".to_string());
                    }
                }
            }
            all_values_rows.push(row_values);
        }
        let sql = write_helpers::build_insert_sql(
            &node_schema.database,
            &node_schema.table_name,
            &all_columns,
            &all_values_rows,
        );
        self.execute_sql(&sql)?;
        Ok(ids)
    }

    /// Create multiple edges in a single batch INSERT.
    pub fn create_edges(
        &self,
        edge_type: &str,
        batch: Vec<(String, String, HashMap<String, Value>)>,
    ) -> Result<(), EmbeddedError> {
        if batch.is_empty() {
            return Ok(());
        }
        let rel_schema = self.get_rel_schema(edge_type)?;
        let from_id_cols = rel_schema.from_id.columns();
        let to_id_cols = rel_schema.to_id.columns();
        let mut id_col_strs: Vec<&str> = Vec::new();
        id_col_strs.extend(from_id_cols.iter().copied());
        id_col_strs.extend(to_id_cols.iter().copied());
        let from_col = from_id_cols.first().copied().unwrap_or("from_id");
        let to_col = to_id_cols.first().copied().unwrap_or("to_id");
        let property_mappings =
            write_helpers::extract_property_mappings(&rel_schema.property_mappings);
        for (_, _, row_props) in &batch {
            write_helpers::validate_properties(row_props, &property_mappings, &id_col_strs)?;
        }
        // First value sets an undeclared edge property's type (#1436).
        let mut type_writes: Vec<ColumnWrite> = Vec::new();
        for (_, _, row_props) in &batch {
            for (cypher_name, value) in row_props {
                let col_name = property_mappings
                    .get(cypher_name.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| cypher_name.clone());
                if !id_col_strs.contains(&col_name.as_str()) {
                    if let Some((category, ch_type)) = write_helpers::value_category(value) {
                        type_writes.push(ColumnWrite::typed(
                            &rel_schema.database,
                            &rel_schema.table_name,
                            col_name,
                            category,
                            ch_type,
                        ));
                    }
                }
            }
        }
        self.prepare_property_types(&type_writes)?;
        let mut prop_columns: Vec<String> = Vec::new();
        let mut seen_columns = std::collections::HashSet::new();
        for (_, _, row_props) in &batch {
            for cypher_name in row_props.keys() {
                let col_name = property_mappings
                    .get(cypher_name.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| cypher_name.clone());
                if !seen_columns.contains(&col_name) {
                    prop_columns.push(col_name.clone());
                    seen_columns.insert(col_name);
                }
            }
        }
        let mut columns = vec![from_col.to_string(), to_col.to_string()];
        columns.extend(prop_columns.iter().cloned());
        let mut reverse_map: HashMap<String, String> = HashMap::new();
        for (cypher_name, ch_col) in &property_mappings {
            reverse_map.insert(ch_col.to_string(), cypher_name.to_string());
        }
        let mut all_values_rows = Vec::new();
        for (from_id, to_id, row_props) in &batch {
            let mut row_values = vec![
                Value::String(from_id.clone())
                    .to_sql_literal()
                    .map_err(EmbeddedError::Validation)?,
                Value::String(to_id.clone())
                    .to_sql_literal()
                    .map_err(EmbeddedError::Validation)?,
            ];
            for col in &prop_columns {
                let cypher_name = reverse_map.get(col).unwrap_or(col);
                if let Some(val) = row_props.get(cypher_name) {
                    row_values.push(val.to_sql_literal().map_err(EmbeddedError::Validation)?);
                } else {
                    row_values.push("DEFAULT".to_string());
                }
            }
            all_values_rows.push(row_values);
        }
        let sql = write_helpers::build_insert_sql(
            &rel_schema.database,
            &rel_schema.table_name,
            &columns,
            &all_values_rows,
        );
        self.execute_sql(&sql)
    }

    /// Delete nodes matching the given label and filter criteria.
    ///
    /// Uses lightweight `DELETE FROM` — synchronous and low-overhead compared to
    /// the old `ALTER TABLE DELETE` mutation path.
    pub fn delete_nodes(
        &self,
        label: &str,
        filters: HashMap<String, Value>,
    ) -> Result<(), EmbeddedError> {
        let node_schema = self.get_node_schema(label)?;
        write_helpers::check_writable(node_schema.source.as_deref(), label)?;
        let id_columns = node_schema.node_id.id.columns();
        let id_col_strs: Vec<&str> = id_columns.to_vec();
        let property_mappings =
            write_helpers::extract_property_mappings(&node_schema.property_mappings);
        write_helpers::validate_properties(&filters, &property_mappings, &id_col_strs)?;
        let sql = write_helpers::build_delete_sql(
            &node_schema.database,
            &node_schema.table_name,
            &filters,
            &property_mappings,
            &id_col_strs,
        )?;
        self.execute_sql(&sql)?;
        Ok(())
    }

    /// Delete edges matching the given type and filter criteria.
    pub fn delete_edges(
        &self,
        edge_type: &str,
        filters: HashMap<String, Value>,
    ) -> Result<(), EmbeddedError> {
        let rel_schema = self.get_rel_schema(edge_type)?;
        write_helpers::check_writable(rel_schema.source.as_deref(), edge_type)?;
        let from_id_cols = rel_schema.from_id.columns();
        let to_id_cols = rel_schema.to_id.columns();
        let mut id_col_strs: Vec<&str> = Vec::new();
        id_col_strs.extend(from_id_cols.iter().copied());
        id_col_strs.extend(to_id_cols.iter().copied());
        let property_mappings =
            write_helpers::extract_property_mappings(&rel_schema.property_mappings);
        let mut extended_mappings = property_mappings.clone();
        let from_col = from_id_cols.first().copied().unwrap_or("from_id");
        let to_col = to_id_cols.first().copied().unwrap_or("to_id");
        extended_mappings.insert("from_id", from_col);
        extended_mappings.insert("to_id", to_col);
        write_helpers::validate_properties(&filters, &extended_mappings, &id_col_strs)?;
        let sql = write_helpers::build_delete_sql(
            &rel_schema.database,
            &rel_schema.table_name,
            &filters,
            &extended_mappings,
            &id_col_strs,
        )?;
        self.execute_sql(&sql)?;
        Ok(())
    }

    /// Import nodes from inline newline-delimited JSON (JSONEachRow format).
    pub fn import_json(&self, label: &str, json_lines: &str) -> Result<(), EmbeddedError> {
        let node_schema = self.get_node_schema(label)?;
        write_helpers::check_writable(node_schema.source.as_deref(), label)?;
        let id_columns = node_schema.node_id.id.columns();
        let id_col_strs: Vec<&str> = id_columns.to_vec();
        let property_mappings =
            write_helpers::extract_property_mappings(&node_schema.property_mappings);
        let (transformed_json, line_count) =
            write_helpers::transform_json_keys(json_lines, &property_mappings, &id_col_strs)?;
        if line_count == 0 {
            return Ok(());
        }
        // First value sets an undeclared property's type (#1436);
        // the transformed lines carry ClickHouse column names.
        let mut type_writes: Vec<ColumnWrite> = Vec::new();
        for line in transformed_json.lines() {
            let Ok(serde_json::Value::Object(obj)) = serde_json::from_str(line) else {
                continue;
            };
            for (col_name, value) in &obj {
                if id_col_strs.contains(&col_name.as_str()) {
                    continue;
                }
                if let Some((category, ch_type)) = write_helpers::json_value_category(value) {
                    type_writes.push(ColumnWrite::typed(
                        &node_schema.database,
                        &node_schema.table_name,
                        col_name.clone(),
                        category,
                        ch_type,
                    ));
                }
            }
        }
        self.prepare_property_types(&type_writes)?;
        let sql = format!(
            "INSERT INTO `{}`.`{}` FORMAT JSONEachRow\n{}",
            node_schema.database, node_schema.table_name, transformed_json
        );
        self.execute_sql(&sql)?;
        Ok(())
    }

    /// Import nodes from a JSON file (JSONEachRow format).
    pub fn import_json_file(&self, label: &str, file_path: &str) -> Result<(), EmbeddedError> {
        self.import_file_with_format(label, file_path, "JSONEachRow")
    }

    /// Import nodes from a CSV file (CSVWithNames format — first row is header).
    pub fn import_csv_file(&self, label: &str, file_path: &str) -> Result<(), EmbeddedError> {
        self.import_file_with_format(label, file_path, "CSVWithNames")
    }

    /// Import nodes from a Parquet file.
    pub fn import_parquet_file(&self, label: &str, file_path: &str) -> Result<(), EmbeddedError> {
        self.import_file_with_format(label, file_path, "Parquet")
    }

    /// Import nodes from a file, auto-detecting the format from the extension.
    ///
    /// Supported extensions: `.parquet`/`.pq`, `.csv`, `.tsv`/`.tab`,
    /// `.json`/`.ndjson`/`.jsonl`.
    ///
    /// **Column mapping**: File columns should use Cypher property names (mapped
    /// automatically via the schema's `property_mappings`) or ClickHouse column
    /// names directly (used as-is when no mapping applies).
    ///
    /// **Note**: This imports nodes only. For edge import from files, use
    /// `execute_sql()` with a manual `INSERT INTO ... SELECT ... FROM file()`.
    pub fn import_file(&self, label: &str, file_path: &str) -> Result<(), EmbeddedError> {
        let format = write_helpers::import_format_from_extension(file_path).ok_or_else(|| {
            EmbeddedError::Validation(format!(
                "Cannot determine import format from '{}'. \
                 Use import_csv_file(), import_parquet_file(), or import_json_file() instead.",
                file_path
            ))
        })?;
        self.import_file_with_format(label, file_path, format)
    }

    /// Internal: import nodes from a file with an explicit ClickHouse format name.
    fn import_file_with_format(
        &self,
        label: &str,
        file_path: &str,
        format: &str,
    ) -> Result<(), EmbeddedError> {
        if !std::path::Path::new(file_path).exists() {
            return Err(EmbeddedError::Io(format!("File not found: {}", file_path)));
        }
        write_helpers::validate_file_path(file_path)?;
        let node_schema = self.get_node_schema(label)?;
        write_helpers::check_writable(node_schema.source.as_deref(), label)?;
        let id_columns = node_schema.node_id.id.columns();
        let id_col_strs: Vec<&str> = id_columns.to_vec();
        let property_mappings =
            write_helpers::extract_property_mappings(&node_schema.property_mappings);
        let sql = write_helpers::build_import_file_sql(
            &node_schema.database,
            &node_schema.table_name,
            file_path,
            format,
            &property_mappings,
            &id_col_strs,
        );
        self.execute_sql(&sql)?;
        Ok(())
    }

    fn get_node_schema(
        &self,
        label: &str,
    ) -> Result<&clickgraph::graph_catalog::graph_schema::NodeSchema, EmbeddedError> {
        self.schema.all_node_schemas().get(label).ok_or_else(|| {
            EmbeddedError::Validation(format!(
                "Unknown node label '{}'. Valid labels: {:?}",
                label,
                self.schema.all_node_schemas().keys().collect::<Vec<_>>()
            ))
        })
    }

    fn get_rel_schema(
        &self,
        edge_type: &str,
    ) -> Result<&clickgraph::graph_catalog::graph_schema::RelationshipSchema, EmbeddedError> {
        self.schema.get_rel_schema(edge_type).map_err(|_| {
            EmbeddedError::Validation(format!(
                "Unknown relationship type '{}'. Valid types: {:?}",
                edge_type,
                self.schema
                    .get_relationships_schemas()
                    .keys()
                    .collect::<Vec<_>>()
            ))
        })
    }

    async fn export_async(
        &self,
        cypher: &str,
        output_path: &str,
        options: ExportOptions,
    ) -> Result<(), EmbeddedError> {
        use clickgraph::clickhouse_query_generator::cypher_to_sql;
        use clickgraph::server::query_context::{
            set_current_schema, with_query_context, QueryContext,
        };
        let schema = Arc::clone(&self.schema);
        let executor = Arc::clone(&self.executor);
        let cypher = cypher.to_string();
        let output_path = output_path.to_string();
        with_query_context(QueryContext::new(None), async move {
            set_current_schema(Arc::clone(&schema));
            let select_sql = cypher_to_sql(&cypher, &schema).map_err(EmbeddedError::Query)?;
            let export_sql = build_export_sql(&select_sql, &output_path, &options)
                .map_err(EmbeddedError::Query)?;
            executor
                .execute_text(&export_sql, "TabSeparated", None)
                .await
                .map_err(EmbeddedError::from)?;
            Ok(())
        })
        .await
    }

    /// Handle `CALL apoc.export.{csv|json|parquet}.query(...)` in embedded mode.
    ///
    /// Parses arguments, translates inner Cypher to SQL, builds export SQL, executes.
    /// Returns a single-row result with export status.
    async fn handle_export_call(&self, cypher: &str) -> Result<QueryResult, EmbeddedError> {
        use clickgraph::clickhouse_query_generator::cypher_to_sql;
        use clickgraph::open_cypher_parser;
        use clickgraph::open_cypher_parser::ast::CypherStatement;
        use clickgraph::procedures::apoc_export;
        use clickgraph::server::query_context::{
            set_current_schema, with_query_context, QueryContext,
        };
        let schema = Arc::clone(&self.schema);
        let executor = Arc::clone(&self.executor);
        // Strip comments before parsing: #516 made parse_cypher_statement
        // all-consuming, and (unlike `query_async`'s own dispatch parse) this
        // handler previously received the ORIGINAL un-stripped `cypher`.
        let cypher = open_cypher_parser::strip_comments(cypher);
        with_query_context(QueryContext::new(None), async move {
            set_current_schema(Arc::clone(&schema));
            let (_, stmt) = open_cypher_parser::parse_cypher_statement(&cypher)
                .map_err(|e| EmbeddedError::Query(format!("Parse error: {}", e)))?;
            let (proc_name, expressions): (String, Vec<_>) = match &stmt {
                CypherStatement::ProcedureCall(pc) => {
                    (pc.procedure_name.to_string(), pc.arguments.iter().collect())
                }
                CypherStatement::Query { query, .. } => {
                    let cc = query
                        .call_clause
                        .as_ref()
                        .ok_or_else(|| EmbeddedError::Query("No CALL clause found".to_string()))?;
                    (
                        cc.procedure_name.to_string(),
                        cc.arguments.iter().map(|a| &a.value).collect(),
                    )
                }
                CypherStatement::CopyTo(_) => {
                    return Err(EmbeddedError::Query(
                        "COPY TO should be handled before reaching APOC export path".to_string(),
                    ));
                }
            };
            let ch_format = apoc_export::format_from_procedure_name(&proc_name)
                .map_err(EmbeddedError::Query)?;
            let args =
                apoc_export::parse_export_call(&expressions).map_err(EmbeddedError::Query)?;
            let inner_sql =
                cypher_to_sql(&args.cypher_query, &schema).map_err(EmbeddedError::Query)?;
            let export_sql = apoc_export::build_export_sql(
                &inner_sql,
                &args.destination,
                ch_format,
                &args.config,
            )
            .map_err(EmbeddedError::Query)?;
            executor
                .execute_text(&export_sql, "TabSeparated", None)
                .await
                .map_err(EmbeddedError::from)?;
            Ok(QueryResult::new(
                vec![
                    "file".to_string(),
                    "format".to_string(),
                    "source".to_string(),
                ],
                vec![vec![
                    Value::String(args.destination),
                    Value::String(ch_format.to_string()),
                    Value::String(args.cypher_query),
                ]],
            ))
        })
        .await
    }

    /// Handle `COPY (<cypher>) TO '<destination>' [FORMAT <fmt>] [(options)]` in embedded mode.
    async fn handle_copy_to(
        &self,
        inner_cypher: &str,
        destination: &str,
        format: Option<&str>,
        options: &[(&str, clickgraph::open_cypher_parser::ast::Expression<'_>)],
    ) -> Result<QueryResult, EmbeddedError> {
        use clickgraph::clickhouse_query_generator::cypher_to_sql;
        use clickgraph::procedures::apoc_export;
        use clickgraph::server::query_context::{
            set_current_schema, with_query_context, QueryContext,
        };
        let ch_format = if let Some(fmt) = format {
            apoc_export::format_from_copy_format(fmt).map_err(EmbeddedError::Query)?
        } else {
            apoc_export::format_from_extension(destination).ok_or_else(|| {
                EmbeddedError::Query(format!(
                    "Cannot determine format from '{}'. Use FORMAT clause.",
                    destination
                ))
            })?
        };
        let config = apoc_export::ExportConfig::from_copy_options(options);
        let schema = Arc::clone(&self.schema);
        let executor = Arc::clone(&self.executor);
        let inner_cypher = inner_cypher.to_string();
        let destination = destination.to_string();
        with_query_context(QueryContext::new(None), async move {
            set_current_schema(Arc::clone(&schema));
            let inner_sql = cypher_to_sql(&inner_cypher, &schema).map_err(EmbeddedError::Query)?;
            let export_sql =
                apoc_export::build_export_sql(&inner_sql, &destination, ch_format, &config)
                    .map_err(EmbeddedError::Query)?;
            executor
                .execute_text(&export_sql, "TabSeparated", None)
                .await
                .map_err(EmbeddedError::from)?;
            Ok(QueryResult::new(
                vec![
                    "file".to_string(),
                    "format".to_string(),
                    "source".to_string(),
                ],
                vec![vec![
                    Value::String(destination),
                    Value::String(ch_format.to_string()),
                    Value::String(inner_cypher),
                ]],
            ))
        })
        .await
    }

    /// Handle `CALL db.index.vector.queryNodes(...)` in embedded mode.
    async fn handle_vector_search_call(&self, cypher: &str) -> Result<QueryResult, EmbeddedError> {
        use clickgraph::open_cypher_parser;
        use clickgraph::open_cypher_parser::ast::CypherStatement;
        use clickgraph::procedures::vector_search;
        let schema = Arc::clone(&self.schema);
        let executor = Arc::clone(&self.executor);
        // Strip comments before parsing: #516 made parse_cypher_statement
        // all-consuming, and (unlike `query_async`'s own dispatch parse) this
        // handler previously received the ORIGINAL un-stripped `cypher`.
        let cypher = open_cypher_parser::strip_comments(cypher);
        let (_, stmt) = open_cypher_parser::parse_cypher_statement(&cypher)
            .map_err(|e| EmbeddedError::Query(format!("Parse error: {}", e)))?;
        let expressions: Vec<_> = match &stmt {
            CypherStatement::ProcedureCall(pc) => pc.arguments.iter().collect(),
            CypherStatement::Query { query, .. } => {
                let cc = query
                    .call_clause
                    .as_ref()
                    .ok_or_else(|| EmbeddedError::Query("No CALL clause found".to_string()))?;
                cc.arguments.iter().map(|a| &a.value).collect()
            }
            CypherStatement::CopyTo(_) => {
                return Err(EmbeddedError::Query(
                    "Unexpected COPY TO in vector search context".to_string(),
                ));
            }
        };
        let search_args = vector_search::parse_vector_search_args(&expressions, None)
            .map_err(EmbeddedError::Query)?;
        let index_config = vector_search::resolve_vector_index(&schema, &search_args.index_name)
            .map_err(EmbeddedError::Query)?;
        let search_sql = vector_search::build_vector_search_sql(&search_args, index_config)
            .map_err(EmbeddedError::Query)?;
        let json_rows = executor
            .execute_json(&search_sql, None)
            .await
            .map_err(EmbeddedError::from)?;
        let columns: Vec<String> = if let Some(first_row) = json_rows.first() {
            if let serde_json::Value::Object(map) = first_row {
                map.keys().cloned().collect()
            } else {
                vec!["result".to_string()]
            }
        } else {
            return Ok(QueryResult::new(
                vec!["node".to_string(), "score".to_string()],
                vec![],
            ));
        };
        let rows: Vec<Vec<Value>> = json_rows
            .into_iter()
            .map(|row| match row {
                serde_json::Value::Object(map) => columns
                    .iter()
                    .map(|col| {
                        graph_value_cell(
                            &self.schema,
                            map.get(col).cloned().unwrap_or(serde_json::Value::Null),
                        )
                    })
                    .collect(),
                other => vec![graph_value_cell(&self.schema, other)],
            })
            .collect();
        Ok(QueryResult::new(columns, rows))
    }

    async fn handle_fulltext_search_call(
        &self,
        cypher: &str,
    ) -> Result<QueryResult, EmbeddedError> {
        use clickgraph::open_cypher_parser;
        use clickgraph::open_cypher_parser::ast::CypherStatement;
        use clickgraph::procedures::fulltext_search;
        let schema = Arc::clone(&self.schema);
        let executor = Arc::clone(&self.executor);
        // Strip comments before parsing: #516 made parse_cypher_statement
        // all-consuming, and (unlike `query_async`'s own dispatch parse) this
        // handler previously received the ORIGINAL un-stripped `cypher`.
        let cypher = open_cypher_parser::strip_comments(cypher);
        let (_, stmt) = open_cypher_parser::parse_cypher_statement(&cypher)
            .map_err(|e| EmbeddedError::Query(format!("Parse error: {}", e)))?;
        let expressions: Vec<_> = match &stmt {
            CypherStatement::ProcedureCall(pc) => pc.arguments.iter().collect(),
            CypherStatement::Query { query, .. } => {
                let cc = query
                    .call_clause
                    .as_ref()
                    .ok_or_else(|| EmbeddedError::Query("No CALL clause found".to_string()))?;
                cc.arguments.iter().map(|a| &a.value).collect()
            }
            CypherStatement::CopyTo(_) => {
                return Err(EmbeddedError::Query(
                    "Unexpected COPY TO in fulltext search context".to_string(),
                ));
            }
        };
        let search_args = fulltext_search::parse_fulltext_search_args(&expressions, None)
            .map_err(EmbeddedError::Query)?;
        let index_config =
            fulltext_search::resolve_fulltext_index(&schema, &search_args.index_name)
                .map_err(EmbeddedError::Query)?;
        let search_sql = fulltext_search::build_fulltext_search_sql(&search_args, index_config)
            .map_err(EmbeddedError::Query)?;
        let json_rows = executor
            .execute_json(&search_sql, None)
            .await
            .map_err(EmbeddedError::from)?;
        let columns: Vec<String> = if let Some(first_row) = json_rows.first() {
            if let serde_json::Value::Object(map) = first_row {
                map.keys().cloned().collect()
            } else {
                vec!["result".to_string()]
            }
        } else {
            return Ok(QueryResult::new(
                vec!["node".to_string(), "score".to_string()],
                vec![],
            ));
        };
        let rows: Vec<Vec<Value>> = json_rows
            .into_iter()
            .map(|row| match row {
                serde_json::Value::Object(map) => columns
                    .iter()
                    .map(|col| {
                        graph_value_cell(
                            &self.schema,
                            map.get(col).cloned().unwrap_or(serde_json::Value::Null),
                        )
                    })
                    .collect(),
                other => vec![graph_value_cell(&self.schema, other)],
            })
            .collect();
        Ok(QueryResult::new(columns, rows))
    }

    /// Run `f`, which only translates Cypher, with the servers' stack
    /// (`CLICKGRAPH_THREAD_STACK_MB`, default 128 MB), on a translation pool
    /// worker (`clickgraph::translate::on_translation_stack`): on the
    /// caller's thread (8 MB for a main thread, 2 MB for a spawned Rust
    /// thread) a long statement overflowed it and aborted the caller's
    /// process (#1373). A short statement runs inline.
    fn on_translation_stack<T: Send>(
        &self,
        cypher: &str,
        f: impl FnOnce() -> Result<T, EmbeddedError> + Send,
    ) -> Result<T, EmbeddedError> {
        clickgraph::translate::on_translation_stack(cypher, f).map_err(EmbeddedError::Query)?
    }

    /// [`Self::on_translation_stack`] for an entry point that also runs the
    /// SQL: on a thread of its own (`translate::on_translation_thread`), so
    /// a long-running query never holds a pool worker. Every Cypher entry
    /// point of the connection, and so FFI, Go, Python and `cg`, runs
    /// through one of the two.
    fn on_query_thread<T: Send>(
        &self,
        cypher: &str,
        f: impl FnOnce() -> Result<T, EmbeddedError> + Send,
    ) -> Result<T, EmbeddedError> {
        clickgraph::translate::on_translation_thread(cypher, f).map_err(EmbeddedError::Query)?
    }

    /// Wrap a future with the configured query timeout (if any).
    async fn with_timeout<T>(
        &self,
        fut: impl std::future::Future<Output = Result<T, EmbeddedError>>,
    ) -> Result<T, EmbeddedError> {
        if self.query_timeout_ms > 0 {
            tokio::time::timeout(std::time::Duration::from_millis(self.query_timeout_ms), fut)
                .await
                .map_err(|_| {
                    EmbeddedError::Query(format!(
                        "Query timed out after {}ms",
                        self.query_timeout_ms
                    ))
                })?
        } else {
            fut.await
        }
    }

    fn get_remote_executor(&self) -> Result<&Arc<dyn QueryExecutor>, EmbeddedError> {
        self.remote_executor.as_ref().ok_or_else(|| {
            EmbeddedError::Query(
                "No remote executor configured. Provide RemoteConfig when opening the database."
                    .to_string(),
            )
        })
    }

    /// Execute a Cypher query using the specified executor and return a tabular result.
    async fn query_with_executor_async(
        &self,
        cypher: &str,
        executor: &Arc<dyn QueryExecutor>,
    ) -> Result<QueryResult, EmbeddedError> {
        use clickgraph::clickhouse_query_generator::cypher_to_sql_with_id_columns;
        use clickgraph::server::bolt_protocol::result_transformer::element_id_number;
        use clickgraph::server::query_context::{
            set_current_dialect, set_current_schema, with_query_context, QueryContext,
        };
        let schema = Arc::clone(&self.schema);
        let executor = Arc::clone(executor);
        let cypher = cypher.to_string();
        let dialect = self.db.dialect;
        with_query_context(QueryContext::new(None), async move {
            set_current_dialect(dialect);
            set_current_schema(Arc::clone(&schema));
            let compile_start = Instant::now();
            // `id(r)` columns hold an element id, returned as Bolt's number
            // for it (P-4c S11l).
            let (final_sql, id_columns) =
                cypher_to_sql_with_id_columns(&cypher, &schema).map_err(EmbeddedError::Query)?;
            let compile_time_ms = compile_start.elapsed().as_secs_f64() * 1000.0;
            let exec_start = Instant::now();
            let json_rows = executor
                .execute_json(&final_sql, None)
                .await
                .map_err(EmbeddedError::from)?;
            let execution_time_ms = exec_start.elapsed().as_secs_f64() * 1000.0;
            let mut column_names: Vec<String> = Vec::new();
            let mut rows: Vec<Vec<Value>> = Vec::new();
            for json_row in json_rows {
                if let serde_json::Value::Object(mut obj) = json_row {
                    for c in &id_columns {
                        if let Some(v) = obj.get_mut(c) {
                            *v = element_id_number(v.take());
                        }
                    }
                    if column_names.is_empty() {
                        column_names = obj.keys().cloned().collect();
                    }
                    let row_vals: Vec<Value> = column_names
                        .iter()
                        .map(|col| {
                            obj.get(col)
                                .cloned()
                                .map(|v| graph_value_cell(&schema, v))
                                .unwrap_or(Value::Null)
                        })
                        .collect();
                    rows.push(row_vals);
                }
            }
            Ok(QueryResult::with_timing(
                column_names,
                rows,
                compile_time_ms,
                execution_time_ms,
            ))
        })
        .await
    }

    /// Execute a Cypher query using the specified executor and return a graph result.
    async fn query_graph_async(
        &self,
        cypher: &str,
        executor: &Arc<dyn QueryExecutor>,
    ) -> Result<GraphResult, EmbeddedError> {
        use clickgraph::clickhouse_query_generator::cypher_to_sql_with_metadata;
        use clickgraph::server::query_context::{
            set_current_dialect, set_current_schema, with_query_context, QueryContext,
        };
        let schema = Arc::clone(&self.schema);
        let executor = Arc::clone(executor);
        let cypher = cypher.to_string();
        let dialect = self.db.dialect;
        with_query_context(QueryContext::new(None), async move {
            set_current_dialect(dialect);
            set_current_schema(Arc::clone(&schema));
            // A GDS host segment's rows are stream rows, not a
            // node/edge graph: refuse by name here (lowering would
            // refuse it anyway, less clearly) and point at `query()`,
            // which executes it through the segmented executor.
            if clickgraph::executor::host_segment::plan_if_segmented(&cypher, &schema).is_some() {
                return Err(EmbeddedError::Query(
                    "Not supported: GDS host-segment statements (gds.graph.project / \
                     gds.*.stream) produce stream rows, not a node/edge graph — \
                     use query() for GDS stream rows"
                        .to_string(),
                ));
            }
            let (sql, metadata) =
                cypher_to_sql_with_metadata(&cypher, &schema).map_err(EmbeddedError::Query)?;
            let json_rows = executor
                .execute_json(&sql, None)
                .await
                .map_err(EmbeddedError::from)?;
            Ok(transform_rows_to_graph(&json_rows, &metadata, &schema))
        })
        .await
    }

    async fn query_async(&self, cypher: &str) -> Result<QueryResult, EmbeddedError> {
        // The statement front end (`translate::prepared`, shared with the
        // servers): the prelude (`CYPHER ..`) is read and dropped and
        // comments are stripped, so dispatch reads what `handle_write_async`
        // and the read path parse. Whether the statement writes is read over
        // every UNION arm (#1447: the first arm's legacy parse decided).
        let prepared = clickgraph::translate::PreparedStatement::parse(cypher)
            .map_err(|e| EmbeddedError::Query(e.to_string()))?;
        // EXPLAIN must not run the statement (a write would be applied).
        if prepared.prelude.mode != clickgraph::translate::prepared::ExecutionMode::Run {
            return Err(EmbeddedError::Query(
                "Not supported: EXPLAIN / PROFILE (`query_to_sql` returns the SQL a query runs)"
                    .to_string(),
            ));
        }
        // One schema, which USE does not choose; arms naming different
        // graphs are refused, as on the servers.
        prepared
            .targets
            .named_graph()
            .map_err(|e| EmbeddedError::Query(e.to_string()))?;
        let text = prepared.text();
        if let Ok((_, stmt)) = clickgraph::open_cypher_parser::parse_cypher_statement(text) {
            if let clickgraph::open_cypher_parser::ast::CypherStatement::CopyTo(ref copy_stmt) =
                stmt
            {
                return self
                    .handle_copy_to(
                        copy_stmt.query,
                        copy_stmt.destination,
                        copy_stmt.format,
                        &copy_stmt.options,
                    )
                    .await;
            }
            let proc_name = match &stmt {
                clickgraph::open_cypher_parser::ast::CypherStatement::ProcedureCall(pc) => {
                    Some(pc.procedure_name.to_string())
                }
                clickgraph::open_cypher_parser::ast::CypherStatement::Query { query, .. } => query
                    .call_clause
                    .as_ref()
                    .map(|cc| cc.procedure_name.to_string()),
                clickgraph::open_cypher_parser::ast::CypherStatement::CopyTo(_) => None,
            };
            if let Some(name) = proc_name {
                if clickgraph::procedures::is_sql_procedure(&name) {
                    clickgraph::procedures::executor::sql_procedure_tail_refused(&stmt)
                        .map_err(EmbeddedError::Query)?;
                }
                if clickgraph::procedures::apoc_export::is_export_procedure(&name) {
                    return self.handle_export_call(text).await;
                }
                if clickgraph::procedures::vector_search::is_vector_search_procedure(&name) {
                    return self.handle_vector_search_call(text).await;
                }
                if clickgraph::procedures::fulltext_search::is_fulltext_search_procedure(&name) {
                    return self.handle_fulltext_search_call(text).await;
                }
            }
        }
        // Any statement with a write clause (CREATE / SET / DELETE / REMOVE)
        // in any arm enters the write pipeline, which executes it or refuses
        // it clearly (a write in a UNION: "an updating clause in a UNION");
        // the read path would answer "ClickGraph is read-only".
        if prepared.targets.is_write() {
            return self.handle_write_async(text).await;
        }
        // GDS host segments (`gds.wcc.stream`, dijkstra, in-statement
        // graph project/drop) generate no SQL: lowering refuses them.
        // Route a bound host-segment statement through the servers'
        // segmented executor over this connection's executor. A parse or
        // bind failure falls through untouched — the read path's own
        // errors stay canonical; a bound host segment's execution
        // errors (setting-off, cap refusals) are loud, never a fallback.
        if let Some(result) = self.query_host_segment_async(text).await? {
            return Ok(result);
        }
        self.query_with_executor_async(text, &self.executor).await
    }

    /// Execute `cypher` through the host-segment executor when its bound
    /// plan holds a host segment; `None` (the caller falls through to
    /// the read path) when it does not parse, does not bind, or holds
    /// none. Projections are statement-scoped — a graph projected in an
    /// earlier statement is unknown here, exactly as on the servers;
    /// this slice builds no cross-statement registry.
    async fn query_host_segment_async(
        &self,
        cypher: &str,
    ) -> Result<Option<QueryResult>, EmbeddedError> {
        use clickgraph::server::query_context::{
            set_current_dialect, set_current_schema, with_query_context, QueryContext,
        };
        let route_start = Instant::now();
        let schema = Arc::clone(&self.schema);
        let executor = Arc::clone(&self.executor);
        let dialect = self.db.dialect;
        let cypher = cypher.to_string();
        with_query_context(QueryContext::new(None), async move {
            set_current_dialect(dialect);
            set_current_schema(Arc::clone(&schema));
            let Ok((_, stmt)) =
                clickgraph::open_cypher_parser::clause_list::parse_clause_statement(&cypher)
            else {
                return Ok(None);
            };
            let Ok(bound) = clickgraph::bound_plan::bind_statement(&stmt, &schema) else {
                return Ok(None);
            };
            if !clickgraph::executor::host_segment::contains_host_segment(&bound) {
                return Ok(None);
            }
            let compile_time_ms = route_start.elapsed().as_secs_f64() * 1000.0;
            let params: HashMap<String, serde_json::Value> = HashMap::new();
            let options = clickgraph::executor::host_segment::segment_options(None, None, None);
            let exec_start = Instant::now();
            let segmented = clickgraph::executor::host_segment::execute_statement(
                &bound,
                &schema,
                executor.as_ref(),
                &params,
                &options,
                None,
            )
            .await
            .map_err(EmbeddedError::Query)?;
            let execution_time_ms = exec_start.elapsed().as_secs_f64() * 1000.0;
            Ok(Some(segmented_to_query_result(
                &schema,
                segmented,
                compile_time_ms,
                execution_time_ms,
            )))
        })
        .await
    }

    /// Plan, render, and execute a Cypher write query (CREATE / SET /
    /// DELETE / REMOVE). Returns Neo4j-compatible counters as a single-row
    /// `QueryResult` per Decision 0.8 of the embedded-writes design — or,
    /// when the statement also carries a RETURN clause, its rows (the
    /// write planner's read, run before the writes after a DELETE and after
    /// them otherwise: `bound_plan::write`) with the write counters attached
    /// via `QueryResult::get_write_counters()`. What the write planner does
    /// not plan is an error ([`write_not_supported`]).
    async fn handle_write_async(&self, cypher: &str) -> Result<QueryResult, EmbeddedError> {
        use clickgraph::server::query_context::{
            set_current_schema, with_query_context, QueryContext,
        };

        let schema = Arc::clone(&self.schema);
        let executor = Arc::clone(&self.executor);
        let executor_kind = self.db.executor_kind;
        let cypher = cypher.to_string();

        with_query_context(QueryContext::new(None), async move {
            set_current_schema(Arc::clone(&schema));

            let compile_start = Instant::now();

            let cleaned = clickgraph::open_cypher_parser::strip_comments(&cypher);

            // Writes run on the embedded chdb backend only (Decision 0.1).
            if executor_kind != crate::database::ExecutorKind::EmbeddedChdb {
                return Err(EmbeddedError::Query(format!(
                    "Write rejected: Cypher write clauses (CREATE/SET/DELETE/REMOVE) are only \
                     supported in embedded chdb mode; this connection is `{executor_kind:?}`. Use \
                     `Database::new(schema, SystemConfig)` (with the `embedded` feature) to \
                     enable writes."
                )));
            }

            // The bound plan's write planner (S13): what it does not plan is
            // not supported (S14b; the legacy write planner is gone).
            let planned = match clickgraph::bound_plan::write::plan_write(&cleaned, &schema) {
                Ok(plan) => plan,
                Err(clickgraph::bound_plan::write::WritePlanError::Rejected(e)) => {
                    return Err(EmbeddedError::Query(format!("Write rejected: {e}")));
                }
                Err(clickgraph::bound_plan::write::WritePlanError::Unsupported(why)) => {
                    return Err(EmbeddedError::Query(write_not_supported(&why)));
                }
            };
            // A RETURN after the writes: read before them (after a DELETE)
            // or after (S13c / S13d).
            let has_return = planned.ret.is_some();
            let bound_return = planned.ret;
            let return_before = planned.ret_before;
            let write_plan = planned.plan;
            let compile_time_ms = compile_start.elapsed().as_secs_f64() * 1000.0;

            // Resolve counters via `count()` probes against the same
            // WHERE that each lightweight DELETE / UPDATE will use, then
            // execute the mutations themselves. The probes run *before*
            // the writes so the count reflects the matched-but-not-yet-
            // mutated row set — DELETE / UPDATE are naturally idempotent
            // against the probe's snapshot for the chdb workload here.
            // INSERT counts are exact and don't need a probe.
            let exec_start = Instant::now();
            // A RETURN after a DELETE reads the records before the writes.
            let rows_before = match (&bound_return, return_before) {
                (Some(sql), true) => Some(
                    executor
                        .execute_json(sql, None)
                        .await
                        .map_err(EmbeddedError::from)?,
                ),
                _ => None,
            };
            // First-value property types (#1436): validate the whole
            // statement's writes and alter/record newly set columns
            // before any statement of it runs. A mismatch fails the
            // statement with nothing written. All three collects run
            // on the plan as written, before `read_ids` below: it
            // materializes a multi-statement INSERT's SELECT into
            // VALUES rows (the record snapshot), and those JSON rows
            // must not be reclassified — the DESCRIBE path already
            // types that INSERT (#1681), and an empty one's rows drop
            // there.
            let type_writes = collect_write_values(&write_plan, &schema);
            // #1665: computed values (a SET's RHS, a CREATE's computed
            // property) the literal classifier could not decide are
            // typed here, before anything is written.
            let computed_writes = collect_computed_writes(&write_plan, &schema);
            // #1681: a CREATE…SELECT's values are typed from
            // `DESCRIBE TABLE (<select>)`, never from read-back rows.
            let select_writes = collect_insert_selects(&write_plan, &schema);
            let write_plan = read_ids(write_plan, &executor).await?;
            apply_first_value_types(
                &schema,
                &executor,
                &type_writes,
                &computed_writes,
                &select_writes,
            )
            .await?;
            let counters = execute_write(&write_plan, &executor).await?;
            let execution_time_ms = exec_start.elapsed().as_secs_f64() * 1000.0;

            if !has_return {
                // Pure-write path: surface counters as a synthetic 4-column
                // single-row result for back-compat with Phase 5a/5b.
                let column_names = vec![
                    "nodes_created".to_string(),
                    "properties_set".to_string(),
                    "nodes_deleted".to_string(),
                    "relationships_deleted".to_string(),
                ];
                let row = vec![
                    Value::Int64(counters.nodes_created as i64),
                    Value::Int64(counters.properties_set as i64),
                    Value::Int64(counters.nodes_deleted as i64),
                    Value::Int64(counters.relationships_deleted as i64),
                ];
                return Ok(QueryResult::with_timing(
                    column_names,
                    vec![row],
                    compile_time_ms,
                    execution_time_ms,
                ));
            }

            // A write with a RETURN: its rows (read before the writes, or
            // now), with the write counters attached via the side-channel.
            let read_compile_start = Instant::now();
            let Some(read_sql) = bound_return else {
                return Err(EmbeddedError::Query(
                    "Internal error: a write with a RETURN planned no read".to_string(),
                ));
            };
            let read_compile_ms = read_compile_start.elapsed().as_secs_f64() * 1000.0;

            let read_exec_start = Instant::now();
            let json_rows = match rows_before {
                Some(rows) => rows,
                None => executor
                    .execute_json(&read_sql, None)
                    .await
                    .map_err(EmbeddedError::from)?,
            };
            let read_exec_ms = read_exec_start.elapsed().as_secs_f64() * 1000.0;

            let mut column_names: Vec<String> = Vec::new();
            let mut rows: Vec<Vec<Value>> = Vec::new();
            for json_row in json_rows {
                if let serde_json::Value::Object(obj) = json_row {
                    if column_names.is_empty() {
                        column_names = obj.keys().cloned().collect();
                    }
                    let row_vals: Vec<Value> = column_names
                        .iter()
                        .map(|col| {
                            obj.get(col)
                                .cloned()
                                .map(|v| graph_value_cell(&schema, v))
                                .unwrap_or(Value::Null)
                        })
                        .collect();
                    rows.push(row_vals);
                }
            }

            let mut counter_map: HashMap<String, i64> = HashMap::new();
            counter_map.insert("nodes_created".to_string(), counters.nodes_created as i64);
            counter_map.insert("properties_set".to_string(), counters.properties_set as i64);
            counter_map.insert("nodes_deleted".to_string(), counters.nodes_deleted as i64);
            counter_map.insert(
                "relationships_deleted".to_string(),
                counters.relationships_deleted as i64,
            );

            Ok(QueryResult::with_timing_and_counters(
                column_names,
                rows,
                compile_time_ms + read_compile_ms,
                execution_time_ms + read_exec_ms,
                counter_map,
            ))
        })
        .await
    }
}

/// The ids a statement's operations read first ([`RowSource::Read`]: a
/// write of several statements reads each operation's ids before any runs,
/// and a DELETE whose subquery has CTEs, which it resolves in its target's
/// database), read and given as literals, at most `IDS_PER_STATEMENT` per
/// statement; an operation of no ids is dropped.
async fn read_ids(
    plan: clickgraph::render_plan::WriteRenderPlan,
    executor: &Arc<dyn QueryExecutor>,
) -> Result<clickgraph::render_plan::WriteRenderPlan, EmbeddedError> {
    use clickgraph::render_plan::render_expr::{Literal, RenderExpr};
    use clickgraph::render_plan::write_render::{RowSource, WriteRenderPlan};
    const IDS_PER_STATEMENT: usize = 5_000;
    fn source(plan: &WriteRenderPlan) -> Option<&RowSource> {
        match plan {
            WriteRenderPlan::Update(u) => Some(&u.source),
            WriteRenderPlan::Delete(d) => Some(&d.source),
            WriteRenderPlan::Check(c) => Some(&c.source),
            WriteRenderPlan::Insert(_) | WriteRenderPlan::Sequence(_) => None,
        }
    }
    fn source_mut(plan: &mut WriteRenderPlan) -> Option<&mut RowSource> {
        match plan {
            WriteRenderPlan::Update(u) => Some(&mut u.source),
            WriteRenderPlan::Delete(d) => Some(&mut d.source),
            WriteRenderPlan::Check(c) => Some(&mut c.source),
            WriteRenderPlan::Insert(_) | WriteRenderPlan::Sequence(_) => None,
        }
    }
    let mut ops = flatten(plan);
    // An INSERT of a SELECT read first ([`RowSource::Read`]: a
    // statement of several, its records read before any runs): its
    // rows, as VALUES (none: no INSERT). A single CREATE's `Sql`
    // select is NOT read back (#1681, replacing #1665b's read-back):
    // it stays an INSERT…SELECT, typed by DESCRIBE
    // (`collect_insert_selects`), so no value crosses JSON — `30.0`
    // stays a float, `inf` stays `inf`, a Bool stays a Bool — and a
    // large write never materializes its rows in Rust.
    let mut kept = Vec::with_capacity(ops.len());
    for mut op in ops {
        if let WriteRenderPlan::Insert(insert) = &mut op {
            let select_sql = match &insert.select {
                Some(RowSource::Read(sql)) => Some(sql.clone()),
                _ => None,
            };
            if let Some(sql) = select_sql {
                let rows = executor
                    .execute_json(&sql, None)
                    .await
                    .map_err(EmbeddedError::from)?;
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    let serde_json::Value::Object(obj) = row else {
                        return Err(EmbeddedError::Query(format!(
                            "the rows of a CREATE (`{sql}`) are not records"
                        )));
                    };
                    // The planner aliases a CREATE value `__cg_v{i}` in
                    // column order; take them by that name (positional
                    // fallback for any other shape).
                    let mut row_values = Vec::with_capacity(insert.columns.len());
                    for i in 0..insert.columns.len() {
                        let cell = obj
                            .get(&format!("__cg_v{i}"))
                            .or_else(|| obj.values().nth(i))
                            .ok_or_else(|| {
                                EmbeddedError::Query(format!(
                                    "the rows of a CREATE (`{sql}`) miss column {i}"
                                ))
                            })?;
                        row_values.push(json_literal(cell)?);
                    }
                    values.push(row_values);
                }
                if values.is_empty() {
                    continue;
                }
                insert.rows = values;
                insert.select = None;
            }
        }
        kept.push(op);
    }
    ops = kept;
    // Every Read: the operations', and a check's exclusions.
    let mut reads: Vec<&String> = Vec::new();
    for op in &ops {
        if let Some(RowSource::Read(sql)) = source(op) {
            reads.push(sql);
        }
        if let WriteRenderPlan::Check(c) = op {
            for (_, s) in c.within.iter().flat_map(|t| &t.unless) {
                if let RowSource::Read(sql) = s {
                    reads.push(sql);
                }
            }
        }
    }
    let mut ids: HashMap<String, Vec<RenderExpr>> = HashMap::new();
    for sql in reads {
        if ids.contains_key(sql) {
            continue;
        }
        let rows = executor
            .execute_json(sql, None)
            .await
            .map_err(EmbeddedError::from)?;
        let mut values = Vec::with_capacity(rows.len());
        for row in rows {
            let serde_json::Value::Object(obj) = row else {
                return Err(EmbeddedError::Query(format!(
                    "the ids of a write (`{sql}`) are not rows of one column"
                )));
            };
            let value = match obj.values().next() {
                // A literal holds its text as Cypher writes it.
                Some(serde_json::Value::String(s)) => {
                    Literal::String(clickgraph::utils::sql_literal::value_as_cypher_text(s))
                }
                Some(serde_json::Value::Bool(b)) => Literal::Boolean(*b),
                Some(serde_json::Value::Number(n)) => match (n.as_i64(), n.as_f64()) {
                    (Some(i), _) => Literal::Integer(i),
                    (None, Some(f)) => Literal::Float(f),
                    (None, None) => {
                        return Err(EmbeddedError::Query(format!(
                            "a write's id {n} is out of range"
                        )))
                    }
                },
                // A NULL id is no node's.
                Some(serde_json::Value::Null) => continue,
                other => {
                    return Err(EmbeddedError::Query(format!(
                        "a write's id is not a scalar: {other:?}"
                    )))
                }
            };
            values.push(RenderExpr::Literal(value));
        }
        ids.insert(sql.clone(), values);
    }
    let mut out = Vec::new();
    for mut op in ops {
        // A check's exclusions: all their ids (none: no exclusion).
        if let WriteRenderPlan::Check(c) = &mut op {
            if let Some(t) = &mut c.within {
                t.unless = std::mem::take(&mut t.unless)
                    .into_iter()
                    .filter_map(|(column, s)| match s {
                        RowSource::Read(sql) => {
                            let read = &ids[&sql];
                            (!read.is_empty()).then(|| (column, RowSource::Ids(read.clone())))
                        }
                        s => Some((column, s)),
                    })
                    .collect();
            }
        }
        let Some(RowSource::Read(sql)) = source(&op) else {
            out.push(op);
            continue;
        };
        let sql = sql.clone();
        for chunk in ids[&sql].chunks(IDS_PER_STATEMENT) {
            let mut op = op.clone();
            if let Some(s) = source_mut(&mut op) {
                *s = RowSource::Ids(chunk.to_vec());
            }
            out.push(op);
        }
    }
    Ok(WriteRenderPlan::Sequence(out))
}

/// A value read from a row as a literal of an INSERT's `VALUES`.
fn json_literal(
    v: &serde_json::Value,
) -> Result<clickgraph::render_plan::render_expr::RenderExpr, EmbeddedError> {
    use clickgraph::render_plan::render_expr::{Literal, RenderExpr};
    Ok(match v {
        serde_json::Value::Null => RenderExpr::Literal(Literal::Null),
        serde_json::Value::Bool(b) => RenderExpr::Literal(Literal::Boolean(*b)),
        // A literal holds its text as Cypher writes it.
        serde_json::Value::String(s) => RenderExpr::Literal(Literal::String(
            clickgraph::utils::sql_literal::value_as_cypher_text(s),
        )),
        serde_json::Value::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => RenderExpr::Literal(Literal::Integer(i)),
            (None, Some(f)) => RenderExpr::Literal(Literal::Float(f)),
            (None, None) => {
                return Err(EmbeddedError::Query(format!(
                    "a CREATE value {n} is out of range"
                )))
            }
        },
        serde_json::Value::Array(items) => {
            RenderExpr::List(items.iter().map(json_literal).collect::<Result<_, _>>()?)
        }
        serde_json::Value::Object(_) => {
            return Err(EmbeddedError::Query(
                "a CREATE value that is a map is not supported".to_string(),
            ))
        }
    })
}

/// The operations of a plan, in order.
fn flatten(
    plan: clickgraph::render_plan::WriteRenderPlan,
) -> Vec<clickgraph::render_plan::WriteRenderPlan> {
    use clickgraph::render_plan::write_render::WriteRenderPlan;
    match plan {
        WriteRenderPlan::Sequence(ops) => ops.into_iter().flat_map(flatten).collect(),
        op => vec![op],
    }
}

/// Validate `writes` against the first-value type registry (#1436)
/// and, for each column this write sets, alter the placeholder
/// column and record its type — all before the caller's statements
/// run. A later value of another category is an error and nothing
/// is written (no ALTER, no registry row, no INSERT/UPDATE from the
/// caller). Writes with no classified value (DELETEs, NULLs,
/// expression values) run no registry statement at all.
///
/// `computed` are the #1665 values static literal classification
/// could not decide (a SET's RHS, a CREATE's computed property):
/// each is typed before writing — by the operand-class inference
/// over the raw SQL ([`infer_raw_category`]) where that decides, by
/// a read-only `toTypeName(...)` probe against the embedded session
/// where it does not, and, where it still cannot be typed, by a
/// loud refusal when its target column already has a declared or
/// previously set type (an unset column keeps the old behaviour:
/// the value sets nothing).
///
/// `selects` are the #1681 CREATE…SELECT inserts: each is typed by
/// `DESCRIBE TABLE (<select>)` ([`resolve_select_writes`]) — a
/// declared/set target from DESCRIBE alone, an undeclared one only
/// when the same select finds rows (a count probe), so an empty
/// result never sets a type. No row is read back.
async fn apply_first_value_types(
    schema: &GraphSchema,
    executor: &Arc<dyn QueryExecutor>,
    writes: &[ColumnWrite],
    computed: &[ComputedWrite],
    selects: &[InsertSelectWrite],
) -> Result<(), EmbeddedError> {
    if writes.iter().all(|w| w.category.is_none()) && computed.is_empty() && selects.is_empty() {
        return Ok(());
    }
    let declared = property_types::declared_states(schema);
    let mut databases: Vec<String> = writes.iter().map(|w| w.database.clone()).collect();
    databases.extend(computed.iter().map(|w| w.database.clone()));
    databases.extend(selects.iter().map(|s| s.database.clone()));
    databases.sort();
    databases.dedup();
    let mut registry = property_types::TypeRegistry::new();
    for database in &databases {
        executor
            .execute_text(
                &property_types::registry_ddl(database),
                "TabSeparated",
                None,
            )
            .await
            .map_err(EmbeddedError::from)?;
        let mut tables: Vec<String> = writes
            .iter()
            .filter(|w| &w.database == database)
            .map(|w| w.table.clone())
            .collect();
        tables.extend(
            computed
                .iter()
                .filter(|w| &w.database == database)
                .map(|w| w.table.clone()),
        );
        tables.extend(
            selects
                .iter()
                .filter(|s| &s.database == database)
                .map(|s| s.table.clone()),
        );
        tables.sort();
        tables.dedup();
        let rows = executor
            .execute_json(
                &property_types::registry_select_sql(database, &tables),
                None,
            )
            .await
            .map_err(EmbeddedError::from)?;
        registry.extend(property_types::rows_to_registry(database, &rows));
    }
    // The literal writes first: a mismatch among them fails before
    // any probe runs (and before any ALTER below).
    property_types::plan_writes(&registry, &declared, writes).map_err(EmbeddedError::Validation)?;
    let mut all_writes: Vec<ColumnWrite> = writes.to_vec();
    if !computed.is_empty() {
        all_writes =
            resolve_computed_writes(executor, &registry, &declared, writes, computed, all_writes)
                .await?;
    }
    if !selects.is_empty() {
        all_writes =
            resolve_select_writes(executor, &registry, &declared, all_writes, selects).await?;
    }
    let new_types = property_types::plan_writes(&registry, &declared, &all_writes)
        .map_err(EmbeddedError::Validation)?;
    for new_type in &new_types {
        let state = ColumnTypeState::set(new_type.category, new_type.ch_type.clone());
        for sql in [
            property_types::alter_modify_sql(
                &new_type.database,
                &new_type.table,
                &new_type.column,
                &new_type.ch_type,
            ),
            property_types::registry_delete_sql(
                &new_type.database,
                &new_type.table,
                &new_type.column,
            ),
            property_types::registry_insert_sql(
                &new_type.database,
                &new_type.table,
                &new_type.column,
                &state,
            ),
        ] {
            executor
                .execute_text(&sql, "TabSeparated", None)
                .await
                .map_err(EmbeddedError::from)?;
        }
    }
    Ok(())
}

/// The classified values of a write plan's INSERT rows and UPDATE
/// assignments, in plan order (ID/FK columns excluded). An INSERT
/// of a SELECT carries no values to classify.
fn collect_write_values(
    plan: &clickgraph::render_plan::WriteRenderPlan,
    schema: &GraphSchema,
) -> Vec<ColumnWrite> {
    use clickgraph::render_plan::write_render::WriteRenderPlan;
    let ids = property_types::id_columns(schema);
    let mut writes = Vec::new();
    for op in flatten(plan.clone()) {
        match &op {
            WriteRenderPlan::Insert(insert) if insert.select.is_none() => {
                for row in &insert.rows {
                    for (column, value) in insert.columns.iter().zip(row) {
                        let key = (
                            insert.database.clone(),
                            insert.table.clone(),
                            column.clone(),
                        );
                        if ids.contains(&key) {
                            continue;
                        }
                        if let Some((category, ch_type)) = render_expr_category(value) {
                            writes.push(ColumnWrite::typed(
                                insert.database.clone(),
                                insert.table.clone(),
                                column.clone(),
                                category,
                                ch_type,
                            ));
                        }
                    }
                }
            }
            WriteRenderPlan::Update(update) => {
                for (column, value) in &update.assignments {
                    let key = (
                        update.database.clone(),
                        update.table.clone(),
                        column.clone(),
                    );
                    if ids.contains(&key) {
                        continue;
                    }
                    if let Some((category, ch_type)) = render_expr_category(value) {
                        writes.push(ColumnWrite::typed(
                            update.database.clone(),
                            update.table.clone(),
                            column.clone(),
                            category,
                            ch_type,
                        ));
                    }
                }
            }
            _ => {}
        }
    }
    writes
}

/// One write value the literal classifier could not decide (#1665):
/// a SET assignment or an INSERT row value rendered as an
/// expression. `insert_row` distinguishes the probe shape (an
/// UPDATE's RHS reads its table's rows, an INSERT row's is a
/// constant of no table).
#[derive(Debug, Clone, PartialEq)]
struct ComputedWrite {
    database: String,
    table: String,
    column: String,
    sql: String,
    insert_row: bool,
}

/// The computed values of a write plan, in plan order (ID/FK columns
/// excluded, NULLs excluded: NULL is always allowed).
fn collect_computed_writes(
    plan: &clickgraph::render_plan::WriteRenderPlan,
    schema: &GraphSchema,
) -> Vec<ComputedWrite> {
    use clickgraph::render_plan::write_render::WriteRenderPlan;
    let ids = property_types::id_columns(schema);
    let mut writes = Vec::new();
    for op in flatten(plan.clone()) {
        match &op {
            WriteRenderPlan::Insert(insert) if insert.select.is_none() => {
                for row in &insert.rows {
                    for (column, value) in insert.columns.iter().zip(row) {
                        let key = (
                            insert.database.clone(),
                            insert.table.clone(),
                            column.clone(),
                        );
                        if ids.contains(&key) || render_expr_category(value).is_some() {
                            continue;
                        }
                        if !is_null_expr(value) {
                            writes.push(ComputedWrite {
                                database: insert.database.clone(),
                                table: insert.table.clone(),
                                column: column.clone(),
                                sql: expr_sql(value),
                                insert_row: true,
                            });
                        }
                    }
                }
            }
            WriteRenderPlan::Update(update) => {
                for (column, value) in &update.assignments {
                    let key = (
                        update.database.clone(),
                        update.table.clone(),
                        column.clone(),
                    );
                    if ids.contains(&key) || render_expr_category(value).is_some() {
                        continue;
                    }
                    if !is_null_expr(value) {
                        writes.push(ComputedWrite {
                            database: update.database.clone(),
                            table: update.table.clone(),
                            column: column.clone(),
                            sql: expr_sql(value),
                            insert_row: false,
                        });
                    }
                }
            }
            _ => {}
        }
    }
    writes
}

fn is_null_expr(expr: &clickgraph::render_plan::render_expr::RenderExpr) -> bool {
    use clickgraph::render_plan::render_expr::{Literal, RenderExpr};
    match expr {
        RenderExpr::Literal(Literal::Null) => true,
        RenderExpr::Raw(sql) => sql.trim().eq_ignore_ascii_case("null"),
        _ => false,
    }
}

fn expr_sql(expr: &clickgraph::render_plan::render_expr::RenderExpr) -> String {
    match expr {
        clickgraph::render_plan::render_expr::RenderExpr::Raw(sql) => sql.clone(),
        other => other.to_sql(),
    }
}

/// The effective state of `key` through the overlay `plan_writes`
/// would build: this write's earlier values, then the registry,
/// then the declared types.
fn effective_state(
    overlay: &HashMap<property_types::RegistryKey, ColumnTypeState>,
    registry: &property_types::TypeRegistry,
    declared: &property_types::TypeRegistry,
    key: &property_types::RegistryKey,
) -> ColumnTypeState {
    overlay
        .get(key)
        .cloned()
        .or_else(|| registry.get(key).cloned())
        .or_else(|| declared.get(key).cloned())
        .unwrap_or(ColumnTypeState::Unset)
}

/// The overlay `plan_writes` builds from `writes` alone: each
/// column's first classified value, where the registry/declared
/// state left it unset.
fn overlay_of(
    writes: &[ColumnWrite],
    registry: &property_types::TypeRegistry,
    declared: &property_types::TypeRegistry,
) -> HashMap<property_types::RegistryKey, ColumnTypeState> {
    let mut overlay: HashMap<property_types::RegistryKey, ColumnTypeState> = HashMap::new();
    for write in writes {
        let Some(category) = write.category else {
            continue;
        };
        let key = (
            write.database.clone(),
            write.table.clone(),
            write.column.clone(),
        );
        if effective_state(&overlay, registry, declared, &key) == ColumnTypeState::Unset {
            overlay.insert(
                key,
                ColumnTypeState::set(
                    category,
                    write
                        .ch_type
                        .clone()
                        .unwrap_or_else(|| "String".to_string()),
                ),
            );
        }
    }
    overlay
}

/// One CREATE…SELECT insert (#1681): its target table, its select,
/// and per non-ID column the column and its select alias index
/// (`__cg_v{i}`, `i` over ALL insert columns, ID columns included —
/// the planner's alias order).
#[derive(Debug, Clone, PartialEq)]
struct InsertSelectWrite {
    database: String,
    table: String,
    sql: String,
    columns: Vec<(String, usize)>,
}

/// The CREATE…SELECT inserts of a write plan, in plan order (ID/FK
/// columns excluded: they are never retyped). An insert of only ID
/// columns needs no typing and is skipped.
fn collect_insert_selects(
    plan: &clickgraph::render_plan::WriteRenderPlan,
    schema: &GraphSchema,
) -> Vec<InsertSelectWrite> {
    use clickgraph::render_plan::write_render::{RowSource, WriteRenderPlan};
    let ids = property_types::id_columns(schema);
    let mut writes = Vec::new();
    for op in flatten(plan.clone()) {
        let WriteRenderPlan::Insert(insert) = &op else {
            continue;
        };
        let Some(RowSource::Sql(sql) | RowSource::Read(sql)) = &insert.select else {
            continue;
        };
        let columns: Vec<(String, usize)> = insert
            .columns
            .iter()
            .enumerate()
            .filter_map(|(i, column)| {
                let key = (
                    insert.database.clone(),
                    insert.table.clone(),
                    column.clone(),
                );
                (!ids.contains(&key)).then(|| (column.clone(), i))
            })
            .collect();
        if !columns.is_empty() {
            writes.push(InsertSelectWrite {
                database: insert.database.clone(),
                table: insert.table.clone(),
                sql: sql.clone(),
                columns,
            });
        }
    }
    writes
}

/// Type each CREATE…SELECT column (#1681) and append the decided
/// ones to `all_writes` (the literal and computed writes so far).
/// ClickHouse decides: `DESCRIBE TABLE (<select>)` names every
/// value column's type without reading a row, so values cross no
/// JSON and the INSERT…SELECT runs unchanged afterwards. A
/// declared/set target is checked from DESCRIBE alone; an
/// undeclared one takes its type (or an unknown-type refusal) only
/// when the same select finds rows — DESCRIBE types even an empty
/// result, and an empty result must set nothing, so one count
/// probe per insert decides that case. Unknown (`Variant`, …) into
/// a typed target, or into an undeclared one with rows, is a loud
/// refusal before anything is written.
async fn resolve_select_writes(
    executor: &Arc<dyn QueryExecutor>,
    registry: &property_types::TypeRegistry,
    declared: &property_types::TypeRegistry,
    mut all_writes: Vec<ColumnWrite>,
    selects: &[InsertSelectWrite],
) -> Result<Vec<ColumnWrite>, EmbeddedError> {
    use property_types::DescribeCategory;
    let mut overlay = overlay_of(&all_writes, registry, declared);
    for sel in selects {
        let described = describe_select_types(executor, &sel.sql).await?;
        // (column, key, state, raw described type, its category)
        let mut decisions: Vec<(
            String,
            property_types::RegistryKey,
            ColumnTypeState,
            String,
            DescribeCategory,
        )> = Vec::with_capacity(sel.columns.len());
        for (column, index) in &sel.columns {
            let raw = described_type(&described, *index);
            let key = (sel.database.clone(), sel.table.clone(), column.clone());
            let state = effective_state(&overlay, registry, declared, &key);
            decisions.push((
                column.clone(),
                key,
                state,
                raw.clone(),
                property_types::describe_category(&raw),
            ));
        }
        let needs_count = decisions.iter().any(|(_, _, state, _, kind)| {
            *state == ColumnTypeState::Unset && *kind != DescribeCategory::Null
        });
        let empty = if needs_count {
            select_is_empty(executor, &sel.sql).await?
        } else {
            false
        };
        for (column, key, state, raw, kind) in decisions {
            match kind {
                DescribeCategory::Null => {}
                DescribeCategory::Unknown => {
                    // A list into an undeclared column is its text and
                    // sets no type, as a literal list is.
                    let list = raw.starts_with("Array(");
                    if state == ColumnTypeState::Unset && (empty || list) {
                        continue;
                    }
                    let target = match &state {
                        ColumnTypeState::Set { category, ch_type } => {
                            format!("is {} ({}) but the write has", category.as_str(), ch_type)
                        }
                        ColumnTypeState::Unset => "is undeclared but the write has".to_string(),
                    };
                    return Err(EmbeddedError::Validation(format!(
                        "property type mismatch: `{}`.`{}`.`{}` {} a value of unknown type \
                         (`{}`): nothing was written",
                        sel.database, sel.table, column, target, raw,
                    )));
                }
                DescribeCategory::Typed(mut category, base) => {
                    if state == ColumnTypeState::Unset && empty {
                        continue;
                    }
                    // Text into a date column is accepted when it spells
                    // dates, as a literal is.
                    if let (
                        PropertyCategory::String,
                        ColumnTypeState::Set {
                            category: PropertyCategory::Temporal,
                            ch_type,
                        },
                    ) = (category, &state)
                    {
                        let index = sel
                            .columns
                            .iter()
                            .find(|(name, _)| *name == column)
                            .map_or(0, |(_, index)| *index);
                        if select_text_casts_to(executor, &sel.sql, index, ch_type).await? {
                            category = PropertyCategory::TemporalText;
                        }
                    }
                    let setting = if state == ColumnTypeState::Unset {
                        let s = property_types::setting_ch_type(category, &base);
                        overlay.insert(key.clone(), ColumnTypeState::set(category, s.clone()));
                        s
                    } else {
                        base
                    };
                    all_writes.push(ColumnWrite::typed(
                        sel.database.clone(),
                        sel.table.clone(),
                        column,
                        category,
                        setting,
                    ));
                }
            }
        }
    }
    Ok(all_writes)
}

/// `DESCRIBE TABLE (<sql>)` as `(name, type)` rows in select order.
/// A failure (the select itself is invalid) propagates: the
/// INSERT…SELECT would fail the same way, and silently mistyping
/// it is worse.
async fn describe_select_types(
    executor: &Arc<dyn QueryExecutor>,
    sql: &str,
) -> Result<Vec<(Option<String>, String)>, EmbeddedError> {
    let rows = executor
        .execute_json(&format!("DESCRIBE TABLE ({sql})"), None)
        .await
        .map_err(EmbeddedError::from)?;
    Ok(rows
        .iter()
        .map(|row| {
            (
                row.get("name")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
                row.get("type")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect())
}

/// The described type of alias `__cg_v{index}`: by name when the
/// row carries one, else by position (DESCRIBE lists a select's
/// columns in order). A missing row describes nothing: unknown.
fn described_type(described: &[(Option<String>, String)], index: usize) -> String {
    let alias = format!("__cg_v{index}");
    described
        .iter()
        .find(|(name, _)| name.as_deref() == Some(alias.as_str()))
        .map(|(_, t)| t.clone())
        .or_else(|| described.get(index).map(|(_, t)| t.clone()))
        .unwrap_or_default()
}

/// Whether a select finds no rows: one `count()` over it. The
/// INSERT…SELECT's own counter probe counts it again at execution;
/// this probe runs only when an undeclared target needs the answer.
async fn select_is_empty(
    executor: &Arc<dyn QueryExecutor>,
    sql: &str,
) -> Result<bool, EmbeddedError> {
    let rows = executor
        .execute_json(
            &format!("SELECT count() AS __cg_count FROM ({sql}) AS __cg_rows"),
            None,
        )
        .await
        .map_err(EmbeddedError::from)?;
    let count = rows.first().and_then(|row| {
        row.get("__cg_count").and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_u64().map(|u| i64::try_from(u).unwrap_or(i64::MAX)))
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        })
    });
    match count {
        Some(0) => Ok(true),
        Some(_) => Ok(false),
        None => Err(EmbeddedError::Query(format!(
            "the count probe of a CREATE…SELECT (`{sql}`) found no count"
        ))),
    }
}

/// Whether every text a select gives for its column `index` reads as a
/// `ch_type`, by the conversion the INSERT itself makes (a text it cannot
/// read would be stored as NULL). One count; no row is read back.
async fn select_text_casts_to(
    executor: &Arc<dyn QueryExecutor>,
    sql: &str,
    index: usize,
    ch_type: &str,
) -> Result<bool, EmbeddedError> {
    let unreadable = format!(
        "SELECT * FROM ({sql}) AS __cg_text WHERE isNotNull(__cg_v{index}) \
         AND isNull(CAST(__cg_v{index} AS Nullable({ch_type})))"
    );
    select_is_empty(executor, &unreadable).await
}

/// Type each computed value (#1665) and append the decided ones to
/// `all_writes` (the literal writes) in plan order. Static
/// operand-class inference decides arithmetic over columns of
/// known category, literals and known functions; where it cannot,
/// a read-only `toTypeName(<rhs>)` probe against the embedded session
/// decides — its RHS is the write planner's own rendering, already
/// refused by the planner when it reads another variable, a
/// subquery, a CTE or a join (`lower_write_value`: a SET value is
/// a pure expression of its node's own row), so evaluating it in a
/// `SELECT … LIMIT 1` writes nothing. Still unknown into a typed
/// column: a loud error, nothing written.
async fn resolve_computed_writes(
    executor: &Arc<dyn QueryExecutor>,
    registry: &property_types::TypeRegistry,
    declared: &property_types::TypeRegistry,
    writes: &[ColumnWrite],
    computed: &[ComputedWrite],
    mut all_writes: Vec<ColumnWrite>,
) -> Result<Vec<ColumnWrite>, EmbeddedError> {
    let mut overlay = overlay_of(writes, registry, declared);
    for cw in computed {
        let key = (cw.database.clone(), cw.table.clone(), cw.column.clone());
        let state = effective_state(&overlay, registry, declared, &key);
        // Column categories of the RHS's table: declared and
        // registry types, plus what this write itself has set.
        let mut columns: HashMap<String, PropertyCategory> = HashMap::new();
        for (k, s) in declared.iter().chain(registry.iter()).chain(overlay.iter()) {
            if k.0 == cw.database && k.1 == cw.table {
                if let Some(category) = s.category() {
                    columns.insert(k.2.clone(), category);
                }
            }
        }
        match infer_raw_category(&cw.sql, &columns) {
            Inferred::Null => {}
            Inferred::Typed(category, ch_type) => {
                if state == ColumnTypeState::Unset {
                    overlay.insert(key, ColumnTypeState::set(category, ch_type.clone()));
                }
                all_writes.push(ColumnWrite::typed(
                    cw.database.clone(),
                    cw.table.clone(),
                    cw.column.clone(),
                    category,
                    ch_type,
                ));
            }
            Inferred::Unknown => {
                let ColumnTypeState::Set {
                    category: have,
                    ch_type,
                } = state
                else {
                    // No declared/set type: the old behaviour (the
                    // value sets nothing, ClickHouse handles it).
                    continue;
                };
                // The probe runs against the target table for an
                // UPDATE (its RHS reads that table's rows); an
                // INSERT row's value is a constant of no table.
                let probe_sql = if cw.insert_row {
                    format!("SELECT toTypeName({}) AS __cg_type", cw.sql)
                } else {
                    format!(
                        "SELECT toTypeName({}) AS __cg_type FROM `{}`.`{}` LIMIT 1",
                        cw.sql, cw.database, cw.table
                    )
                };
                match probe_value_category(executor, &probe_sql).await {
                    // ClickHouse's predicates (`startsWith`, `IN`) are
                    // `UInt8`, which is what a boolean column holds.
                    Some((_, ch_type))
                        if have == PropertyCategory::Boolean && ch_type == "UInt8" => {}
                    Some((category, ch_type)) => all_writes.push(ColumnWrite::typed(
                        cw.database.clone(),
                        cw.table.clone(),
                        cw.column.clone(),
                        category,
                        ch_type,
                    )),
                    None => {
                        return Err(EmbeddedError::Validation(format!(
                            "property type mismatch: `{}`.`{}`.`{}` is {} ({}) but the write \
                             has a value of unknown type (`{}`): nothing was written",
                            cw.database,
                            cw.table,
                            cw.column,
                            have.as_str(),
                            ch_type,
                            cw.sql,
                        )));
                    }
                }
            }
        }
    }
    Ok(all_writes)
}

/// Run a `toTypeName(...)` probe and map its answer to a category. Any
/// failure (no row — an empty table —, an error, an unmapped type
/// like an array or `Nothing`) is `None`: unknown.
async fn probe_value_category(
    executor: &Arc<dyn QueryExecutor>,
    sql: &str,
) -> Option<(PropertyCategory, String)> {
    let rows = executor.execute_json(sql, None).await.ok()?;
    let text = rows.first()?.get("__cg_type")?.as_str()?;
    probe_category(text)
}

/// A ClickHouse type name (a `toTypeName` answer) as a category and
/// base type; `None` for types no scalar property column holds.
/// The same mapping as a DESCRIBE answer (#1681:
/// [`property_types::describe_category`]), so a SET probe and a
/// CREATE…SELECT agree on every type name.
fn probe_category(ch_type: &str) -> Option<(PropertyCategory, String)> {
    match property_types::describe_category(ch_type) {
        property_types::DescribeCategory::Typed(category, base) => Some((category, base)),
        _ => None,
    }
}

/// What static inference over a rendered SQL expression decided.
#[derive(Debug, PartialEq)]
enum Inferred {
    /// Always NULL: allowed anywhere, sets nothing.
    Null,
    Typed(PropertyCategory, String),
    Unknown,
}

/// The operand class of a rendered SQL expression (#1665), in the
/// spirit of the lowering's `plain_value`/`shape` classes
/// (column/property classes + arithmetic rules): literals, columns
/// of known category (`columns`), arithmetic and comparisons over
/// decided operands, and the conversion/string functions the
/// renderer emits. Anything else is [`Inferred::Unknown`] — the
/// caller asks ClickHouse instead. Conservative by construction:
/// a parse failure, a trailing token or an unknown operand decides
/// nothing.
fn infer_raw_category(sql: &str, columns: &HashMap<String, PropertyCategory>) -> Inferred {
    let Some(toks) = tokenize_raw(sql) else {
        return Inferred::Unknown;
    };
    if toks.is_empty() {
        return Inferred::Unknown;
    }
    let mut parser = RawParser {
        toks: &toks,
        pos: 0,
        columns,
    };
    let cat = parser.parse_expr();
    if parser.pos != toks.len() {
        return Inferred::Unknown;
    }
    match cat {
        ExprCat::Null => Inferred::Null,
        ExprCat::Unknown => Inferred::Unknown,
        ExprCat::Integer => Inferred::Typed(PropertyCategory::Integer, "Int64".to_string()),
        ExprCat::Float => Inferred::Typed(PropertyCategory::Float, "Float64".to_string()),
        ExprCat::Boolean => Inferred::Typed(PropertyCategory::Boolean, "UInt8".to_string()),
        ExprCat::Str => Inferred::Typed(PropertyCategory::String, "String".to_string()),
        ExprCat::Temporal(ch) => Inferred::Typed(PropertyCategory::Temporal, ch.to_string()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum ExprCat {
    Null,
    Integer,
    Float,
    Boolean,
    Str,
    Temporal(&'static str),
    Unknown,
}

impl ExprCat {
    fn is_numeric(self) -> bool {
        matches!(self, ExprCat::Integer | ExprCat::Float)
    }

    /// Arithmetic over two decided operand classes.
    fn arith(self, other: ExprCat, op: &str) -> ExprCat {
        use ExprCat::*;
        if self == Null || other == Null {
            return Null;
        }
        if self == Unknown || other == Unknown {
            return Unknown;
        }
        if self.is_numeric() && other.is_numeric() {
            return match op {
                "/" => Float,
                _ if self == Float || other == Float => Float,
                _ => Integer,
            };
        }
        if op == "+" && self == Str && other == Str {
            return Str;
        }
        if op == "+" || op == "-" {
            if let Temporal(ch) = self {
                if other == Integer || matches!(other, Temporal(_)) && op == "+" {
                    return Temporal(ch);
                }
            }
            if let Temporal(ch) = other {
                if self == Integer && op == "+" {
                    return Temporal(ch);
                }
            }
        }
        Unknown
    }

    /// One class for values that must share a type (a CASE's
    /// branches through `if`/`coalesce`/`greatest`): the common
    /// class, numeric widening included; NULLs ignored.
    fn combine(args: &[ExprCat]) -> ExprCat {
        let mut decided: Option<ExprCat> = None;
        for arg in args {
            match arg {
                ExprCat::Unknown => return ExprCat::Unknown,
                ExprCat::Null => {}
                c => {
                    decided = Some(match decided {
                        None => *c,
                        Some(prev) => {
                            if prev == *c {
                                prev
                            } else if prev.is_numeric() && c.is_numeric() {
                                ExprCat::Float
                            } else {
                                return ExprCat::Unknown;
                            }
                        }
                    });
                }
            }
        }
        decided.unwrap_or(ExprCat::Null)
    }

    /// A comparison/logical result over decided operands.
    fn boolean_pair(self, other: ExprCat) -> ExprCat {
        if self == ExprCat::Unknown || other == ExprCat::Unknown {
            ExprCat::Unknown
        } else {
            ExprCat::Boolean
        }
    }

    fn of_category(category: PropertyCategory) -> ExprCat {
        match category {
            PropertyCategory::Integer => ExprCat::Integer,
            PropertyCategory::Float => ExprCat::Float,
            PropertyCategory::Boolean => ExprCat::Boolean,
            PropertyCategory::String | PropertyCategory::TemporalText => ExprCat::Str,
            PropertyCategory::Temporal => ExprCat::Temporal("Date32"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Word(String),
    QWord(String),
    Str,
    Int,
    Float,
    Null,
    Bool,
    Param,
    Op(String),
    LParen,
    RParen,
    LBracket,
    RBracket,
    Arrow,
    Comma,
    Dot,
}

impl Tok {
    fn word_is(&self, word: &str) -> bool {
        matches!(self, Tok::Word(w) if w.eq_ignore_ascii_case(word))
    }

    /// The token's SQL text (for a CAST type spelling).
    fn text(&self) -> String {
        match self {
            Tok::Word(w) | Tok::QWord(w) | Tok::Op(w) => w.clone(),
            Tok::LParen => "(".to_string(),
            Tok::RParen => ")".to_string(),
            Tok::LBracket => "[".to_string(),
            Tok::RBracket => "]".to_string(),
            Tok::Arrow => "->".to_string(),
            Tok::Comma => ",".to_string(),
            Tok::Dot => ".".to_string(),
            Tok::Str => "''".to_string(),
            Tok::Int => "0".to_string(),
            Tok::Float => "0.0".to_string(),
            Tok::Null => "NULL".to_string(),
            Tok::Bool => "true".to_string(),
            Tok::Param => "$x".to_string(),
        }
    }
}

fn tokenize_raw(sql: &str) -> Option<Vec<Tok>> {
    let chars: Vec<char> = sql.chars().collect();
    let mut toks = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        match c {
            c if c.is_whitespace() => {}
            '(' => toks.push(Tok::LParen),
            ')' => toks.push(Tok::RParen),
            '[' => toks.push(Tok::LBracket),
            ']' => toks.push(Tok::RBracket),
            '-' if chars.get(i) == Some(&'>') => {
                toks.push(Tok::Arrow);
                i += 1;
            }
            ',' => toks.push(Tok::Comma),
            '.' if !(i < chars.len() && chars[i].is_ascii_digit()) => toks.push(Tok::Dot),
            '\'' => {
                // A string literal: '' and \' do not close it.
                let mut closed = false;
                while i < chars.len() {
                    match chars[i] {
                        '\\' => i += 2,
                        '\'' if chars.get(i + 1) == Some(&'\'') => i += 2,
                        '\'' => {
                            i += 1;
                            closed = true;
                            break;
                        }
                        _ => i += 1,
                    }
                }
                if !closed {
                    return None;
                }
                toks.push(Tok::Str);
            }
            '`' | '"' => {
                let mut name = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == c {
                        // A doubled quote is one.
                        if chars.get(i + 1) == Some(&c) {
                            name.push(c);
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        name.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return None;
                }
                toks.push(Tok::QWord(name));
            }
            '$' => {
                while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                toks.push(Tok::Param);
            }
            c if c.is_ascii_digit() || c == '.' => {
                let mut text = String::new();
                text.push(c);
                while i < chars.len() {
                    let d = chars[i];
                    let exponent_sign =
                        (d == '+' || d == '-') && matches!(text.chars().last(), Some('e' | 'E'));
                    if d.is_ascii_alphanumeric() || d == '.' || d == '_' || exponent_sign {
                        text.push(d);
                        i += 1;
                    } else {
                        break;
                    }
                }
                let float = text.contains('.') || text.contains('e') || text.contains('E');
                toks.push(if float { Tok::Float } else { Tok::Int });
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let mut word = String::new();
                word.push(c);
                while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                    word.push(chars[i]);
                    i += 1;
                }
                toks.push(if word.eq_ignore_ascii_case("null") {
                    Tok::Null
                } else if word.eq_ignore_ascii_case("true") || word.eq_ignore_ascii_case("false") {
                    Tok::Bool
                } else {
                    Tok::Word(word)
                });
            }
            '<' | '>' | '!' | '=' => {
                let two: String = [c].into_iter().chain(chars.get(i).copied()).collect();
                if matches!(two.as_str(), "<=" | ">=" | "!=" | "<>" | "==") {
                    toks.push(Tok::Op(two));
                    i += 1;
                } else {
                    toks.push(Tok::Op(c.to_string()));
                }
            }
            '+' | '-' | '*' | '/' | '%' => toks.push(Tok::Op(c.to_string())),
            _ => return None,
        }
    }
    Some(toks)
}

struct RawParser<'a> {
    toks: &'a [Tok],
    pos: usize,
    columns: &'a HashMap<String, PropertyCategory>,
}

impl<'a> RawParser<'a> {
    fn peek(&self) -> Option<&'a Tok> {
        self.toks.get(self.pos)
    }

    fn advance(&mut self) -> Option<&'a Tok> {
        let tok = self.toks.get(self.pos);
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn column(&self, name: &str) -> ExprCat {
        if let Some(cat) = self.columns.get(name) {
            return ExprCat::of_category(*cat);
        }
        // The renderer emits the column's own spelling; a case
        // difference decides nothing extra, but accept it.
        match self
            .columns
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
        {
            Some((_, cat)) => ExprCat::of_category(*cat),
            None => ExprCat::Unknown,
        }
    }

    fn parse_expr(&mut self) -> ExprCat {
        self.parse_or()
    }

    fn parse_or(&mut self) -> ExprCat {
        let mut left = self.parse_and();
        while self.peek().is_some_and(|t| t.word_is("or")) {
            self.advance();
            left = left.boolean_pair(self.parse_and());
        }
        left
    }

    fn parse_and(&mut self) -> ExprCat {
        let mut left = self.parse_cmp();
        while self.peek().is_some_and(|t| t.word_is("and")) {
            self.advance();
            left = left.boolean_pair(self.parse_cmp());
        }
        left
    }

    fn parse_cmp(&mut self) -> ExprCat {
        let mut left = self.parse_add();
        loop {
            let is_cmp = match self.peek() {
                Some(Tok::Op(o)) => matches!(
                    o.as_str(),
                    "=" | "<" | ">" | "<=" | ">=" | "!=" | "<>" | "=="
                ),
                Some(t) => t.word_is("in") || t.word_is("is") || t.word_is("like"),
                None => false,
            };
            if !is_cmp {
                return left;
            }
            self.advance();
            // `IS NULL`, `IS NOT NULL`: the operand is more words.
            if self.peek().is_some_and(|t| t.word_is("not")) {
                self.advance();
            }
            left = left.boolean_pair(self.parse_add());
        }
    }

    fn parse_add(&mut self) -> ExprCat {
        let mut left = self.parse_mul();
        while matches!(self.peek(), Some(Tok::Op(o)) if o == "+" || o == "-") {
            let Tok::Op(op) = self.advance().unwrap().clone() else {
                unreachable!()
            };
            left = left.arith(self.parse_mul(), &op);
        }
        left
    }

    fn parse_mul(&mut self) -> ExprCat {
        let mut left = self.parse_unary();
        while matches!(self.peek(), Some(Tok::Op(o)) if o == "*" || o == "/" || o == "%") {
            let Tok::Op(op) = self.advance().unwrap().clone() else {
                unreachable!()
            };
            left = left.arith(self.parse_unary(), &op);
        }
        left
    }

    fn parse_unary(&mut self) -> ExprCat {
        if matches!(self.peek(), Some(Tok::Op(o)) if o == "-") {
            self.advance();
            return match self.parse_unary() {
                c if c.is_numeric() => c,
                ExprCat::Null => ExprCat::Null,
                _ => ExprCat::Unknown,
            };
        }
        if matches!(self.peek(), Some(Tok::Op(o)) if o == "+") {
            self.advance();
            return self.parse_unary();
        }
        if self.peek().is_some_and(|t| t.word_is("not")) {
            self.advance();
            return match self.parse_unary() {
                ExprCat::Unknown => ExprCat::Unknown,
                _ => ExprCat::Boolean,
            };
        }
        let cat = self.parse_primary();
        // Subscript postfix (`arr[expr]`): the element category is not
        // decided here; consume the balanced brackets so parsing stays
        // in sync (wrapping calls like `length(...)` decide anyway).
        if matches!(self.peek(), Some(Tok::LBracket)) {
            let mut depth = 0usize;
            while let Some(tok) = self.advance() {
                match tok {
                    Tok::LBracket => depth += 1,
                    Tok::RBracket => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => {}
                }
            }
            return ExprCat::Unknown;
        }
        cat
    }

    fn parse_primary(&mut self) -> ExprCat {
        match self.peek().cloned() {
            Some(Tok::Int) => {
                self.advance();
                ExprCat::Integer
            }
            Some(Tok::Float) => {
                self.advance();
                ExprCat::Float
            }
            Some(Tok::Str) => {
                self.advance();
                ExprCat::Str
            }
            Some(Tok::Bool) => {
                self.advance();
                ExprCat::Boolean
            }
            Some(Tok::Null) => {
                self.advance();
                ExprCat::Null
            }
            Some(Tok::Param) => {
                self.advance();
                ExprCat::Unknown
            }
            Some(Tok::LBracket) => {
                // A list literal: elements decide nothing here (the
                // wrapping call does); consume through the matching ].
                self.advance();
                if !matches!(self.peek(), Some(Tok::RBracket)) {
                    loop {
                        let _ = self.parse_expr();
                        if matches!(self.peek(), Some(Tok::Comma)) {
                            self.advance();
                        } else {
                            break;
                        }
                    }
                }
                if matches!(self.peek(), Some(Tok::RBracket)) {
                    self.advance();
                }
                ExprCat::Unknown
            }
            Some(Tok::LParen) => {
                // A parenthesized lambda's parameter list `(a, b) -> …`:
                // if the matching close is followed by `->`, consume the
                // whole lambda and decide nothing.
                let mut depth = 0usize;
                let mut close = None;
                for (j, t) in self.toks[self.pos..].iter().enumerate() {
                    match t {
                        Tok::LParen => depth += 1,
                        Tok::RParen => {
                            depth -= 1;
                            if depth == 0 {
                                close = Some(self.pos + j);
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                if let Some(close) = close {
                    if matches!(self.toks.get(close + 1), Some(Tok::Arrow)) {
                        self.pos = close + 2;
                        let _ = self.parse_expr();
                        return ExprCat::Unknown;
                    }
                }
                self.advance();
                let inner = self.parse_expr();
                if matches!(self.peek(), Some(Tok::RParen)) {
                    self.advance();
                    inner
                } else {
                    ExprCat::Unknown
                }
            }
            Some(Tok::Word(name)) => {
                let lower = name.to_lowercase();
                if lower == "case" {
                    self.skip_case();
                    return ExprCat::Unknown;
                }
                self.advance();
                // A single-parameter lambda (`v -> …`): decide nothing.
                if matches!(self.peek(), Some(Tok::Arrow)) {
                    self.advance();
                    let _ = self.parse_expr();
                    return ExprCat::Unknown;
                }
                // A function call.
                if matches!(self.peek(), Some(Tok::LParen)) {
                    if lower == "cast" {
                        return self.parse_cast();
                    }
                    self.advance();
                    let mut args = Vec::new();
                    if !matches!(self.peek(), Some(Tok::RParen)) {
                        loop {
                            args.push(self.parse_expr());
                            if matches!(self.peek(), Some(Tok::Comma)) {
                                self.advance();
                            } else {
                                break;
                            }
                        }
                    }
                    if !matches!(self.peek(), Some(Tok::RParen)) {
                        return ExprCat::Unknown;
                    }
                    self.advance();
                    return fn_category(&lower, &args);
                }
                self.column_ref(&name)
            }
            Some(Tok::QWord(name)) => {
                self.advance();
                self.column_ref(&name)
            }
            _ => ExprCat::Unknown,
        }
    }

    /// A column reference, qualified (`t.col`) or bare.
    fn column_ref(&mut self, first: &str) -> ExprCat {
        if matches!(self.peek(), Some(Tok::Dot)) {
            self.advance();
            return match self.peek().cloned() {
                Some(Tok::Word(name)) | Some(Tok::QWord(name)) => {
                    self.advance();
                    if matches!(self.peek(), Some(Tok::LParen)) {
                        ExprCat::Unknown
                    } else {
                        self.column(&name)
                    }
                }
                _ => ExprCat::Unknown,
            };
        }
        self.column(first)
    }

    /// Skip a `CASE … END` (its branches decide nothing here).
    fn skip_case(&mut self) {
        let mut depth = 0usize;
        while let Some(tok) = self.advance() {
            if tok.word_is("case") {
                depth += 1;
            } else if tok.word_is("end") {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return;
                }
            }
        }
    }

    /// `CAST(expr AS type)`: the target type's category.
    fn parse_cast(&mut self) -> ExprCat {
        // At the '('.
        self.advance();
        let _ = self.parse_expr();
        if !self.peek().is_some_and(|t| t.word_is("as")) {
            return ExprCat::Unknown;
        }
        self.advance();
        let mut depth = 0usize;
        let mut spelling = String::new();
        loop {
            match self.peek() {
                None => return ExprCat::Unknown,
                Some(Tok::RParen) if depth == 0 => break,
                Some(Tok::LParen) => {
                    depth += 1;
                    spelling.push_str(&self.advance().unwrap().text());
                }
                Some(Tok::RParen) => {
                    depth -= 1;
                    spelling.push_str(&self.advance().unwrap().text());
                }
                Some(_) => spelling.push_str(&self.advance().unwrap().text()),
            }
        }
        match probe_category(&spelling) {
            Some((PropertyCategory::Temporal, base)) => {
                if base.to_lowercase().starts_with("datetime") {
                    ExprCat::Temporal("DateTime64(3)")
                } else {
                    ExprCat::Temporal("Date32")
                }
            }
            Some((category, _)) => ExprCat::of_category(category),
            None => ExprCat::Unknown,
        }
    }
}

/// The class of a function call the renderer emits for a Cypher
/// function (the lowering's function table, narrowed to decisions
/// a write needs); anything else is unknown.
fn fn_category(name: &str, args: &[ExprCat]) -> ExprCat {
    let arg = |i: usize| args.get(i).copied().unwrap_or(ExprCat::Unknown);
    match name {
        s if s.starts_with("toint") || s.starts_with("touint") => ExprCat::Integer,
        s if s.starts_with("tofloat") => ExprCat::Float,
        "tostring" | "tofixedstring" | "concat" | "lower" | "lcase" | "upper" | "ucase"
        | "trim" | "ltrim" | "rtrim" | "substring" | "substr" | "replace" | "left" | "right"
        | "initcap" => ExprCat::Str,
        "todate" => ExprCat::Temporal("Date32"),
        s if s.starts_with("todatetime") => ExprCat::Temporal("DateTime64(3)"),
        "tobool" | "toboolean" => ExprCat::Boolean,
        "length" | "size" | "charlength" | "character_length" => ExprCat::Integer,
        "abs" | "ceil" | "floor" | "round" | "sign" => match arg(0) {
            c if c.is_numeric() => c,
            ExprCat::Null => ExprCat::Null,
            _ => ExprCat::Unknown,
        },
        "plus" => arg(0).arith(arg(1), "+"),
        "minus" => arg(0).arith(arg(1), "-"),
        "multiply" => arg(0).arith(arg(1), "*"),
        "divide" => arg(0).arith(arg(1), "/"),
        "modulo" | "mod" => arg(0).arith(arg(1), "%"),
        "pow" | "power" => {
            if arg(0).is_numeric() && arg(1).is_numeric() {
                ExprCat::Float
            } else {
                ExprCat::Unknown
            }
        }
        "greatest" | "least" | "coalesce" => ExprCat::combine(args),
        // ClickHouse `if(cond, a, b)`.
        "if" => {
            if args.len() >= 3 {
                ExprCat::combine(&args[1..3])
            } else {
                ExprCat::Unknown
            }
        }
        "isnull" | "isnotnull" | "iszeroornull" => ExprCat::Boolean,
        _ => ExprCat::Unknown,
    }
}

/// The category and first-set column type of a write value the
/// planner produced, if it is a literal: a [`Literal`], a raw
/// literal spelling (`26`, `'Alice'`, `toDate('…')` — SET values and
/// unit CREATE rows reach here as raw SQL), or a `CAST` to a known
/// type. Anything else (a column reference, a function call, a
/// parameter, a list) is unclassified: it sets nothing here and
/// ClickHouse handles it as before.
fn render_expr_category(
    expr: &clickgraph::render_plan::render_expr::RenderExpr,
) -> Option<(PropertyCategory, String)> {
    use clickgraph::render_plan::render_expr::{Literal, RenderExpr};
    match expr {
        RenderExpr::Literal(Literal::Integer(_)) => {
            Some((PropertyCategory::Integer, "Int64".to_string()))
        }
        RenderExpr::Literal(Literal::Float(_)) => {
            Some((PropertyCategory::Float, "Float64".to_string()))
        }
        RenderExpr::Literal(Literal::Boolean(_)) => {
            Some((PropertyCategory::Boolean, "UInt8".to_string()))
        }
        RenderExpr::Literal(Literal::String(s)) => {
            Some((property_types::text_category(s), "String".to_string()))
        }
        RenderExpr::Literal(Literal::Null) => None,
        RenderExpr::Raw(sql) => classify_raw_sql_literal(sql),
        RenderExpr::Cast { target, .. } => {
            let base = property_types::base_ch_type(target);
            let lower = base.to_lowercase();
            let known = [
                "int",
                "uint",
                "float",
                "decimal",
                "string",
                "fixedstring",
                "bool",
                "date",
                "datetime",
                "uuid",
            ]
            .iter()
            .any(|p| lower.starts_with(p));
            known.then(|| (PropertyCategory::from_clickhouse_type(&base), base))
        }
        _ => None,
    }
}

/// Classify a raw SQL literal spelling, as [`render_expr_category`]
/// documents. A spelling that is not exactly one literal (an
/// expression, a column) classifies as nothing.
fn classify_raw_sql_literal(sql: &str) -> Option<(PropertyCategory, String)> {
    let text = sql.trim();
    if text.eq_ignore_ascii_case("null") {
        return None;
    }
    if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false") {
        return Some((PropertyCategory::Boolean, "UInt8".to_string()));
    }
    let lower = text.to_lowercase();
    if lower.starts_with("todate(") {
        return Some((PropertyCategory::Temporal, "Date32".to_string()));
    }
    if lower.starts_with("todatetime64(") || lower.starts_with("todatetime(") {
        return Some((PropertyCategory::Temporal, "DateTime64(3)".to_string()));
    }
    if text.len() >= 2 && text.starts_with('\'') && text.ends_with('\'') {
        let category = property_types::text_category(&text[1..text.len() - 1]);
        return Some((category, "String".to_string()));
    }
    if text.parse::<i64>().is_ok() {
        return Some((PropertyCategory::Integer, "Int64".to_string()));
    }
    if !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '+' | '-'))
        && text.parse::<f64>().is_ok()
    {
        return Some((PropertyCategory::Float, "Float64".to_string()));
    }
    None
}

/// Run a write plan: its checks first (any violated: nothing runs), then
/// each statement in order, its count probed right before it runs (a
/// relationship two deleted nodes share is counted once: the first DELETE
/// removed it).
async fn execute_write(
    plan: &clickgraph::render_plan::WriteRenderPlan,
    executor: &Arc<dyn QueryExecutor>,
) -> Result<WriteCounters, EmbeddedError> {
    use clickgraph::clickhouse_query_generator::write_to_sql::{
        check_sql, probe_delete_count_sql, probe_insert_count_sql, probe_update_count_sql,
        write_render_to_sql,
    };
    use clickgraph::render_plan::write_render::{RowSource, WriteRenderPlan};
    let ops = flatten(plan.clone());
    for op in &ops {
        let WriteRenderPlan::Check(check) = op else {
            continue;
        };
        let hit = match (&check.source, &check.within) {
            (RowSource::Ids(ids), _) if ids.is_empty() => false,
            (RowSource::Ids(_), None) => true,
            _ => !executor
                .execute_json(&check_sql(check), None)
                .await
                .map_err(EmbeddedError::from)?
                .is_empty(),
        };
        if hit {
            return Err(EmbeddedError::Query(format!(
                "Write rejected: {}",
                check.message
            )));
        }
    }
    let mut c = WriteCounters::default();
    for op in &ops {
        match op {
            WriteRenderPlan::Check(_) | WriteRenderPlan::Sequence(_) => continue,
            WriteRenderPlan::Insert(i) => match &i.select {
                Some(RowSource::Sql(select) | RowSource::Read(select)) => {
                    c.nodes_created +=
                        run_count_probe(executor, &probe_insert_count_sql(select)).await?;
                }
                _ => c.nodes_created += i.rows.len() as u64,
            },
            WriteRenderPlan::Update(u) => {
                let affected = run_count_probe(executor, &probe_update_count_sql(u)).await?;
                c.properties_set += u.assignments.len() as u64 * affected;
            }
            WriteRenderPlan::Delete(d) => {
                let affected = run_count_probe(executor, &probe_delete_count_sql(d)).await?;
                match d.relationships {
                    true => c.relationships_deleted += affected,
                    false => c.nodes_deleted += affected,
                }
            }
        }
        for sql in write_render_to_sql(op) {
            executor
                .execute_json(&sql, None)
                .await
                .map_err(EmbeddedError::from)?;
        }
    }
    Ok(c)
}

/// Counters surfaced as `nodes_created` / `properties_set` /
/// `nodes_deleted` / `relationships_deleted` on the write `QueryResult`.
/// `INSERT` counts come straight from the rendered op (rows are exact);
/// `DELETE` and `UPDATE` counts come from `probe_*_count_sql` probes
/// run against chdb just before the mutation, since the lightweight
/// write path doesn't return affected-row counts and a static "+= 1
/// per op" approximation drifts from the openCypher side-effect contract
/// when the WHERE matches zero rows (e.g. `OPTIONAL MATCH … DELETE` on
/// an empty graph) or many rows (e.g. `MATCH (n:X) SET n.k = …` with
/// multiple `:X`).
#[derive(Default)]
struct WriteCounters {
    nodes_created: u64,
    properties_set: u64,
    nodes_deleted: u64,
    relationships_deleted: u64,
}

async fn run_count_probe(
    executor: &Arc<dyn QueryExecutor>,
    sql: &str,
) -> Result<u64, EmbeddedError> {
    let rows = executor
        .execute_json(sql, None)
        .await
        .map_err(EmbeddedError::from)?;
    // The probe SQL is fully under our control (`SELECT count() AS n …`),
    // so a missing row, missing `n` column, or non-numeric value is a
    // contract violation — most likely a regression in the probe SQL
    // builder or in the executor's JSON shape. Surface as an error
    // rather than silently bottoming out at 0, which would let an
    // inaccurate-counter regression pass tests instead of failing them.
    let Some(serde_json::Value::Object(obj)) = rows.first() else {
        return Err(EmbeddedError::Query(format!(
            "count probe `{sql}` returned no rows; expected one `{{\"n\": <N>}}` row"
        )));
    };
    let Some(val) = obj.get("n") else {
        return Err(EmbeddedError::Query(format!(
            "count probe `{sql}` row is missing the `n` column; got: {obj:?}"
        )));
    };
    match val {
        serde_json::Value::Number(n) => n.as_u64().ok_or_else(|| {
            EmbeddedError::Query(format!(
                "count probe `{sql}` returned non-u64 number: {n:?}"
            ))
        }),
        // ClickHouse JSONEachRow surfaces `count()` as a string for
        // values that don't fit i64; accept the string form and parse it.
        serde_json::Value::String(s) => s.parse::<u64>().map_err(|e| {
            EmbeddedError::Query(format!(
                "count probe `{sql}` returned unparseable string `{s}`: {e}"
            ))
        }),
        other => Err(EmbeddedError::Query(format!(
            "count probe `{sql}` returned unexpected `n` type: {other:?}"
        ))),
    }
}

/// The error of a write statement the write planner does not plan: the
/// construct, and what to use instead where there is something.
fn write_not_supported(why: &str) -> String {
    let what = ["not supported by the bound plan yet: ", "not lowered yet: "]
        .iter()
        .find_map(|p| why.strip_prefix(p))
        .unwrap_or(why);
    let instead = match what {
        "RETURN after a CREATE" => " (run the CREATE, then MATCH … RETURN)",
        "CREATE of a relationship" => " (use `Connection::create_edge`)",
        "DELETE of a relationship" => " (use `Connection::delete_edges`)",
        _ => "",
    };
    format!("Not supported: {what}{instead}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickgraph::graph_catalog::config::GraphSchemaConfig;

    fn build_test_schema() -> Arc<GraphSchema> {
        let yaml = "name: test\ngraph_schema:\n  nodes:\n    - label: User\n      database: test_db\n      table: users\n      node_id: user_id\n      property_mappings:\n        user_id: user_id\n        name: full_name\n  edges:\n    - type: FOLLOWS\n      database: test_db\n      table: follows\n      from_node: User\n      to_node: User\n      from_id: follower_id\n      to_id: followed_id\n      property_mappings: {}\n";
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        Arc::new(config.to_graph_schema().expect("valid schema"))
    }

    fn build_tck_fan_in_schema() -> Arc<GraphSchema> {
        let yaml = r#"name: tck
graph_schema:
  nodes:
    - label: __Unlabeled
      database: default
      table: tck_n___unlabeled
      node_id: _tck_id
      type: string
      property_mappings:
        _tck_id: _tck_id
        name: name
  edges:
    - type: A
      database: default
      table: tck_e_a___unlabeled___unlabeled
      from_node: __Unlabeled
      to_node: __Unlabeled
      from_id: from_id
      to_id: to_id
      property_mappings: {}
    - type: KNOWS
      database: default
      table: tck_e_knows___unlabeled___unlabeled
      from_node: __Unlabeled
      to_node: __Unlabeled
      from_id: from_id
      to_id: to_id
      property_mappings: {}
"#;
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        Arc::new(config.to_graph_schema().expect("valid schema"))
    }

    #[test]
    fn test_chained_traversal_sql() {
        let db = make_stub_db_with_schema(build_tck_fan_in_schema());
        let conn = Connection::new(&db).unwrap();
        // Chained: n-->a-->b
        let sql = conn.query_to_sql("MATCH (n)-->(a)-->(b) RETURN b").unwrap();
        println!("Chained SQL:\n{}", sql);
        // The SQL must reference b somehow (either as a column or CTE)
        assert!(!sql.is_empty(), "should generate SQL");
    }

    #[test]
    fn test_fan_in_pattern_sql() {
        let db = make_stub_db_with_schema(build_tck_fan_in_schema());
        let conn = Connection::new(&db).unwrap();
        // Fan-in: three pre-bound nodes pointing to same target (scenario [21] uses lowercase)
        let sql = conn
            .query_to_sql(
                "MATCH (a {name: 'a'}), (b {name: 'b'}), (c {name: 'c'}) MATCH (a)-->(x), (b)-->(x), (c)-->(x) RETURN x",
            )
            .unwrap();
        println!("Fan-in SQL:\n{}", sql);
        // Fan-in: each of the three relationships (a union of the types) is
        // joined, and each ends at the one `x` scan.
        assert_eq!(sql.matches("_rels AS v").count(), 3, "{}", sql);
        assert_eq!(
            sql.matches("__cg_end_0 = v4._tck_id").count(),
            3,
            "every relationship should end at x: {}",
            sql
        );
    }

    /// #1665 follow-up (live writes_e2e catch): a computed SET whose
    /// RHS wraps a lambda/list in deciding calls (`toString(length(
    /// arrayFilter(v -> v > 1, [1, 2, 3])))`) classifies statically —
    /// the tokenizer/parser must survive brackets and arrows instead
    /// of falling to Unknown (which the probe also refused).
    #[test]
    fn infer_computed_lambda_and_list_shapes() {
        let columns = HashMap::new();
        assert_eq!(
            infer_raw_category(
                "toString(length(arrayFilter(v1 -> v1 > 1, [1, 2, 3])))",
                &columns
            ),
            Inferred::Typed(PropertyCategory::String, "String".to_string())
        );
        assert_eq!(
            infer_raw_category("length(arrayMap((x, y) -> x + y, [1], [2]))", &columns),
            Inferred::Typed(PropertyCategory::Integer, "Int64".to_string())
        );
        assert_eq!(
            infer_raw_category("arr[0] + 1", &columns),
            Inferred::Unknown,
            "subscript stays undecided (probe/refuse path)"
        );
    }

    fn build_writable_test_schema() -> Arc<GraphSchema> {
        let yaml = "name: test_writable\ngraph_schema:\n  nodes:\n    - label: Person\n      database: test_db\n      table: persons\n      node_id: person_id\n      property_mappings:\n        person_id: person_id\n        name: full_name\n        age: age\n  edges:\n    - type: KNOWS\n      database: test_db\n      table: knows\n      from_node: Person\n      to_node: Person\n      from_id: from_person_id\n      to_id: to_person_id\n      property_mappings:\n        since: since_year\n";
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        Arc::new(config.to_graph_schema().expect("valid schema"))
    }

    /// Phase 5e schema: three writable node labels with distinct ID
    /// columns, no relationships. Lets the multi-label fan-out test
    /// assert that `MATCH (n) DELETE n` emits one DELETE per node table.
    fn build_multi_label_writable_schema() -> Arc<GraphSchema> {
        let yaml = r#"name: test_multi_label
graph_schema:
  nodes:
    - label: A
      database: test_db
      table: a_nodes
      node_id: a_id
      property_mappings:
        a_id: a_id
    - label: B
      database: test_db
      table: b_nodes
      node_id: b_id
      property_mappings:
        b_id: b_id
    - label: C
      database: test_db
      table: c_nodes
      node_id: c_id
      property_mappings:
        c_id: c_id
  edges: []
"#;
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        Arc::new(config.to_graph_schema().expect("valid schema"))
    }

    fn build_source_backed_schema() -> Arc<GraphSchema> {
        let yaml = "name: test_source\ngraph_schema:\n  nodes:\n    - label: ReadOnlyUser\n      database: test_db\n      table: readonly_users\n      node_id: user_id\n      source: \"s3://bucket/users.parquet\"\n      property_mappings:\n        user_id: user_id\n        name: full_name\n  edges:\n    - type: READ_ONLY_FOLLOWS\n      database: test_db\n      table: readonly_follows\n      from_node: ReadOnlyUser\n      to_node: ReadOnlyUser\n      from_id: follower_id\n      to_id: followed_id\n      source: \"s3://bucket/follows.parquet\"\n      property_mappings: {}\n";
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        Arc::new(config.to_graph_schema().expect("valid schema"))
    }

    fn make_stub_db() -> Database {
        make_stub_db_with_schema(build_test_schema())
    }

    fn make_stub_db_with_schema(schema: Arc<GraphSchema>) -> Database {
        use async_trait::async_trait;
        use clickgraph::executor::{ExecutorError, QueryExecutor};
        struct StubExecutor;
        #[async_trait]
        impl QueryExecutor for StubExecutor {
            async fn execute_json(
                &self,
                _sql: &str,
                _role: Option<&str>,
            ) -> Result<Vec<serde_json::Value>, ExecutorError> {
                Ok(vec![])
            }
            async fn execute_text(
                &self,
                _sql: &str,
                _format: &str,
                _role: Option<&str>,
            ) -> Result<String, ExecutorError> {
                Ok(String::new())
            }
        }
        Database {
            executor: Arc::new(StubExecutor),
            remote_executor: None,
            schema,
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
            executor_kind: crate::database::ExecutorKind::EmbeddedChdb,
            dialect: clickgraph::sql_generator::SqlDialect::ClickHouse,
            load_warnings: Vec::new(),
        }
    }

    fn make_capturing_db(
        schema: Arc<GraphSchema>,
    ) -> (Database, Arc<std::sync::Mutex<Vec<String>>>) {
        use async_trait::async_trait;
        use clickgraph::executor::{ExecutorError, QueryExecutor};
        struct CapturingExecutor {
            captured: Arc<std::sync::Mutex<Vec<String>>>,
        }
        #[async_trait]
        impl QueryExecutor for CapturingExecutor {
            async fn execute_json(
                &self,
                sql: &str,
                _role: Option<&str>,
            ) -> Result<Vec<serde_json::Value>, ExecutorError> {
                self.captured.lock().unwrap().push(sql.to_string());
                // Phase 5d: write-counter probes (`SELECT count() AS n`)
                // are now part of the write path. The fake executor has
                // no underlying data, so we hand back a single-row `n=1`
                // response — that's the count the *legacy static-count*
                // approximation implied (one match per Delete / Update),
                // and it keeps the dispatch-focused unit tests below
                // pinning the same counter values they pinned pre-Phase-5d
                // without making them depend on a real chdb session.
                let trimmed = sql.trim_start();
                if trimmed.starts_with("SELECT count() AS n") {
                    return Ok(vec![serde_json::json!({"n": 1})]);
                }
                // A DELETE's ids read first (a subquery with CTEs, S13):
                // one id, as the count probes assume one match.
                if trimmed.starts_with("SELECT __cg_id") {
                    return Ok(vec![serde_json::json!({"__cg_id0": "1"})]);
                }
                Ok(vec![])
            }
            async fn execute_text(
                &self,
                sql: &str,
                _format: &str,
                _role: Option<&str>,
            ) -> Result<String, ExecutorError> {
                self.captured.lock().unwrap().push(sql.to_string());
                Ok(String::new())
            }
        }
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let db = Database {
            executor: Arc::new(CapturingExecutor {
                captured: Arc::clone(&captured),
            }),
            remote_executor: None,
            schema,
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
            executor_kind: crate::database::ExecutorKind::EmbeddedChdb,
            dialect: clickgraph::sql_generator::SqlDialect::ClickHouse,
            load_warnings: Vec::new(),
        };
        (db, captured)
    }

    /// The single-quoted literals of a statement, in order (`''` is
    /// one quote). For the registry INSERT/DELETE spellings the
    /// test double below plays back.
    fn quoted_literals(sql: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut cur = String::new();
        let mut chars = sql.chars();
        let mut in_quote = false;
        while let Some(c) = chars.next() {
            if in_quote {
                if c == '\'' {
                    let mut peek = chars.clone();
                    if peek.next() == Some('\'') {
                        cur.push('\'');
                        chars.next();
                    } else {
                        in_quote = false;
                        out.push(std::mem::take(&mut cur));
                    }
                } else {
                    cur.push(c);
                }
            } else if c == '\'' {
                in_quote = true;
                cur.clear();
            }
        }
        out
    }

    /// A capturing executor that also plays the first-value type
    /// registry (#1436): registry INSERT/DELETE statements update
    /// an in-memory store its SELECT reads back. Sharing the store
    /// (through the same executor) across two `Database`s simulates
    /// reopening the same `session_dir`.
    fn make_registry_db(
        schema: Arc<GraphSchema>,
    ) -> (Database, Arc<std::sync::Mutex<Vec<String>>>) {
        make_registry_db_inner(schema, None, Vec::new(), Vec::new(), 1)
    }

    fn make_registry_db_inner(
        schema: Arc<GraphSchema>,
        probe_type: Option<String>,
        insert_rows: Vec<serde_json::Value>,
        describe_rows: Vec<serde_json::Value>,
        describe_count: i64,
    ) -> (Database, Arc<std::sync::Mutex<Vec<String>>>) {
        use async_trait::async_trait;
        use clickgraph::executor::{ExecutorError, QueryExecutor};
        type RegistryStore =
            Arc<std::sync::Mutex<HashMap<(String, String), (String, String, String)>>>;
        struct RegistryExecutor {
            captured: Arc<std::sync::Mutex<Vec<String>>>,
            store: RegistryStore,
            probe_type: Option<String>,
            insert_rows: Vec<serde_json::Value>,
            describe_rows: Vec<serde_json::Value>,
            describe_count: i64,
        }
        #[async_trait]
        impl QueryExecutor for RegistryExecutor {
            async fn execute_json(
                &self,
                sql: &str,
                _role: Option<&str>,
            ) -> Result<Vec<serde_json::Value>, ExecutorError> {
                self.captured.lock().unwrap().push(sql.to_string());
                let trimmed = sql.trim_start();
                if trimmed.starts_with("SELECT") && sql.contains("_cg_property_types") {
                    return Ok(self
                        .store
                        .lock()
                        .unwrap()
                        .iter()
                        .map(|((table, column), (state, category, ch_type))| {
                            serde_json::json!({
                                "table_name": table,
                                "column_name": column,
                                "state": state,
                                "category": category,
                                "ch_type": ch_type,
                            })
                        })
                        .collect());
                }
                // #1681: a canned `DESCRIBE TABLE (<select>)` answer
                // (`__cg_v{i}` names, in property order) and the
                // emptiness count probe over the same select.
                if trimmed.starts_with("DESCRIBE") {
                    return Ok(self.describe_rows.clone());
                }
                if trimmed.starts_with("SELECT count() AS __cg_count") {
                    return Ok(vec![serde_json::json!({"__cg_count": self.describe_count})]);
                }
                if trimmed.starts_with("SELECT count() AS n") {
                    return Ok(vec![serde_json::json!({"n": 1})]);
                }
                if trimmed.starts_with("SELECT __cg_id") {
                    return Ok(vec![serde_json::json!({"__cg_id0": "1"})]);
                }
                // #1665: a canned `toTypeName(...)` probe answer.
                if trimmed.starts_with("SELECT toTypeName(") {
                    if let Some(t) = &self.probe_type {
                        return Ok(vec![serde_json::json!({"__cg_type": t})]);
                    }
                }
                // Canned rows of a multi-statement CREATE's read-back
                // snapshot (`__cg_v{i}` aliases, in property order;
                // single CREATEs…SELECT are DESCRIBE-typed, above).
                if sql.contains("__cg_v") {
                    return Ok(self.insert_rows.clone());
                }
                Ok(vec![])
            }
            async fn execute_text(
                &self,
                sql: &str,
                _format: &str,
                _role: Option<&str>,
            ) -> Result<String, ExecutorError> {
                self.captured.lock().unwrap().push(sql.to_string());
                if sql.contains("_cg_property_types") {
                    let literals = quoted_literals(sql);
                    let mut store = self.store.lock().unwrap();
                    if sql.starts_with("INSERT INTO") && literals.len() == 5 {
                        store.insert(
                            (literals[0].clone(), literals[1].clone()),
                            (
                                literals[2].clone(),
                                literals[3].clone(),
                                literals[4].clone(),
                            ),
                        );
                    } else if sql.starts_with("DELETE FROM") && literals.len() == 2 {
                        store.remove(&(literals[0].clone(), literals[1].clone()));
                    }
                }
                Ok(String::new())
            }
        }
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let db = Database {
            executor: Arc::new(RegistryExecutor {
                captured: Arc::clone(&captured),
                store: Arc::new(std::sync::Mutex::new(HashMap::new())),
                probe_type,
                insert_rows,
                describe_rows,
                describe_count,
            }),
            remote_executor: None,
            schema,
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
            executor_kind: crate::database::ExecutorKind::EmbeddedChdb,
            dialect: clickgraph::sql_generator::SqlDialect::ClickHouse,
            load_warnings: Vec::new(),
        };
        (db, captured)
    }

    /// Like [`make_registry_db`], but its `toTypeName(...)` probes answer
    /// `probe_type` (#1665): the computed-value probe path.
    fn make_registry_db_with_probe(
        schema: Arc<GraphSchema>,
        probe_type: &str,
    ) -> (Database, Arc<std::sync::Mutex<Vec<String>>>) {
        make_registry_db_inner(
            schema,
            Some(probe_type.to_string()),
            Vec::new(),
            Vec::new(),
            1,
        )
    }

    /// Like [`make_registry_db`], but a CREATE…SELECT's `DESCRIBE`
    /// answers `types` (`__cg_v{i}` in property order) and its
    /// emptiness count probe answers `describe_count` (#1681: types
    /// come from DESCRIBE, never from read-back rows).
    fn make_registry_db_with_describe_count(
        schema: Arc<GraphSchema>,
        types: &[&str],
        describe_count: i64,
    ) -> (Database, Arc<std::sync::Mutex<Vec<String>>>) {
        let describe_rows = types
            .iter()
            .enumerate()
            .map(|(i, t)| serde_json::json!({"name": format!("__cg_v{i}"), "type": t}))
            .collect();
        make_registry_db_inner(schema, None, Vec::new(), describe_rows, describe_count)
    }

    fn make_registry_db_with_describe(
        schema: Arc<GraphSchema>,
        types: &[&str],
    ) -> (Database, Arc<std::sync::Mutex<Vec<String>>>) {
        make_registry_db_with_describe_count(schema, types, 1)
    }

    fn person_props(id: &str, age: Value) -> HashMap<String, Value> {
        let mut props = HashMap::new();
        props.insert("person_id".to_string(), Value::String(id.to_string()));
        props.insert("age".to_string(), age);
        props
    }

    fn build_declared_test_schema() -> Arc<GraphSchema> {
        let yaml = "name: test_declared\ngraph_schema:\n  nodes:\n    - label: Person\n      database: test_db\n      table: persons\n      node_id: person_id\n      property_mappings:\n        person_id: person_id\n        name: full_name\n        age: age\n      property_types:\n        age: integer\n  edges: []\n";
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        Arc::new(config.to_graph_schema().expect("valid schema"))
    }

    /// #1436: the first integer written to an undeclared property
    /// alters its placeholder column to `Nullable(Int64)` and
    /// records it, before the INSERT runs.
    #[test]
    fn first_value_int_alters_undeclared_age_before_insert() {
        let (db, captured) = make_registry_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        conn.create_node("Person", person_props("p1", Value::Int64(26)))
            .unwrap();
        let sqls = captured.lock().unwrap();
        let alter = sqls
            .iter()
            .position(|s| s.contains("ALTER TABLE `test_db`.`persons` MODIFY COLUMN `age`"))
            .expect("an ALTER of the age column");
        assert!(
            sqls[alter].contains("Nullable(Int64)"),
            "ALTER: {}",
            sqls[alter]
        );
        let insert = sqls
            .iter()
            .position(|s| s.starts_with("INSERT INTO `test_db`.`persons`"))
            .expect("a persons INSERT");
        assert!(alter < insert, "ALTER must precede the INSERT: {sqls:?}");
        assert!(
            sqls.iter()
                .any(|s| s.contains("'persons', 'age', 'set', 'integer', 'Int64'")),
            "registry row recorded: {sqls:?}"
        );
    }

    /// #1436: NULL does not set a type; the next real value does.
    #[test]
    fn null_first_write_does_not_set_the_type() {
        let (db, captured) = make_registry_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        conn.create_node("Person", person_props("p1", Value::Null))
            .unwrap();
        {
            let sqls = captured.lock().unwrap();
            assert!(
                !sqls.iter().any(|s| s.contains("MODIFY COLUMN `age`")),
                "NULL must not alter age: {sqls:?}"
            );
        }
        conn.create_node("Person", person_props("p2", Value::Int64(30)))
            .unwrap();
        let sqls = captured.lock().unwrap();
        assert!(
            sqls.iter()
                .any(|s| s.contains("MODIFY COLUMN `age` Nullable(Int64)")),
            "the int after NULL sets the type: {sqls:?}"
        );
    }

    /// #1436: a later value of another type is an error and nothing
    /// is written (no ALTER, no INSERT).
    #[test]
    fn mismatched_second_write_is_an_error_and_writes_nothing() {
        let (db, captured) = make_registry_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        conn.create_node("Person", person_props("p1", Value::Int64(26)))
            .unwrap();
        let before = captured.lock().unwrap().len();
        let err = conn
            .create_node(
                "Person",
                person_props("p2", Value::String("old".to_string())),
            )
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("property type mismatch"), "{msg}");
        assert!(msg.contains("is integer (Int64)"), "{msg}");
        assert!(msg.contains("has string"), "{msg}");
        let sqls = captured.lock().unwrap();
        let written = &sqls[before..];
        assert!(
            !written
                .iter()
                .any(|s| s.starts_with("INSERT INTO `test_db`.`persons`")
                    || s.starts_with("ALTER TABLE")),
            "nothing written: {written:?}"
        );
    }

    /// #1436/#1665: the same check serves a declared type — a
    /// matching write needs no ALTER (the column was created typed),
    /// a mismatched one is an error.
    #[test]
    fn declared_type_mismatch_is_an_error_and_matching_needs_no_alter() {
        let (db, captured) = make_registry_db(build_declared_test_schema());
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .create_node(
                "Person",
                person_props("p1", Value::String("old".to_string())),
            )
            .unwrap_err();
        assert!(err.to_string().contains("property type mismatch"), "{err}");
        assert!(
            !captured
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.starts_with("INSERT INTO `test_db`.`persons`")),
            "nothing inserted"
        );

        let (db, captured) = make_registry_db(build_declared_test_schema());
        let conn = Connection::new(&db).unwrap();
        conn.create_node("Person", person_props("p1", Value::Int64(26)))
            .unwrap();
        let sqls = captured.lock().unwrap();
        assert!(
            !sqls.iter().any(|s| s.starts_with("ALTER TABLE")),
            "a declared column needs no ALTER: {sqls:?}"
        );
        assert!(
            sqls.iter()
                .any(|s| s.starts_with("INSERT INTO `test_db`.`persons`")),
            "{sqls:?}"
        );
    }

    /// #1436: Cypher writes go through the same check — CREATE sets
    /// the type, a mismatched SET is refused before its UPDATE.
    #[test]
    fn cypher_create_sets_type_and_mismatched_set_writes_nothing() {
        let (db, captured) = make_registry_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        conn.query("CREATE (a:Person {person_id: 'x1', name: 'A', age: 26})")
            .expect("CREATE");
        {
            let sqls = captured.lock().unwrap();
            let alter = sqls
                .iter()
                .position(|s| s.contains("MODIFY COLUMN `age` Nullable(Int64)"))
                .expect("age altered to Int64");
            let insert = sqls
                .iter()
                .position(|s| s.starts_with("INSERT INTO `test_db`.`persons`"))
                .expect("a persons INSERT");
            assert!(alter < insert, "{sqls:?}");
        }
        let before = captured.lock().unwrap().len();
        let err = conn
            .query("MATCH (a:Person) WHERE a.person_id = 'x1' SET a.age = 'old'")
            .unwrap_err();
        assert!(err.to_string().contains("property type mismatch"), "{err}");
        let sqls = captured.lock().unwrap();
        assert!(
            !sqls[before..]
                .iter()
                .any(|s| s.starts_with("UPDATE `test_db`.`persons`")),
            "no UPDATE ran: {:?}",
            &sqls[before..]
        );
    }

    /// #1436: edges follow the same rule as nodes.
    #[test]
    fn edge_first_value_sets_type_and_mismatch_is_an_error() {
        let (db, captured) = make_registry_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut props = HashMap::new();
        props.insert("since".to_string(), Value::Int64(2020));
        conn.create_edge("KNOWS", "p1", "p2", props).unwrap();
        {
            let sqls = captured.lock().unwrap();
            assert!(
                sqls.iter()
                    .any(|s| { s.contains("MODIFY COLUMN `since_year` Nullable(Int64)") }),
                "{sqls:?}"
            );
        }
        let mut props = HashMap::new();
        props.insert("since".to_string(), Value::String("2020".to_string()));
        let err = conn.create_edge("KNOWS", "p1", "p2", props).unwrap_err();
        assert!(err.to_string().contains("property type mismatch"), "{err}");
    }

    /// #1436: the recorded type survives reopening — a new
    /// `Database` over the same registry store (the simulated
    /// `session_dir`) still refuses the other type and does not
    /// re-alter the column.
    #[test]
    fn set_type_survives_a_new_database_over_the_same_registry() {
        let (db, captured) = make_registry_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        conn.create_node("Person", person_props("p1", Value::Int64(26)))
            .unwrap();
        drop(conn);
        let reopened = Database {
            executor: Arc::clone(&db.executor),
            remote_executor: None,
            schema: build_writable_test_schema(),
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
            executor_kind: crate::database::ExecutorKind::EmbeddedChdb,
            dialect: clickgraph::sql_generator::SqlDialect::ClickHouse,
            load_warnings: Vec::new(),
        };
        let conn = Connection::new(&reopened).unwrap();
        let err = conn
            .create_node(
                "Person",
                person_props("p2", Value::String("old".to_string())),
            )
            .unwrap_err();
        assert!(err.to_string().contains("property type mismatch"), "{err}");
        conn.create_node("Person", person_props("p3", Value::Int64(31)))
            .unwrap();
        let sqls = captured.lock().unwrap();
        let alters = sqls
            .iter()
            .filter(|s| s.contains("MODIFY COLUMN `age`"))
            .count();
        assert_eq!(alters, 1, "altered once, at first set: {sqls:?}");
    }

    /// The Cypher literal classifier behind the registry check.
    #[test]
    fn raw_sql_literal_categories() {
        let class = |s: &str| classify_raw_sql_literal(s);
        assert_eq!(
            class("26"),
            Some((PropertyCategory::Integer, "Int64".to_string()))
        );
        assert_eq!(
            class("-1e19"),
            Some((PropertyCategory::Float, "Float64".to_string()))
        );
        assert_eq!(
            class("3.14"),
            Some((PropertyCategory::Float, "Float64".to_string()))
        );
        assert_eq!(
            class("'Alice'"),
            Some((PropertyCategory::String, "String".to_string()))
        );
        assert_eq!(
            class("true"),
            Some((PropertyCategory::Boolean, "UInt8".to_string()))
        );
        assert_eq!(
            class("toDate('2024-01-15')"),
            Some((PropertyCategory::Temporal, "Date32".to_string()))
        );
        assert_eq!(
            class("toDateTime64('2024-01-15 10:30:00', 3)"),
            Some((PropertyCategory::Temporal, "DateTime64(3)".to_string()))
        );
        assert_eq!(class("NULL"), None);
        assert_eq!(class("full_name + 1"), None);
        assert_eq!(class("$x"), None);
        assert_eq!(class(""), None);
    }

    fn build_computed_test_schema() -> Arc<GraphSchema> {
        let yaml = "name: test_computed\ngraph_schema:\n  nodes:\n    - label: Person\n      database: test_db\n      table: persons\n      node_id: person_id\n      property_mappings:\n        person_id: person_id\n        name: full_name\n        age: age\n        score: score\n      property_types:\n        name: string\n        age: integer\n        score: float\n  edges: []\n";
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        Arc::new(config.to_graph_schema().expect("valid schema"))
    }

    /// #1665: a computed SET value is typed before writing — a
    /// string (a.name) into the declared-integer age, or a float
    /// (a.score) into it, is an error and no UPDATE runs; an integer
    /// computed value into age is fine, and into the declared-float
    /// score it widens.
    #[test]
    fn computed_values_are_checked_against_declared_types() {
        let (db, captured) = make_registry_db(build_computed_test_schema());
        let conn = Connection::new(&db).unwrap();
        let set = |conn: &Connection<'_>, cypher: &str| conn.query(cypher);
        let mut before = captured.lock().unwrap().len();
        let err = set(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'x1' SET a.age = a.name",
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("property type mismatch"), "{msg}");
        assert!(msg.contains("is integer (Int64)"), "{msg}");
        assert!(msg.contains("has string"), "{msg}");
        assert!(
            !captured.lock().unwrap()[before..]
                .iter()
                .any(|s| s.starts_with("UPDATE `test_db`.`persons`")),
            "no UPDATE ran for the string computed value"
        );

        before = captured.lock().unwrap().len();
        let err = set(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'x1' SET a.age = a.score + 1",
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("is integer (Int64)"), "{msg}");
        assert!(msg.contains("has float"), "{msg}");
        assert!(
            !captured.lock().unwrap()[before..]
                .iter()
                .any(|s| s.starts_with("UPDATE `test_db`.`persons`")),
            "no UPDATE ran for the float computed value"
        );

        set(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'x1' SET a.age = a.age + 1",
        )
        .expect("computed int into declared int");
        set(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'x1' SET a.score = a.age + 1",
        )
        .expect("computed int widens into declared float");
        set(
            &conn,
            "MATCH (a:Person) WHERE a.person_id = 'x1' SET a.score = a.score + a.age",
        )
        .expect("computed float into declared float");
        assert!(
            captured
                .lock()
                .unwrap()
                .iter()
                .filter(|s| s.starts_with("UPDATE `test_db`.`persons`"))
                .count()
                >= 3,
            "the matching computed UPDATEs ran"
        );
    }

    /// #1665: a computed CREATE value is typed the same way.
    #[test]
    fn computed_create_values_are_checked() {
        let (db, _captured) = make_registry_db(build_computed_test_schema());
        let conn = Connection::new(&db).unwrap();
        conn.query("CREATE (a:Person {person_id: 'c1', age: 1 + 1})")
            .expect("computed int constant into declared int");
        let err = conn
            .query("CREATE (a:Person {person_id: 'c2', age: toString(1)})")
            .unwrap_err();
        assert!(err.to_string().contains("property type mismatch"), "{err}");
    }

    fn build_create_values_schema() -> Arc<GraphSchema> {
        // `age` declared integer; `h` mapped but undeclared.
        let yaml = "name: test_create_values\ngraph_schema:\n  nodes:\n    - label: Person\n      database: test_db\n      table: persons\n      node_id: person_id\n      property_mappings:\n        person_id: person_id\n        name: full_name\n        age: age\n        h: h\n      property_types:\n        name: string\n        age: integer\n  edges: []\n";
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        Arc::new(config.to_graph_schema().expect("valid schema"))
    }

    /// #1665b row 1 (#1681: typed by DESCRIBE, not read-back rows):
    /// `UNWIND ['a','b'] AS s CREATE (:Person {age: s})` — the
    /// unwound strings into the declared-integer age are an error
    /// and nothing is written (no ALTER, no persons INSERT).
    #[test]
    fn unwind_var_create_into_declared_int_is_an_error() {
        let (db, captured) =
            make_registry_db_with_describe(build_create_values_schema(), &["String", "String"]);
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query("UNWIND ['a', 'b'] AS s CREATE (:Person {person_id: 'r1_' + s, age: s})")
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("property type mismatch"), "{msg}");
        assert!(msg.contains("is integer (Int64)"), "{msg}");
        assert!(msg.contains("has string"), "{msg}");
        assert!(
            !captured
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.starts_with("INSERT INTO `test_db`.`persons`")),
            "nothing inserted"
        );
    }

    /// #1665b row 2 (#1681: DESCRIBE types): `MATCH (p) CREATE
    /// (:Person {age: p.name})` — a cross-node string into the
    /// declared-integer age is an error; the same-type cross-node
    /// CREATE (`age: p.age`, `Nullable(Int64)`) runs as an
    /// INSERT…SELECT (no VALUES round-trip).
    #[test]
    fn cross_node_create_values_are_checked() {
        let (db, captured) =
            make_registry_db_with_describe(build_create_values_schema(), &["String", "String"]);
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query("MATCH (p:Person) CREATE (:Person {person_id: 'q1', age: p.name})")
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("property type mismatch"), "{msg}");
        assert!(msg.contains("has string"), "{msg}");
        assert!(
            !captured
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.starts_with("INSERT INTO `test_db`.`persons`")),
            "nothing inserted"
        );

        let (db, captured) = make_registry_db_with_describe(
            build_create_values_schema(),
            &["String", "Nullable(Int64)"],
        );
        let conn = Connection::new(&db).unwrap();
        conn.query("MATCH (p:Person) CREATE (:Person {person_id: 'q2', age: p.age})")
            .expect("same-type cross-node CREATE");
        assert!(
            captured.lock().unwrap().iter().any(|s| {
                s.starts_with("INSERT INTO `test_db`.`persons`") && s.contains("SELECT * FROM")
            }),
            "the INSERT…SELECT ran unchanged"
        );
    }

    /// #1665b row 3 + edges (#1681: DESCRIBE types): `UNWIND [3, 4]
    /// AS i CREATE (:Person {h: i})` — DESCRIBE's `UInt8` sets the
    /// undeclared `h` column (widened to Int64) before the INSERT; a
    /// mixed `[5, 'x']` (`Variant(String, UInt8)`) into the same
    /// undeclared column is refused with nothing written
    /// (whole-statement atomicity, as `plan_writes` validates before
    /// any statement runs); a NULL-able integer (`Nullable(UInt8)`)
    /// into the declared integer age stays allowed.
    #[test]
    fn unwind_var_create_sets_undeclared_type_and_mixed_errors_atomically() {
        let (db, captured) =
            make_registry_db_with_describe(build_create_values_schema(), &["String", "UInt8"]);
        let conn = Connection::new(&db).unwrap();
        conn.query("UNWIND [3, 4] AS i CREATE (:Person {person_id: 'u' + toString(i), h: i})")
            .expect("int unwound into undeclared h");
        {
            let sqls = captured.lock().unwrap();
            let alter = sqls
                .iter()
                .position(|s| s.contains("MODIFY COLUMN `h` Nullable(Int64)"))
                .expect("h altered to Int64 on first row");
            let insert = sqls
                .iter()
                .position(|s| {
                    s.starts_with("INSERT INTO `test_db`.`persons`") && s.contains("SELECT * FROM")
                })
                .expect("a persons INSERT…SELECT");
            assert!(alter < insert, "ALTER before INSERT: {sqls:?}");
            assert!(
                sqls.iter()
                    .any(|s| s.contains("'persons', 'h', 'set', 'integer', 'Int64'")),
                "registry row for h: {sqls:?}"
            );
        }

        let (db, captured) = make_registry_db_with_describe(
            build_create_values_schema(),
            &["String", "Variant(String, UInt8)"],
        );
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query("UNWIND [5, 'x'] AS i CREATE (:Person {person_id: 'm' + toString(i), h: i})")
            .unwrap_err();
        assert!(err.to_string().contains("property type mismatch"), "{err}");
        assert!(err.to_string().contains("Variant(String, UInt8)"), "{err}");
        assert!(
            !captured
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.starts_with("INSERT INTO `test_db`.`persons`")),
            "nothing inserted (atomic)"
        );

        let (db, _captured) = make_registry_db_with_describe(
            build_create_values_schema(),
            &["String", "Nullable(UInt8)"],
        );
        let conn = Connection::new(&db).unwrap();
        conn.query("UNWIND [null, 7] AS i CREATE (:Person {person_id: 'n' + toString(i), age: i})")
            .expect("NULL into a declared column stays allowed");
    }

    /// #1681 caveat: DESCRIBE types a select even when it finds
    /// nothing, but an UNDECLARED column must not take that type from
    /// an empty result — the count probe over the same select decides
    /// (0 rows: no ALTER, no registry row, the INSERT…SELECT still
    /// runs and inserts nothing). A DECLARED target is type-checked
    /// from DESCRIBE alone, empty or not.
    #[test]
    fn empty_select_sets_no_undeclared_type_but_declared_targets_still_check() {
        let (db, captured) = make_registry_db_with_describe_count(
            build_create_values_schema(),
            &["String", "Float64"],
            0,
        );
        let conn = Connection::new(&db).unwrap();
        conn.query("UNWIND [1.0, 2.5] AS f CREATE (:Person {person_id: 'e' + toString(f), h: f})")
            .expect("an empty select writes nothing and sets nothing");
        {
            let sqls = captured.lock().unwrap();
            assert!(
                sqls.iter().any(|s| s.contains("__cg_count")),
                "the emptiness count probe ran: {sqls:?}"
            );
            assert!(
                !sqls.iter().any(|s| s.contains("MODIFY COLUMN `h`")),
                "no ALTER from an empty result: {sqls:?}"
            );
            assert!(
                !sqls.iter().any(|s| s.contains("'persons', 'h', 'set'")),
                "no registry row from an empty result: {sqls:?}"
            );
            assert!(
                sqls.iter().any(|s| {
                    s.starts_with("INSERT INTO `test_db`.`persons`") && s.contains("SELECT * FROM")
                }),
                "the INSERT…SELECT still ran: {sqls:?}"
            );
        }

        let (db, captured) = make_registry_db_with_describe_count(
            build_create_values_schema(),
            &["String", "String"],
            0,
        );
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query("UNWIND ['a'] AS s CREATE (:Person {person_id: 'e' + s, age: s})")
            .unwrap_err();
        assert!(
            err.to_string().contains("property type mismatch"),
            "declared target checks from DESCRIBE alone: {err}"
        );
        assert!(
            !captured
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.starts_with("INSERT INTO `test_db`.`persons`")),
            "nothing inserted"
        );
    }

    /// #1665: a computed value neither static inference nor a probe
    /// can type, into a column with a (declared) type, is refused
    /// loudly — naming the property and its type — before writing.
    #[test]
    fn unknown_computed_into_a_typed_column_is_refused() {
        let (db, captured) = make_registry_db(build_computed_test_schema());
        let conn = Connection::new(&db).unwrap();
        let before = captured.lock().unwrap().len();
        let err = conn
            .query(
                "MATCH (a:Person) WHERE a.person_id = 'x1' \
                 SET a.age = CASE WHEN a.age > 0 THEN a.age ELSE a.age END",
            )
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("property type mismatch"), "{msg}");
        assert!(msg.contains("age"), "{msg}");
        assert!(msg.contains("is integer (Int64)"), "{msg}");
        assert!(msg.contains("unknown"), "{msg}");
        assert!(
            !captured.lock().unwrap()[before..]
                .iter()
                .any(|s| s.starts_with("UPDATE `test_db`.`persons`")),
            "no UPDATE ran for the untypable computed value"
        );
    }

    /// #1665: where static inference cannot decide, the `toTypeName`
    /// probe decides: an Int64 answer lets the write run, a String
    /// answer refuses it.
    #[test]
    fn type_probe_decides_an_unknown_computed_value() {
        let (db, captured) = make_registry_db_with_probe(build_computed_test_schema(), "Int64");
        let conn = Connection::new(&db).unwrap();
        conn.query(
            "MATCH (a:Person) WHERE a.person_id = 'x1' \
             SET a.age = CASE WHEN a.age > 0 THEN a.age ELSE a.age END",
        )
        .expect("probe says Int64: the UPDATE runs");
        assert!(
            captured
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.starts_with("SELECT toTypeName(")),
            "a toTypeName probe ran"
        );
        assert!(
            captured
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.starts_with("UPDATE `test_db`.`persons`")),
            "the UPDATE ran"
        );

        let (db, _captured) = make_registry_db_with_probe(build_computed_test_schema(), "String");
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query(
                "MATCH (a:Person) WHERE a.person_id = 'x1' \
                 SET a.age = CASE WHEN a.age > 0 THEN a.age ELSE a.age END",
            )
            .unwrap_err();
        assert!(err.to_string().contains("has string"), "{err}");
    }

    /// #1665 (parameters): the direct API's values are known-typed —
    /// an integer into the declared-float score widens, a float or a
    /// boolean into the declared-integer age is an error.
    #[test]
    fn api_values_follow_the_same_lattice() {
        let (db, _captured) = make_registry_db(build_computed_test_schema());
        let conn = Connection::new(&db).unwrap();
        let props = |id: &str, key: &str, value: Value| {
            let mut p = HashMap::new();
            p.insert("person_id".to_string(), Value::String(id.to_string()));
            p.insert(key.to_string(), value);
            p
        };
        conn.create_node("Person", props("p1", "score", Value::Int64(3)))
            .expect("an integer widens into a declared float");
        let err = conn
            .create_node("Person", props("p2", "age", Value::Float64(1.5)))
            .unwrap_err();
        assert!(err.to_string().contains("property type mismatch"), "{err}");
        let err = conn
            .create_node("Person", props("p3", "age", Value::Bool(true)))
            .unwrap_err();
        assert!(err.to_string().contains("property type mismatch"), "{err}");
    }

    fn make_error_db(schema: Arc<GraphSchema>) -> Database {
        use async_trait::async_trait;
        use clickgraph::executor::{ExecutorError, QueryExecutor};
        struct ErrorExecutor;
        #[async_trait]
        impl QueryExecutor for ErrorExecutor {
            async fn execute_json(
                &self,
                _sql: &str,
                _role: Option<&str>,
            ) -> Result<Vec<serde_json::Value>, ExecutorError> {
                Err(ExecutorError::QueryFailed("test error".to_string()))
            }
            async fn execute_text(
                &self,
                _sql: &str,
                _format: &str,
                _role: Option<&str>,
            ) -> Result<String, ExecutorError> {
                Err(ExecutorError::QueryFailed("test error".to_string()))
            }
        }
        Database {
            executor: Arc::new(ErrorExecutor),
            remote_executor: None,
            schema,
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
            executor_kind: crate::database::ExecutorKind::EmbeddedChdb,
            dialect: clickgraph::sql_generator::SqlDialect::ClickHouse,
            load_warnings: Vec::new(),
        }
    }

    /// #1373: a long statement translated from a thread with a small stack
    /// (a spawned Rust thread's 2 MB) ran on that stack and aborted the
    /// process; it now runs on a thread with the servers' stack. A short
    /// one still runs inline, and one of more than `MAX_CLAUSES` clauses is
    /// refused before anything parses it.
    #[test]
    fn a_long_statement_translates_from_a_small_stack() {
        let db = make_stub_db();
        let conn = Connection::new(&db).unwrap();
        let chain = |n: usize| {
            format!(
                "MATCH (u:User) {}RETURN u.name",
                "WITH u LIMIT 10 ".repeat(n)
            )
        };
        let results = std::thread::scope(|s| {
            std::thread::Builder::new()
                .stack_size(2 * 1024 * 1024)
                .spawn_scoped(s, || {
                    [
                        conn.query_to_sql(&chain(15)).map(|_| ()),
                        conn.query_to_sql(&chain(900)).map(|_| ()),
                        conn.query(&chain(900)).map(|_| ()),
                        conn.query_to_sql(&chain(1500)).map(|_| ()),
                        // A free-standing OFFSET chain, a long operator
                        // chain and deep brackets recurse too (review of
                        // #1506): they hop by their tokens and nesting.
                        conn.query_to_sql(&format!(
                            "MATCH (u:User) {}RETURN u.name",
                            "OFFSET 1 ".repeat(900)
                        ))
                        .map(|_| ()),
                        conn.query_to_sql(&format!(
                            "MATCH (u:User) RETURN 1{} AS x",
                            " + 1".repeat(2000)
                        ))
                        .map(|_| ()),
                        conn.query_to_sql(&format!(
                            "MATCH (u:User) RETURN {}1{} AS x",
                            "[".repeat(300),
                            "]".repeat(300)
                        ))
                        .map(|_| ()),
                    ]
                })
                .unwrap()
                .join()
                .unwrap()
        });
        let [short, long, executed, too_long, offsets, operators, brackets] = results;
        short.unwrap();
        long.unwrap();
        executed.unwrap();
        offsets.unwrap();
        operators.unwrap();
        brackets.unwrap();
        let err = too_long.unwrap_err().to_string();
        assert!(
            err.contains("a statement of 1502 clauses (at most 1000)"),
            "{err}"
        );
    }

    #[test]
    fn test_query_to_sql_basic_match() {
        let db = make_stub_db();
        let conn = Connection::new(&db).unwrap();
        let sql = conn.query_to_sql("MATCH (u:User) RETURN u.name").unwrap();
        assert!(sql.contains("users") && sql.contains("full_name"));
    }

    #[test]
    fn test_query_to_sql_relationship() {
        let db = make_stub_db();
        let conn = Connection::new(&db).unwrap();
        let sql = conn
            .query_to_sql("MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN a.name, b.name")
            .unwrap();
        assert!(sql.contains("follows") && sql.contains("full_name"));
    }

    #[test]
    fn test_query_to_sql_parse_error() {
        let db = make_stub_db();
        let conn = Connection::new(&db).unwrap();
        assert!(conn.query_to_sql("NOT VALID CYPHER @@@@").is_err());
    }

    #[test]
    fn test_export_to_sql_parquet() {
        use crate::export::ExportOptions;
        let db = make_stub_db();
        let conn = Connection::new(&db).unwrap();
        let sql = conn
            .export_to_sql(
                "MATCH (u:User) RETURN u.name",
                "output.parquet",
                ExportOptions::default(),
            )
            .unwrap();
        assert!(sql.starts_with("INSERT INTO FUNCTION file('output.parquet', 'Parquet')"));
    }

    #[test]
    fn test_execute_sql_propagates_executor_errors() {
        let db = make_error_db(build_test_schema());
        let conn = Connection::new(&db).unwrap();
        assert!(matches!(
            conn.execute_sql("SELECT 1").unwrap_err(),
            EmbeddedError::Executor(_)
        ));
    }

    #[test]
    fn test_create_node_with_caller_provided_id() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut props = HashMap::new();
        props.insert("person_id".to_string(), Value::String("p1".to_string()));
        props.insert("name".to_string(), Value::String("Alice".to_string()));
        assert_eq!(conn.create_node("Person", props).unwrap(), "p1");
        let sqls = captured.lock().unwrap();
        // The type-registry statements (#1436) precede the INSERT.
        let insert = find_first_with_prefix(&sqls, "INSERT INTO `test_db`.`persons`")
            .expect("a persons INSERT");
        assert!(
            insert.contains("full_name") && insert.contains("'Alice'"),
            "{insert}"
        );
    }

    #[test]
    fn test_create_node_unknown_property_returns_validation_error() {
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut props = HashMap::new();
        props.insert("nonexistent".to_string(), Value::String("val".to_string()));
        assert!(matches!(
            conn.create_node("Person", props).unwrap_err(),
            EmbeddedError::Validation(_)
        ));
    }

    #[test]
    fn test_create_edge_generates_correct_insert() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut props = HashMap::new();
        props.insert("since".to_string(), Value::Int64(2020));
        assert!(conn.create_edge("KNOWS", "p1", "p2", props).is_ok());
        let sqls = captured.lock().unwrap();
        let insert =
            find_first_with_prefix(&sqls, "INSERT INTO `test_db`.`knows`").expect("a knows INSERT");
        assert!(
            insert.contains("from_person_id") && insert.contains("since_year"),
            "{insert}"
        );
    }

    #[test]
    fn test_upsert_node_without_id_returns_validation_error() {
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut props = HashMap::new();
        props.insert("name".to_string(), Value::String("Alice".to_string()));
        assert!(conn
            .upsert_node("Person", props)
            .unwrap_err()
            .to_string()
            .contains("person_id"));
    }

    #[test]
    fn test_create_nodes_batch() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut row1 = HashMap::new();
        row1.insert("person_id".to_string(), Value::String("p1".to_string()));
        let mut row2 = HashMap::new();
        row2.insert("person_id".to_string(), Value::String("p2".to_string()));
        let ids = conn.create_nodes("Person", vec![row1, row2]).unwrap();
        assert_eq!(ids, vec!["p1", "p2"]);
        assert_eq!(captured.lock().unwrap().len(), 1);
    }

    // --- delete_nodes tests ---

    #[test]
    fn test_delete_nodes_generates_correct_sql() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut filters = HashMap::new();
        filters.insert("name".to_string(), Value::String("Alice".to_string()));
        assert!(conn.delete_nodes("Person", filters).is_ok());
        let sqls = captured.lock().unwrap();
        let sql = &sqls[0];
        assert!(sql.contains("DELETE FROM") && sql.contains("WHERE"));
        assert!(sql.contains("full_name") && sql.contains("'Alice'"));
    }

    #[test]
    fn test_delete_nodes_unknown_label() {
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut f = HashMap::new();
        f.insert("name".to_string(), Value::String("x".to_string()));
        assert!(conn
            .delete_nodes("NonExistent", f)
            .unwrap_err()
            .to_string()
            .contains("NonExistent"));
    }

    #[test]
    fn test_delete_nodes_source_backed() {
        let db = make_stub_db_with_schema(build_source_backed_schema());
        let conn = Connection::new(&db).unwrap();
        let mut f = HashMap::new();
        f.insert("name".to_string(), Value::String("x".to_string()));
        assert!(conn
            .delete_nodes("ReadOnlyUser", f)
            .unwrap_err()
            .to_string()
            .contains("source-backed"));
    }

    #[test]
    fn test_delete_nodes_unknown_filter_key() {
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut f = HashMap::new();
        f.insert("bad_key".to_string(), Value::String("x".to_string()));
        assert!(conn
            .delete_nodes("Person", f)
            .unwrap_err()
            .to_string()
            .contains("bad_key"));
    }

    // --- delete_edges tests ---

    #[test]
    fn test_delete_edges_with_from_to_id() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut f = HashMap::new();
        f.insert("from_id".to_string(), Value::String("p1".to_string()));
        f.insert("to_id".to_string(), Value::String("p2".to_string()));
        assert!(conn.delete_edges("KNOWS", f).is_ok());
        let sqls = captured.lock().unwrap();
        assert!(sqls[0].contains("from_person_id") && sqls[0].contains("to_person_id"));
    }

    #[test]
    fn test_delete_edges_source_backed() {
        let db = make_stub_db_with_schema(build_source_backed_schema());
        let conn = Connection::new(&db).unwrap();
        let mut f = HashMap::new();
        f.insert("from_id".to_string(), Value::String("p1".to_string()));
        assert!(conn
            .delete_edges("READ_ONLY_FOLLOWS", f)
            .unwrap_err()
            .to_string()
            .contains("source-backed"));
    }

    #[test]
    fn test_delete_edges_combined_filters() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut f = HashMap::new();
        f.insert("from_id".to_string(), Value::String("p1".to_string()));
        f.insert("to_id".to_string(), Value::String("p2".to_string()));
        f.insert("since".to_string(), Value::Int64(2020));
        assert!(conn.delete_edges("KNOWS", f).is_ok());
        let sqls = captured.lock().unwrap();
        assert!(
            sqls[0].contains("from_person_id")
                && sqls[0].contains("since_year")
                && sqls[0].contains("AND")
        );
    }

    // --- import_json tests ---

    #[test]
    fn test_import_json_maps_keys() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let json_data = "{\"person_id\": \"p1\", \"name\": \"Alice\"}\n{\"person_id\": \"p2\", \"name\": \"Bob\"}";
        // import_json returns () — verify it succeeds without error
        conn.import_json("Person", json_data).unwrap();
        let sqls = captured.lock().unwrap();
        let insert = find_first_with_prefix(&sqls, "INSERT INTO `test_db`.`persons`")
            .expect("a persons INSERT");
        assert!(
            insert.contains("FORMAT JSONEachRow") && insert.contains("full_name"),
            "{insert}"
        );
    }

    #[test]
    fn test_import_json_unknown_label() {
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        assert!(conn.import_json("NonExistent", "{}").is_err());
    }

    #[test]
    fn test_import_json_source_backed() {
        let db = make_stub_db_with_schema(build_source_backed_schema());
        let conn = Connection::new(&db).unwrap();
        assert!(conn
            .import_json("ReadOnlyUser", "{\"name\":\"x\"}")
            .unwrap_err()
            .to_string()
            .contains("source-backed"));
    }

    #[test]
    fn test_import_json_unknown_keys_skipped() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        assert!(conn
            .import_json(
                "Person",
                "{\"person_id\":\"p1\",\"name\":\"Alice\",\"unknown\":\"x\"}"
            )
            .is_ok());
        let sqls = captured.lock().unwrap();
        let insert = find_first_with_prefix(&sqls, "INSERT INTO `test_db`.`persons`")
            .expect("a persons INSERT");
        assert!(
            !insert.contains("unknown") && insert.contains("full_name"),
            "{insert}"
        );
    }

    // --- import_json_file tests ---

    #[test]
    fn test_import_json_file_nonexistent() {
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        assert!(matches!(
            conn.import_json_file("Person", "/nonexistent/data.json")
                .unwrap_err(),
            EmbeddedError::Io(_)
        ));
    }

    #[test]
    fn test_import_json_file_generates_sql() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let tmp = tempfile::NamedTempFile::new().unwrap();
        assert!(conn
            .import_json_file("Person", tmp.path().to_str().unwrap())
            .is_ok());
        let sqls = captured.lock().unwrap();
        assert!(
            sqls[0].contains("INSERT INTO")
                && sqls[0].contains("FROM file(")
                && sqls[0].contains("JSONEachRow")
        );
    }

    #[test]
    fn test_import_json_file_source_backed() {
        let db = make_stub_db_with_schema(build_source_backed_schema());
        let conn = Connection::new(&db).unwrap();
        let tmp = tempfile::NamedTempFile::new().unwrap();
        assert!(conn
            .import_json_file("ReadOnlyUser", tmp.path().to_str().unwrap())
            .unwrap_err()
            .to_string()
            .contains("source-backed"));
    }

    // --- import_csv_file / import_parquet_file / import_file tests ---

    #[test]
    fn test_import_csv_file_generates_sql() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let tmp = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
        conn.import_csv_file("Person", tmp.path().to_str().unwrap())
            .unwrap();
        let sqls = captured.lock().unwrap();
        assert!(
            sqls[0].contains("INSERT INTO") && sqls[0].contains("CSVWithNames"),
            "SQL: {}",
            sqls[0]
        );
    }

    #[test]
    fn test_import_parquet_file_generates_sql() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let tmp = tempfile::Builder::new()
            .suffix(".parquet")
            .tempfile()
            .unwrap();
        conn.import_parquet_file("Person", tmp.path().to_str().unwrap())
            .unwrap();
        let sqls = captured.lock().unwrap();
        assert!(
            sqls[0].contains("INSERT INTO") && sqls[0].contains("Parquet"),
            "SQL: {}",
            sqls[0]
        );
    }

    #[test]
    fn test_import_file_auto_detect_csv() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let tmp = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
        conn.import_file("Person", tmp.path().to_str().unwrap())
            .unwrap();
        let sqls = captured.lock().unwrap();
        assert!(sqls[0].contains("CSVWithNames"), "SQL: {}", sqls[0]);
    }

    #[test]
    fn test_import_file_auto_detect_parquet() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let tmp = tempfile::Builder::new()
            .suffix(".parquet")
            .tempfile()
            .unwrap();
        conn.import_file("Person", tmp.path().to_str().unwrap())
            .unwrap();
        let sqls = captured.lock().unwrap();
        assert!(sqls[0].contains("Parquet"), "SQL: {}", sqls[0]);
    }

    #[test]
    fn test_import_file_unknown_extension() {
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let tmp = tempfile::Builder::new().suffix(".xyz").tempfile().unwrap();
        let err = conn
            .import_file("Person", tmp.path().to_str().unwrap())
            .unwrap_err();
        assert!(
            err.to_string().contains("Cannot determine import format"),
            "Error: {}",
            err
        );
    }

    // --- remote executor tests ---

    #[test]
    fn test_query_remote_without_config_returns_error() {
        let db = make_stub_db();
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query_remote("MATCH (u:User) RETURN u.name")
            .unwrap_err();
        assert!(
            err.to_string().contains("No remote executor configured"),
            "unexpected error: {}",
            err
        );
    }

    #[test]
    fn test_query_remote_graph_without_config_returns_error() {
        let db = make_stub_db();
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query_remote_graph("MATCH (u:User) RETURN u.name")
            .unwrap_err();
        assert!(
            err.to_string().contains("No remote executor configured"),
            "unexpected error: {}",
            err
        );
    }

    // --- store_subgraph tests ---

    #[test]
    fn test_store_subgraph_empty_graph() {
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let graph = GraphResult::empty();
        let stats = conn.store_subgraph(&graph).unwrap();
        assert_eq!(stats.nodes_stored, 0);
        assert_eq!(stats.edges_stored, 0);
    }

    #[test]
    fn test_store_subgraph_nodes_only() {
        use crate::graph_result::{GraphNode, GraphResultBuilder};
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();

        let mut builder = GraphResultBuilder::new();
        let mut props = HashMap::new();
        props.insert("person_id".to_string(), Value::String("p1".to_string()));
        props.insert("name".to_string(), Value::String("Alice".to_string()));
        builder.add_node(GraphNode {
            id: "Person:p1".to_string(),
            labels: vec!["Person".to_string()],
            properties: props,
        });
        let graph = builder.build();
        let stats = conn.store_subgraph(&graph).unwrap();
        assert_eq!(stats.nodes_stored, 1);
        assert_eq!(stats.edges_stored, 0);

        let sqls = captured.lock().unwrap();
        let insert = find_first_with_prefix(&sqls, "INSERT INTO `test_db`.`persons`")
            .expect("a persons INSERT");
        assert!(insert.contains("full_name"), "SQL: {insert}");
    }

    #[test]
    fn test_store_subgraph_edges() {
        use crate::graph_result::{GraphEdge, GraphResultBuilder};
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();

        let mut builder = GraphResultBuilder::new();
        builder.add_edge(GraphEdge {
            id: "KNOWS:p1:p2".to_string(),
            type_name: "KNOWS".to_string(),
            from_id: "Person:p1".to_string(),
            to_id: "Person:p2".to_string(),
            properties: HashMap::new(),
        });
        let graph = builder.build();
        let stats = conn.store_subgraph(&graph).unwrap();
        assert_eq!(stats.nodes_stored, 0);
        assert_eq!(stats.edges_stored, 1);

        let sqls = captured.lock().unwrap();
        assert!(
            sqls[0].contains("from_person_id") && sqls[0].contains("to_person_id"),
            "SQL: {}",
            sqls[0]
        );
    }

    // --- SQL injection tests ---

    #[test]
    fn test_delete_filter_values_escaped() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut f = HashMap::new();
        f.insert(
            "name".to_string(),
            Value::String("'; DROP TABLE users; --".to_string()),
        );
        assert!(conn.delete_nodes("Person", f).is_ok());
        let sqls = captured.lock().unwrap();
        // The single quote is escaped to '' so ClickHouse treats it as a string literal
        assert!(
            sqls[0].contains("''"),
            "single quote should be escaped: {}",
            sqls[0]
        );
        // The value is safely inside a string literal, not executable SQL
        assert!(
            sqls[0].contains("''';"),
            "escaped quote should precede semicolon: {}",
            sqls[0]
        );
    }

    // -----------------------------------------------------------------------
    // Cypher write dispatch (Phase 3)
    // -----------------------------------------------------------------------

    #[test]
    fn cypher_create_routes_to_write_path_and_emits_insert() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let mut result = conn
            .query("CREATE (a:Person {person_id: 'p1', name: 'Alice'})")
            .expect("CREATE should succeed via write dispatch");

        // Counters surface as a single-row QueryResult per Decision 0.8.
        assert_eq!(result.get_column_names().len(), 4);
        assert_eq!(result.num_rows(), 1);
        let row = result.next().unwrap();
        assert_eq!(row.get("nodes_created").unwrap().as_i64(), Some(1));

        let sqls = captured.lock().unwrap();
        // Exactly one persons INSERT (the type-registry statements
        // of #1436 precede it).
        let inserts: Vec<&String> = sqls
            .iter()
            .filter(|s| s.starts_with("INSERT INTO `test_db`.`persons`"))
            .collect();
        assert_eq!(inserts.len(), 1, "expected one INSERT, got {:?}", sqls);
        // No SETTINGS at query time per Decision 0.7.
        assert!(
            !inserts[0].to_lowercase().contains("settings"),
            "must not emit SETTINGS at query time, got: {}",
            inserts[0]
        );
    }

    /// `find_first_with_prefix` lets dispatch tests probe the captured
    /// SQL stream without depending on the exact ordering between
    /// count-probes (Phase 5d) and the lightweight DELETE/UPDATE itself.
    fn find_first_with_prefix<'a>(sqls: &'a [String], prefix: &str) -> Option<&'a String> {
        sqls.iter().find(|s| s.starts_with(prefix))
    }

    #[test]
    fn cypher_set_routes_to_write_path_and_emits_update() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let result = conn
            .query("MATCH (a:Person) WHERE a.person_id = 'p1' SET a.name = 'Bob'")
            .expect("SET should succeed via write dispatch");
        let mut iter = result.into_iter();
        let row = iter.next().unwrap();
        // CapturingExecutor returns `n=1` for count probes (one match
        // per write op), so properties_set = 1 assignment * 1 row.
        assert_eq!(row.get("properties_set").unwrap().as_i64(), Some(1));

        let sqls = captured.lock().unwrap();
        let update = find_first_with_prefix(&sqls, "UPDATE")
            .unwrap_or_else(|| panic!("expected UPDATE in captured SQL, got: {:?}", *sqls));
        // Lightweight UPDATE — no mutations_sync.
        assert!(
            !update.to_lowercase().contains("mutations_sync"),
            "must not emit mutations_sync, got: {}",
            update
        );
    }

    #[test]
    fn cypher_delete_routes_to_write_path_and_emits_delete() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let result = conn
            .query("MATCH (a:Person) WHERE a.person_id = 'p1' DELETE a")
            .expect("DELETE should succeed via write dispatch");
        let mut iter = result.into_iter();
        let row = iter.next().unwrap();
        // CapturingExecutor's count probe returns `n=1` → nodes_deleted=1.
        assert_eq!(row.get("nodes_deleted").unwrap().as_i64(), Some(1));

        let sqls = captured.lock().unwrap();
        find_first_with_prefix(&sqls, "DELETE FROM")
            .unwrap_or_else(|| panic!("expected DELETE FROM in captured SQL, got: {:?}", *sqls));
    }

    #[test]
    fn cypher_detach_delete_emits_rel_then_node_delete_sequence() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let result = conn
            .query("MATCH (a:Person) WHERE a.person_id = 'p1' DETACH DELETE a")
            .expect("DETACH DELETE should succeed");
        let mut iter = result.into_iter();
        let row = iter.next().unwrap();
        // KNOWS touches Person on both sides → 2 rel-cleanup deletes,
        // then 1 node delete. With the per-op `n=1` mock, that's
        // relationships_deleted >= 1 and nodes_deleted = 1.
        assert!(row.get("relationships_deleted").unwrap().as_i64().unwrap() >= 1);
        assert_eq!(row.get("nodes_deleted").unwrap().as_i64(), Some(1));

        let sqls = captured.lock().unwrap();
        // Last DELETE statement is the node delete (rel cleanups precede).
        let last_delete = sqls
            .iter()
            .rev()
            .find(|s| s.starts_with("DELETE FROM"))
            .unwrap_or_else(|| panic!("expected DELETE in captured SQL, got: {:?}", *sqls));
        assert!(
            last_delete.contains("`persons`") || last_delete.contains("`person`"),
            "node DELETE must come last, got: {}",
            last_delete
        );
    }

    #[test]
    fn cypher_remove_routes_to_write_path() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        conn.query("MATCH (a:Person) WHERE a.person_id = 'p1' REMOVE a.name")
            .expect("REMOVE should succeed");
        let sqls = captured.lock().unwrap();
        let update = find_first_with_prefix(&sqls, "UPDATE").unwrap_or_else(|| {
            panic!(
                "REMOVE should emit an UPDATE setting NULL, got: {:?}",
                *sqls
            )
        });
        assert!(
            update.contains("SET `full_name` = NULL"),
            "REMOVE should emit SET … = NULL, got: {}",
            update
        );
    }

    #[test]
    fn cypher_write_rejected_in_sql_only_mode() {
        // `from_executor` tags the Database as SqlOnly. Writes must reject.
        let schema = build_writable_test_schema();
        let db = Database::from_executor(
            schema,
            Arc::new({
                use async_trait::async_trait;
                use clickgraph::executor::{ExecutorError, QueryExecutor};
                struct Stub;
                #[async_trait]
                impl QueryExecutor for Stub {
                    async fn execute_json(
                        &self,
                        _sql: &str,
                        _role: Option<&str>,
                    ) -> Result<Vec<serde_json::Value>, ExecutorError> {
                        Ok(vec![])
                    }
                    async fn execute_text(
                        &self,
                        _sql: &str,
                        _format: &str,
                        _role: Option<&str>,
                    ) -> Result<String, ExecutorError> {
                        Ok(String::new())
                    }
                }
                Stub
            }),
        )
        .unwrap();
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query("CREATE (a:Person {person_id: 'p1'})")
            .expect_err("must reject write in sql_only mode");
        let msg = err.to_string();
        assert!(
            msg.contains("embedded chdb mode") || msg.contains("EmbeddedChdb"),
            "expected executor-rejection error, got: {}",
            msg
        );
    }

    #[test]
    fn a_write_in_a_later_union_arm_routes_to_the_write_path() {
        // #1447: dispatch read only the first arm, so this reached the read
        // path ("ClickGraph is read-only"); the write planner refuses it.
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query(
                "MATCH (x:Person) RETURN x.name AS n UNION MATCH (y:Person) WHERE \
                 y.person_id = 'w' SET y.name = 'w' RETURN y.name AS n",
            )
            .expect_err("an update in a UNION is not planned");
        let msg = err.to_string();
        assert!(
            msg.contains("an updating clause in a UNION"),
            "expected the write planner's refusal, got: {msg}"
        );
        assert!(captured.lock().unwrap().is_empty(), "nothing must run");
    }

    /// #1447: a `COUNT { … }` subquery in a `SET` reaches the write
    /// pipeline (planned, or refused by the write planner) — never the
    /// legacy parse / read path ("ClickGraph is read-only").
    #[test]
    fn count_subquery_in_set_reaches_the_write_pipeline_1447() {
        let (db, _captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let result = conn.query(
            "MATCH (a:Person) WHERE a.person_id = 'p1' \
             SET a.age = COUNT { MATCH (a)-[:KNOWS]->(b:Person) }",
        );
        match result {
            Ok(_) => {} // planned by the write planner, ran on the stub
            Err(e) => {
                let msg = e.to_string();
                assert!(
                    !msg.contains("read-only"),
                    "must not fall through to the read path, got: {msg}"
                );
                assert!(
                    msg.contains("a SET value that reads a pattern"),
                    "expected the write planner's refusal, got: {msg}"
                );
            }
        }
    }

    #[test]
    fn the_cypher_prelude_is_read_and_dropped() {
        // #1371: `CYPHER ..` options before the statement (a parse error
        // before the shared front end).
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let plain = conn
            .query_to_sql("MATCH (p:Person) RETURN p.name AS n")
            .unwrap();
        let prefixed = conn
            .query_to_sql("CYPHER 5 replan=force MATCH (p:Person) RETURN p.name AS n")
            .unwrap();
        assert_eq!(plain, prefixed);
        let err = conn
            .query_to_sql("CYPHER replan=bogus MATCH (p:Person) RETURN p.name AS n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a valid option for replan"), "{err}");
        // EXPLAIN never runs a statement (a write would be applied).
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query("EXPLAIN CREATE (a:Person {person_id: 'p1'})")
            .unwrap_err()
            .to_string();
        assert!(err.contains("EXPLAIN"), "{err}");
        assert!(captured.lock().unwrap().is_empty(), "nothing must run");
    }

    #[test]
    fn union_arms_naming_different_graphs_are_refused() {
        // #1370: one schema, which USE does not choose; arms that name
        // different graphs cannot all run on it.
        let db = make_stub_db_with_schema(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let q = "MATCH (p:Person) RETURN p.name AS n";
        let err = conn
            .query_to_sql(&format!("USE a {q} UNION USE b {q}"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("Multiple graphs"), "{err}");
        let err = conn
            .query(&format!("USE a {q} UNION USE b {q}"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("Multiple graphs"), "{err}");
        assert!(conn
            .query_to_sql(&format!("USE a {q} UNION USE a {q}"))
            .is_ok());
    }

    /// `CREATE` with leading line comments must still route to the write
    /// path. Regression for the dispatch parser silently bypassing writes
    /// when the input contained comments.
    #[test]
    fn cypher_create_with_comments_routes_to_write_path() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let cypher = "// leading comment\n/* block comment */\nCREATE (a:Person {person_id: 'p1'})";
        let result = conn
            .query(cypher)
            .expect("CREATE with comments must route to write dispatch");
        let mut iter = result.into_iter();
        let row = iter.next().unwrap();
        assert_eq!(row.get("nodes_created").unwrap().as_i64(), Some(1));

        let sqls = captured.lock().unwrap();
        assert!(
            sqls[0].starts_with("INSERT INTO"),
            "comment-prefixed CREATE must still emit INSERT, got: {}",
            sqls[0]
        );
    }

    /// `MATCH … CREATE` (read query feeding a write) must enter the write
    /// pipeline rather than silently fall through to the read path. We pin
    /// only that dispatch reaches the write pipeline and produces a
    /// counter-shaped `QueryResult` — exact semantics for MATCH-driven
    /// CREATE may keep evolving.
    #[test]
    fn cypher_match_create_routes_to_write_path() {
        let (db, _captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let result = conn
            .query("MATCH (a:Person) CREATE (b:Person {person_id: 'p2'})")
            .expect("MATCH … CREATE must reach write pipeline");
        // Counter-shape ensures we routed to handle_write_async; if it
        // had fallen through to the read path, the QueryResult columns
        // would not be the four counter columns.
        let cols = result.get_column_names();
        assert_eq!(
            cols.len(),
            4,
            "expected counter result from write path, got cols={:?}",
            cols
        );
        assert!(cols.contains(&"nodes_created".to_string()));
    }

    /// Phase 5e: `MATCH (n) DELETE n` over a schema with multiple writable
    /// node labels must fan out into one DELETE per node table (and one
    /// `count()` probe per DELETE for accurate counters), not pick a
    /// single label via `find_alias_label` and silently leave the other
    /// tables intact.
    /// S13: SET / REMOVE / DELETE after a read part are planned on the bound
    /// plan (their ids read through `__cg_write_ids`); a DELETE whose ids
    /// need a CTE (the union of an untyped node's labels) reads them first
    /// and deletes by them; CREATE is still the legacy planner's.
    #[test]
    fn cypher_writes_are_planned_on_the_bound_plan() {
        let (db, captured) = make_capturing_db(build_multi_label_writable_schema());
        let conn = Connection::new(&db).unwrap();
        conn.query("MATCH (a:A) WHERE a.a_id = 'x' SET a.a_id = 'y'")
            .expect("SET");
        conn.query("MATCH (n) DELETE n").expect("untyped DELETE");
        let sqls = captured.lock().unwrap().clone();
        let update = sqls
            .iter()
            .find(|s| s.starts_with("UPDATE"))
            .expect("an UPDATE");
        assert!(update.contains("__cg_write_ids"), "{update}");
        // The untyped DELETE's ids: read (a SELECT with the labels' CTE),
        // then deleted by literal.
        assert!(
            sqls.iter()
                .any(|s| s.starts_with("SELECT __cg_id") && s.contains("WITH")),
            "{sqls:?}"
        );
        assert!(
            sqls.iter()
                .any(|s| s.starts_with("DELETE FROM `test_db`.`a_nodes` WHERE `a_id` IN ('1')")),
            "{sqls:?}"
        );
    }

    #[test]
    fn cypher_untyped_match_delete_fans_out_across_node_tables() {
        let (db, captured) = make_capturing_db(build_multi_label_writable_schema());
        let conn = Connection::new(&db).unwrap();
        conn.query("MATCH (n) DELETE n")
            .expect("untyped DELETE should succeed via Phase 5e fan-out");

        let sqls = captured.lock().unwrap();
        // Three labels in the schema → three DELETEs, each targeting a
        // distinct node table.
        let deletes: Vec<&String> = sqls
            .iter()
            .filter(|s| s.starts_with("DELETE FROM"))
            .collect();
        assert_eq!(
            deletes.len(),
            3,
            "expected one DELETE per node label (3), got {} of {:?}",
            deletes.len(),
            *sqls
        );
        for table in ["`a_nodes`", "`b_nodes`", "`c_nodes`"] {
            assert!(
                deletes.iter().any(|s| s.contains(table)),
                "no DELETE targeting {table}, got: {deletes:?}"
            );
        }

        // Each DELETE is preceded by a `count()` probe so the per-table
        // counter is accurate (Phase 5d) — three probes total here.
        let probes: Vec<&String> = sqls
            .iter()
            .filter(|s| s.starts_with("SELECT count() AS n"))
            .collect();
        assert_eq!(
            probes.len(),
            3,
            "expected one count probe per DELETE, got: {:?}",
            *sqls
        );
    }

    /// Phase 5e: `MATCH (n) SET n.k = 'v'` likewise fans out to one
    /// UPDATE per node table when `n` is bound across multiple labels.
    /// The schema below maps the property `k` to the same column name
    /// on every label so the UPDATE is renderable on each table.
    #[test]
    fn cypher_untyped_match_set_fans_out_across_node_tables() {
        // Custom schema: same property key (`k`) writable on three
        // labels, each with a distinct ID column.
        let yaml = r#"name: test_multi_label_set
graph_schema:
  nodes:
    - label: A
      database: test_db
      table: a_nodes
      node_id: a_id
      property_mappings:
        a_id: a_id
        k: k_col
    - label: B
      database: test_db
      table: b_nodes
      node_id: b_id
      property_mappings:
        b_id: b_id
        k: k_col
    - label: C
      database: test_db
      table: c_nodes
      node_id: c_id
      property_mappings:
        c_id: c_id
        k: k_col
  edges: []
"#;
        let config: GraphSchemaConfig = serde_yaml::from_str(yaml).expect("valid yaml");
        let schema = Arc::new(config.to_graph_schema().expect("valid schema"));
        let (db, captured) = make_capturing_db(schema);
        let conn = Connection::new(&db).unwrap();
        conn.query("MATCH (n) SET n.k = 'v'")
            .expect("untyped SET should succeed via Phase 5e fan-out");

        let sqls = captured.lock().unwrap();
        let updates: Vec<&String> = sqls.iter().filter(|s| s.starts_with("UPDATE")).collect();
        assert_eq!(
            updates.len(),
            3,
            "expected one UPDATE per node label (3), got {} of {:?}",
            updates.len(),
            *sqls
        );
        for table in ["`a_nodes`", "`b_nodes`", "`c_nodes`"] {
            assert!(
                updates.iter().any(|s| s.contains(table)),
                "no UPDATE targeting {table}, got: {updates:?}"
            );
        }
    }

    /// Phase 5d: `OPTIONAL MATCH … DELETE … RETURN` must run the write
    /// pipeline, then re-run the read pipeline and surface the user-visible
    /// row payload plus the side-effect counters via the new
    /// `QueryResult::get_write_counters()` side-channel. The pure-write
    /// 4-column synthetic counter row is *not* used in this path — the
    /// row payload comes from the read pipeline.
    ///
    /// We pin dispatch-shape (side-channel populated, read columns
    /// surfaced, both write and read SQL reach the executor) here. End-
    /// to-end counter accuracy on an empty graph (the actual TCK
    /// `Delete1` [5] expectation of zero side effects) is exercised
    /// against a real chdb session in `clickgraph-tck`.
    #[test]
    fn cypher_delete_with_return_executes_writes_and_runs_read_pipeline() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let result = conn
            .query("OPTIONAL MATCH (a:Person) DELETE a RETURN a")
            .expect("DELETE … RETURN must succeed via Phase 5d write+RETURN path");

        // Side-channel must be populated; the pure-write synthetic row
        // must NOT be the surfaced row payload.
        let counters = result
            .get_write_counters()
            .cloned()
            .expect("write+RETURN must populate get_write_counters()");
        let cols = result.get_column_names().to_vec();
        assert!(
            !cols.iter().any(|c| c == "nodes_created"),
            "write+RETURN columns must come from the read pipeline, \
             not the synthetic counter row; got {:?}",
            cols
        );
        // The four canonical counters must all be present in the side-
        // channel map even when zero, so downstream consumers (e.g. the
        // TCK harness) can read every key without `Option` juggling.
        for key in [
            "nodes_created",
            "properties_set",
            "nodes_deleted",
            "relationships_deleted",
        ] {
            assert!(
                counters.contains_key(key),
                "side-channel must include `{key}`, got: {counters:?}"
            );
        }

        // Both the write (DELETE) and the re-run read pipeline (SELECT)
        // must reach the executor; the count-probe (`SELECT count() AS n`)
        // also runs alongside the DELETE per Phase 5d's accurate-counters
        // pass.
        let sqls = captured.lock().unwrap();
        assert!(
            sqls.iter().any(|s| s.starts_with("DELETE FROM")),
            "write+RETURN must emit a DELETE statement, got: {:?}",
            *sqls
        );
        assert!(
            sqls.iter().any(|s| s.starts_with("SELECT count() AS n")),
            "write+RETURN must probe the count for accurate counters, got: {:?}",
            *sqls
        );
        assert!(
            sqls.iter()
                .any(|s| s.to_uppercase().contains("SELECT")
                    && !s.starts_with("SELECT count() AS n")),
            "write+RETURN must run the read pipeline (non-probe SELECT), got: {:?}",
            *sqls
        );
    }

    /// `CREATE … RETURN` likewise must enter the write pipeline. Phase 5d
    /// supports DELETE/SET/REMOVE + RETURN via re-running the read pipeline,
    /// but CREATE + RETURN remains rejected up-front because the alias
    /// bound by CREATE has no MATCH-able identity for the read pipeline to
    /// reference; rejecting before any execution keeps the database
    /// unchanged on failure rather than leaving a partial INSERT.
    #[test]
    fn cypher_create_with_return_rejected_before_insert() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        let err = conn
            .query("CREATE (a:Person {person_id: 'p3'}) RETURN a")
            .expect_err("CREATE … RETURN must surface a write-pipeline error");
        let msg = err.to_string();
        assert!(
            msg.to_lowercase().contains("not supported") && msg.to_lowercase().contains("create"),
            "expected write-pipeline rejection naming CREATE, got: {}",
            msg
        );
        // No INSERT must have been emitted: rejection happens before exec.
        let sqls = captured.lock().unwrap();
        assert!(
            !sqls.iter().any(|s| s.to_uppercase().contains("INSERT")),
            "CREATE … RETURN rejection must not emit any INSERT, got: {:?}",
            *sqls
        );
    }

    /// What the write planner does not plan is an error naming it (and
    /// what to use instead), before anything runs: the legacy write
    /// planner is gone (P-4c S14b).
    #[test]
    fn unplanned_writes_are_not_supported() {
        let (db, captured) = make_capturing_db(build_writable_test_schema());
        let conn = Connection::new(&db).unwrap();
        for (q, message) in [
            (
                "CREATE (a:Person {person_id: 'p3'}) RETURN a",
                "Not supported: RETURN after a CREATE (run the CREATE, then MATCH … RETURN)",
            ),
            (
                "MATCH (a:Person), (b:Person) CREATE (a)-[:KNOWS]->(b)",
                "Not supported: CREATE of a relationship (use `Connection::create_edge`)",
            ),
            (
                "MATCH (a:Person)-[r:KNOWS]->(b) DELETE r",
                "Not supported: DELETE of a relationship (use `Connection::delete_edges`)",
            ),
            (
                "CREATE (a:Person {person_id: 'p3'}) WITH a RETURN a.name",
                "Not supported: a reading clause after an updating clause",
            ),
            (
                "MATCH (a:Person) CREATE (c:Person {person_id: size([(a)-->(b) | b])})",
                "Not supported: a CREATE value that reads a pattern",
            ),
        ] {
            let err = conn.query(q).expect_err(q).to_string();
            assert!(err.contains(message), "{q}: {err}");
        }
        let sqls = captured.lock().unwrap();
        assert!(sqls.is_empty(), "nothing runs: {:?}", *sqls);
    }

    /// #1474: a declared-Float whole-number property inside a graph-value
    /// cell converts to `Value::Float64`; flat scalars and declared
    /// Integers are unchanged.
    #[test]
    fn graph_value_cell_coerces_declared_floats() {
        let schema = clickgraph::graph_catalog::config::GraphSchemaConfig::from_yaml_str(
            r#"
name: t
graph_schema:
  nodes:
    - label: Widget
      database: test
      table: widgets
      node_id: id
      property_mappings: {id: id, f: f, n: n}
      property_types: {f: float, n: integer}
"#,
        )
        .expect("parse schema")
        .to_graph_schema()
        .expect("to graph schema");
        let cell = serde_json::json!({
            "elementId": "Widget:1-", "labels": ["Widget"],
            "properties": {"f": 2, "n": 7}
        });
        let Value::Map(node) = graph_value_cell(&schema, cell) else {
            panic!("expected a Map");
        };
        let Value::Map(props) = node
            .iter()
            .find(|(n, _)| n == "properties")
            .map(|(_, v)| v.clone())
            .expect("properties")
        else {
            panic!("expected a properties Map");
        };
        let get = |k: &str| props.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
        assert_eq!(get("f"), Some(Value::Float64(2.0)));
        assert_eq!(get("n"), Some(Value::Int64(7)));
        // A flat scalar cell is unchanged.
        assert_eq!(
            graph_value_cell(&schema, serde_json::json!(2)),
            Value::Int64(2)
        );
    }
}
