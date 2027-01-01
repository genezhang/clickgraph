# HTTP REST API Reference

ClickGraph provides a comprehensive HTTP REST API for executing Cypher queries and managing graph schemas.

## Table of Contents
- [Base URL](#base-url)
- [Authentication](#authentication)
- [Query Cache Control](#query-cache-control)
- [Query Execution](#query-execution)
- [Schema Management](#schema-management)
- [Health Check](#health-check)
- [Error Handling](#error-handling)

---

## Base URL

Default server address:
```
http://localhost:7475
```

Configure via environment variables or CLI:
```bash
# Environment
export CLICKGRAPH_HOST="0.0.0.0"
export CLICKGRAPH_PORT="7475"

# CLI
clickgraph --http-host 0.0.0.0 --http-port 7475
```

---

## Authentication

Currently no authentication required for HTTP API. 

> **Production Note**: Use reverse proxy (nginx, Traefik) for authentication, rate limiting, and TLS termination. See [Production Best Practices](Production-Best-Practices.md).

---

## Query Cache Control

ClickGraph implements an LRU cache for SQL query templates, providing **10-100x speedup** for repeated query translations. The cache stores SQL templates with parameter placeholders, enabling fast execution of the same query pattern with different parameter values.

### Cache Behavior

**Default Behavior (LRU):**
- First execution: Query is parsed, planned, and SQL is generated and cached
- Subsequent executions: SQL template retrieved from cache, parameters substituted
- Cache eviction: Least recently used entries removed when cache is full

**Performance Impact:**
- **Cache HIT**: ~1-5ms (template lookup + parameter substitution)
- **Cache MISS**: ~10-100ms (parse + plan + SQL generation)

### Cache Control via CYPHER Prefix

Control caching behavior on a **per-request basis** by prefixing your query with `CYPHER replan=<option>`:

**Syntax:**
```cypher
CYPHER replan=<option> <your-query>
```

**Options:**

| Option | Behavior | Use Case |
|--------|----------|----------|
| `default` | Normal LRU cache behavior | Default (can be omitted) |
| `force` | Bypass cache, regenerate SQL, update cache | Debugging, testing new query translations |
| `skip` | Use the cached SQL; translate when nothing is cached (as Neo4j: "if possible, do not replan") | Prevent re-planning in production |

**Examples:**

```bash
# Force regeneration (bypass cache)
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{"query": "CYPHER replan=force MATCH (u:User) RETURN u.name"}'

# Require cached query (error if not cached)
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{"query": "CYPHER replan=skip MATCH (u:User) RETURN u.name"}'

# Normal cache behavior (default)
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{"query": "CYPHER replan=default MATCH (u:User) RETURN u.name"}'
```

**Python Examples:**

```python
import requests

# Force cache bypass for debugging
response = requests.post('http://localhost:7475/query', json={
    'query': 'CYPHER replan=force MATCH (u:User) WHERE u.age > $age RETURN u.name',
    'parameters': {'age': 25}
})

# Require cached query (production - prevent latency spikes)
response = requests.post('http://localhost:7475/query', json={
    'query': 'CYPHER replan=skip MATCH (u:User) WHERE u.age > $age RETURN u.name',
    'parameters': {'age': 30}
})
```

### Neo4j Compatibility

The `CYPHER replan=<option>` syntax is **compatible with Neo4j**, allowing the same queries to work across both systems. The prelude is read as Neo4j reads it, on every entry point (HTTP `/query` and `/query/sql`, Bolt, the embedded library and `cg`):

- `CYPHER` may carry a version (`CYPHER 5`) and several `name=value` options (`CYPHER 5 runtime=slotted replan=force`). Options other than `replan`, and the version, are accepted and ignored: unlike Neo4j, an unknown option (`CYPHER foo=bar`), version (`CYPHER 4.4`) or value of another option (`runtime=bogus`) is not an error. An invalid `replan` value, or two different ones, is an error, as in Neo4j.
- The prelude ends where the statement starts: `CYPHER replan=force USE social MATCH …` runs on `social`.
- `EXPLAIN` / `PROFILE` may come before or after `CYPHER`. HTTP `/query` and `/query/sql` refuse both (`sql_only: true` returns the SQL a query runs); Bolt answers `EXPLAIN` with an empty plan (Neo4j Browser sends it while you type) and refuses `PROFILE`; the library refuses both.
- The query argument of `apoc.export.*.query` runs on the statement's graph: a `USE` in it naming another graph is an error.

### Configuration

Control cache behavior via environment variables:

```bash
# Enable/disable cache (default: true)
export CLICKGRAPH_QUERY_CACHE_ENABLED=true

# Max cache entries (default: 1000)
export CLICKGRAPH_QUERY_CACHE_MAX_ENTRIES=1000

# Max cache size in MB (default: 100)
export CLICKGRAPH_QUERY_CACHE_MAX_SIZE_MB=100
```

### Cache Key

Cache key includes:
- ✅ Normalized Cypher query (whitespace collapsed)
- ✅ Schema name
- ❌ **NOT** view_parameters (substituted at execution time)
- ❌ **NOT** query parameters (substituted from template)

This allows parameter changes to reuse the same cached SQL template.

---

## Query Execution

### POST /query

Execute a Cypher query against your graph schema.

**Request:**
```http
POST /query HTTP/1.1
Content-Type: application/json

{
  "query": "MATCH (u:User) WHERE u.user_id = $userId RETURN u.name",
  "parameters": {
    "userId": 123
  },
  "schema_name": "social_network",
  "sql_only": false,
  "format": "json"
}
```

**Parameters:**
- `query` (string, required): Cypher query to execute
  - **Query Cache Control**: Prefix query with `CYPHER replan=<option>` to control caching behavior
    - `CYPHER replan=default` - Normal cache behavior (use cache if available, regenerate if needed)
    - `CYPHER replan=force` - Bypass cache, regenerate SQL, update cache (useful for debugging)
    - `CYPHER replan=skip` - Use the cached SQL; translate when nothing is cached
  - Example: `"CYPHER replan=force MATCH (u:User) RETURN u.name"`
  - The `CYPHER` prefix is automatically stripped before query execution
- `parameters` (object, optional): Query parameters for `$param` placeholders
- `schema_name` (string, optional): Schema to use when the query has no `USE` clause (a `USE` takes precedence; without either, the `default` schema)
- `sql_only` (boolean, optional): Return generated SQL without executing (default: false)
- `format` (string, optional): Response format - `json` (default) or `table`
- `view_parameters` (object, optional): Parameters for parameterized views (multi-tenancy)
- `tenant_id` (string, optional): Tenant identifier for multi-tenant deployments
- `role` (string, optional): ClickHouse role for RBAC (requires database-managed users)

**Response (JSON format):**
```json
{
  "results": [
    {"u.name": "Alice"},
    {"u.name": "Bob"}
  ]
}
```

**Response (SQL-only mode):**
```json
{
  "sql": "SELECT full_name AS `u.name` FROM brahmand.users WHERE user_id = 123",
  "cypher": "MATCH (u:User) WHERE u.user_id = $userId RETURN u.name",
  "parameters": {"userId": 123}
}
```

**Response Headers:**
- `X-Cypher-Parse-Time-Ms`: Time to parse Cypher (milliseconds)
- `X-Cypher-Plan-Time-Ms`: Time to create logical plan (milliseconds)
- `X-ClickHouse-Query-Time-Ms`: ClickHouse execution time (milliseconds)
- `X-Total-Time-Ms`: Total request processing time (milliseconds)

**Examples:**

**curl:**
```bash
# Basic query
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{"query": "MATCH (u:User) RETURN u.name LIMIT 10"}'

# With parameters
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "MATCH (u:User) WHERE u.user_id = $id RETURN u",
    "parameters": {"id": 123}
  }'

# With schema selection
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "MATCH (u:User) RETURN count(u)",
    "schema_name": "social_network"
  }'

# SQL-only mode (debugging)
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "MATCH (u:User) WHERE u.age > 25 RETURN u.name",
    "sql_only": true
  }'

# Force cache bypass (regenerate SQL)
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "CYPHER replan=force MATCH (u:User) RETURN u.name"
  }'

# Require cached query (prevent planning latency)
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{
    "query": "CYPHER replan=skip MATCH (u:User) RETURN u.name"
  }'
```

**Python:**
```python
import requests

# Basic query
response = requests.post('http://localhost:7475/query', json={
    'query': 'MATCH (u:User) RETURN u.name LIMIT 10'
})
data = response.json()

# With parameters
response = requests.post('http://localhost:7475/query', json={
    'query': 'MATCH (u:User) WHERE u.user_id = $id RETURN u',
    'parameters': {'id': 123}
})

# Force cache bypass (debugging/testing)
response = requests.post('http://localhost:7475/query', json={
    'query': 'CYPHER replan=force MATCH (u:User) RETURN u.name'
})

# Multi-tenant query
response = requests.post('http://localhost:7475/query', json={
    'query': 'MATCH (u:User) RETURN u.name',
    'view_parameters': {'tenant_id': 'acme_corp'}
})
```

**PowerShell:**
```powershell
# Basic query
Invoke-RestMethod -Method POST -Uri "http://localhost:7475/query" `
  -ContentType "application/json" `
  -Body '{"query":"MATCH (u:User) RETURN u.name LIMIT 10"}'

# With parameters
$body = @{
    query = "MATCH (u:User) WHERE u.user_id = `$id RETURN u"
    parameters = @{id = 123}
} | ConvertTo-Json

Invoke-RestMethod -Method POST -Uri "http://localhost:7475/query" `
  -ContentType "application/json" `
  -Body $body
```

---

### POST /query/sql

**SQL Generation Endpoint** - Translate Cypher to ClickHouse SQL without execution.

This production endpoint returns SQL statements as an array, including role management commands when applicable.

**Request:**
```http
POST /query/sql HTTP/1.1
Content-Type: application/json

{
  "query": "MATCH (u:User)-[:FOLLOWS]->(f:User) WHERE u.name = 'Alice' RETURN f.name",
  "schema_name": "social_network",
  "role": "analyst"
}
```

**Parameters:**
- `query` (string, required): Cypher query to translate
- `schema_name` (string, optional): Schema to use when the query has no `USE` clause (defaults to "default")
- `target_database` (string, optional): Target SQL dialect - "clickhouse" (default) or "postgresql" (future)
- `parameters` (object, optional): Query parameters for `$param` placeholders
- `view_parameters` (object, optional): Parameters for parameterized views
- `role` (string, optional): ClickHouse role for RBAC
- `include_plan` (boolean, optional): Include the result shape (each RETURN item's kind and columns) in response (default: false)

**Response:**
```json
{
  "cypher_query": "MATCH (u:User)-[:FOLLOWS]->(f:User) WHERE u.name = 'Alice' RETURN f.name",
  "target_database": "clickhouse",
  "sql": [
    "SET ROLE analyst",
    "SELECT f.full_name AS \"f.name\" FROM users AS u INNER JOIN follows ON follows.follower_id = u.user_id INNER JOIN users AS f ON f.user_id = follows.followed_id WHERE u.full_name = 'Alice'"
  ],
  "role": "analyst",
  "metadata": {
    "query_type": "read",
    "cache_status": "HIT",
    "parse_time_ms": 0.152,
    "planning_time_ms": 2.341,
    "sql_generation_time_ms": 0.892,
    "total_time_ms": 3.385
  }
}
```

**Key Features:**
- **Array Format**: SQL returned as array of statements to execute in order
- **Role Management**: Includes `SET ROLE` statement when role parameter provided
- **No Execution**: SQL is generated but not executed against ClickHouse
- **Performance Metrics**: Detailed timing breakdown for optimization
- **Cache Status**: Shows if SQL was retrieved from query cache

**Use Cases:**
- **Query Debugging**: Inspect generated SQL before execution
- **External Execution**: Use SQL in other tools or pipelines
- **Performance Analysis**: Understand query planning decisions
- **Integration**: Embed ClickGraph translation in existing workflows

**Examples:**

**curl:**
```bash
# Basic SQL generation
curl -X POST http://localhost:7475/query/sql \
  -H "Content-Type: application/json" \
  -d '{"query": "MATCH (u:User) RETURN u.name LIMIT 10"}'

# With role (includes SET ROLE in array)
curl -X POST http://localhost:7475/query/sql \
  -H "Content-Type: application/json" \
  -d '{
    "query": "MATCH (u:User) WHERE u.age > 25 RETURN u.name",
    "role": "analyst"
  }'

# With logical plan
curl -X POST http://localhost:7475/query/sql \
  -H "Content-Type: application/json" \
  -d '{
    "query": "MATCH (u:User)-[:FOLLOWS*1..3]->(f) RETURN f.name",
    "include_plan": true
  }'
```

**Python:**
```python
import requests

# Generate SQL with role
response = requests.post('http://localhost:7475/query/sql', json={
    'query': 'MATCH (u:User)-[:FOLLOWS]->(f) WHERE u.name = $name RETURN f.name',
    'parameters': {'name': 'Alice'},
    'role': 'analyst'
})

data = response.json()
print(f"SQL Statements: {data['sql']}")
print(f"Generation Time: {data['metadata']['total_time_ms']}ms")

# Execute SQL externally (without SET ROLE)
from clickhouse_driver import Client
ch_client = Client(host='localhost')
for stmt in data['sql']:
    if not stmt.startswith('SET ROLE'):
        result = ch_client.execute(stmt)
```

**PowerShell:**
```powershell
# Generate SQL
$response = Invoke-RestMethod -Method POST -Uri "http://localhost:7475/query/sql" `
  -ContentType "application/json" `
  -Body '{"query":"MATCH (u:User) RETURN u.name LIMIT 10"}'

$response.sql
```

> **Note**: The older `/query?sql_only=true` endpoint returns SQL as a single string in `generated_sql` field. The `/query/sql` endpoint is preferred as it returns an array and includes role management statements.

---

## Schema Management

### GET /schemas

List all available graph schemas.

**Request:**
```http
GET /schemas HTTP/1.1
```

**Response:**
```json
{
  "schemas": [
    {
      "name": "default",
      "node_count": 3,
      "relationship_count": 2
    },
    {
      "name": "social_network",
      "node_count": 5,
      "relationship_count": 4
    }
  ]
}
```

**Example:**
```bash
curl http://localhost:7475/schemas
```

### GET /schemas/{name}

Get detailed information about a specific schema.

**Request:**
```http
GET /schemas/social_network HTTP/1.1
```

**Response:**
```json
{
  "schema_name": "social_network",
  "node_types": 3,
  "relationship_types": 2,
  "nodes": ["User", "Post", "Comment"],
  "relationships": ["FOLLOWS", "AUTHORED"]
}
```

**Example:**
```bash
curl http://localhost:7475/schemas/social_network
```

### POST /schemas/load

Load a new graph schema from YAML content at runtime.

**Request:**
```http
POST /schemas/load HTTP/1.1
Content-Type: application/json

{
  "schema_name": "ecommerce",
  "config_content": "name: ecommerce\ngraph_schema:\n  nodes: ...",
  "validate_schema": true
}
```

**Parameters:**
- `schema_name` (string, required): Name to register the schema under
- `config_content` (string, required): Full YAML schema configuration as string
- `validate_schema` (boolean, optional): Validate tables/columns exist in ClickHouse (default: false)
- `role` (string, optional, only with persistence on): ClickHouse role the registry write runs as
  (see *Persistence*, Privileges); omitted or empty keeps the server's own user

The names `load`, `draft`, `introspect` and `discover-prompt` are reserved (routes of their own):
registering one answers `400`. So does a name or role the registry cannot record safely, with a
message naming the problem — an empty name, a control or invisible formatting character (line and
paragraph separators, zero-width space, bidirectional overrides; joiners and directional marks are fine) in a name or role, a name over
512 bytes or a role over 256 (the check runs before any lock, memory work or store contact;
an empty `role` string is exactly "no role", not an error).

**Response:**
```json
{
  "message": "Schema 'ecommerce' loaded successfully",
  "schema_name": "ecommerce"
}
```

When schema persistence is enabled (see *Persistence* below), the response gains an additive
`persisted` field stating whether the registration actually reached the store — the schema is
live either way:

```json
{
  "message": "Schema 'ecommerce' loaded successfully",
  "schema_name": "ecommerce",
  "persisted": true
}
```

With persistence off (the default) the field is absent and the response is byte-identical to
servers without the feature.

**Features:**
- ✅ Runtime schema registration without server restart
- ✅ Auto-discovery support: `auto_discover_columns: true` in YAML
- ✅ Immediate availability for queries
- ✅ Multiple schemas can coexist
- ✅ Validates tables/columns if requested
- ✅ Optional restart persistence (see *Persistence*)

### DELETE /schemas/{name}

Delete a runtime-registered schema: removes it from memory and (when persistence is enabled)
its stored row, so the next boot does not resurrect it.

```http
DELETE /schemas/ecommerce HTTP/1.1
```

**Response:** `{"message": "Schema 'ecommerce' deleted", "schema_name": "ecommerce"}` (plus
`persisted: true/false` when persistence is on). Unknown names answer `404` with
`{"error": "..."}`.

Notes:
- A schema declared in the config file (`GRAPH_CONFIG_PATH`) can be deleted in memory, but
  unless the file is edited it comes back on the next boot: the config file re-registers it.
  Its stored row, if one exists (a runtime registration persisted before the name moved
  into the config, or a POST that re-registered it), is deleted as well.
- Deleting is cache-safe: query-cache entries for the name are invalidated the same way the
  load path does.
- **Store-only rows are deletable**: a row that failed boot replay exists in the store but was
  never loaded into memory — `DELETE` on that name still 200s, deletes the stored row, and
  reports `"persisted": true, "store_only": true` (no in-memory entry ever existed for the name
  this boot). This is the remedy boot replay's WARN advertises. A name with neither a memory
  entry nor a stored row keeps the pre-feature `404`. A store-only delete whose store call fails
  answers `500` with a fixed message; the ClickHouse error's own text (it carries the server's
  user, database, grants and version) is WARNed in the server log and never returned in the body.
- With persistence on, `POST /schemas/load` and `DELETE /schemas/{name}` run one at a time: one
  gate covers the in-memory change and the store change, so concurrent calls on a name never leave
  memory and the store disagreeing. While the store hangs, queued calls each wait their own 10 s
  store bound; a ClickHouse call that hangs inside a load itself (column discovery) holds the gate
  until it returns or the request times out (`--query-timeout-secs`, default 300 s). With
  persistence off there is no gate at all: loads and deletes behave as before the feature.
- A client that disconnects (or a request that times out) after the schema changed in memory does
  not abandon the store write: it runs to completion on its own (within its 10 s bound), still
  holding the gate, so a slow store does not end up disagreeing with memory behind the client's
  back. If the store never answers, the registration stays memory-only and the server log says so.
- A store call that reaches its 10 s bound is abandoned by the server, not cancelled in
  ClickHouse: the response says `"persisted": false`, but the statement may still run afterwards.
  A `DELETE` that timed out can therefore remove a row that was re-registered in between; check
  `persisted` and repeat the call if it matters.
- `?role=<role>` (optional, persistence on) runs the store delete as that ClickHouse role, as the
  `role` of `POST /schemas/load` does.
- If the store delete fails, the schema is still removed from memory and the response is `200`
  with `"persisted": false`; the stored row remains and comes back at the next boot. Repeating
  the `DELETE` removes it as a store-only row.

### Persistence

Runtime registrations normally live only in memory: a restart (deploy, crash, upgrade) loses
every `/schemas/load` registration. (DDL-created tables are not part of this registry; they
keep the pre-existing legacy `graph_catalog`-table recovery.) Enabled persistence stores them
in ClickHouse — the same system that serves the queries — as source
rows that are replayed at boot:

```bash
CLICKGRAPH_SCHEMA_PERSISTENCE=clickhouse
```

| Value | Behavior |
|-------|----------|
| `off` (default) | No writes anywhere; restarts lose runtime registrations; responses keep the exact pre-feature shape. |
| `clickhouse` | Registrations land in a `clickgraph_schema_registry` table in the configured database and are replayed at boot. |

Semantics (Kafka Connect's `config.storage.topic` pattern, applied on ClickHouse):
- **The config file wins**: a name defined via `GRAPH_CONFIG_PATH` shadows any persisted
  registration of the same name at boot (the store is a runtime ledger, never a shadow of
  declared intent).
- **Privileges**: the store writes as the ClickHouse user the server runs as or, when a request
  carries `role`, as that role (the resolution `/query` uses). It needs `SELECT`, `INSERT` and
  `ALTER DELETE` on `clickgraph_schema_registry`, and `CREATE TABLE` only where the server
  creates the table: the table is prepared once per process (a `CREATE TABLE IF NOT EXISTS`
  attempt, then a read probe), so a table a DBA created works without that grant. For a read-only
  default user, create a role (`CREATE ROLE schema_writer`; grant it `SELECT, INSERT, ALTER
  DELETE` on the table; `GRANT schema_writer TO <user>`) and send `"role": "schema_writer"` with
  `POST /schemas/load` or `?role=schema_writer` with `DELETE`; boot replay only reads. The role
  scopes privileges; it does not authenticate the caller. A server that must stay read-only keeps
  persistence `off`.
- **Rows that can never restore**: a registration whose YAML alone is larger than
  `CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES` is stored but answers `"restorable": false` with a
  `restorable_reason`. A row past the row cap or the cumulative byte budget is reported only by
  the boot WARN.
- **Registration first, durability best-effort**: a store failure never fails a registration —
  the response reports `persisted: false` instead. The same degradation covers a registry whose
  cheap high-water seed (`SELECT max(registered_at_ms)`) cannot be read: that seed keeps every
  stamp above the table's high-water mark (a row stamped below it would lose the boot's
  last-write-wins collapse to a stale row), so its failure stops the write, and the next
  operation retries the whole table preparation. This is also all replay's timeout failure looks
  like from outside: a promotion/deploy that kills the existing server loses nothing; a degraded
  store only breaks restart-survival, announced in the logs.
- **Bounded store calls**: writes run under a fixed 10 s bound per statement; the boot replay's
  reads run under a separate fixed 60 s bound (they are the one workload the server must finish
  before serving, and the one that legitimately scans the most). Neither hangs past its bound —
  a wedged ClickHouse degrades along the paths above.
- **Bounded boot replay**: the fetch itself caps at `CLICKGRAPH_SCHEMA_REPLAY_MAX_ROWS` rows
  (default 500) and a cumulative payload of `CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES` (default
  64 MiB), enforced in the read (a first query reads metadata and byte lengths only; payloads are then
  fetched for the rows that fit, and ClickHouse reads whole parts for that, so the server's peak
  memory is a small multiple of the byte budget, about 3×, not the budget itself), restored
  oldest first; rows left out are counted exactly in a WARN naming
  both knobs.
- **Background boot replay** (`CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND=true`, default off): the server
  listens first and restores the schemas afterwards, for installations with so many schemas that a
  liveness probe gives up before the boot is done. While it runs, `GET /ready` answers 503,
  `GET /health` answers 200 with `"schema_restore": "in_progress"`, `GET /schemas` carries the same
  field because its list is not complete yet, and a `/query` or `/schemas/{name}` request for a
  schema that is not there yet answers 503 with `Retry-After`. A schema registered or deleted in
  the meantime keeps that state. Bolt and `POST /query/sql` still answer "schema not found", so
  point the readiness probe at `/ready` to keep traffic away until the restore is done.
- **Source gate**: the write path only stamps `api-load`; a stored row whose `source` is
  anything else (a hand-edit, another tool) is never restored and never guessed at — skipped
  with a per-name warning, counted in the boot summary. The version check runs first: a row
  that is simultaneously future-versioned and foreign-sourced is skipped as future-versioned.
- **Version gate**: rows written by a *newer* ClickGraph's registry format are skipped with a
  warning at boot instead of guessing at their shape (old servers survive upgrades that
  returned to them).
- **Name gate**: a stored row whose name the endpoints above would refuse (empty, control or
  invisible characters, over 512 bytes) can only be hand-written; it is skipped with a warning
  that gives the `ALTER TABLE clickgraph_schema_registry DELETE WHERE name = …` that removes it,
  and counted in the boot summary.
- **Clusters**: with `CLICKHOUSE_CLUSTER` set, create the registry table yourself as a replicated
  table on every node before enabling persistence. The server creates a plain table on one node
  only, and writes that pass a `role` go through the pool that round-robins over the nodes, so
  they could reach a node without the table (or a local copy replay never reads).
- **Restart restore goes through the same load path** as a live registration (same alias and
  cache semantics).
- **Several servers on one registry table**: each reads the table at boot only, unless
  `CLICKGRAPH_SCHEMA_REFRESH_SECS` is set on all of them; then a schema registered or deleted on
  one reaches the others within that interval. See
  [Schema Persistence Across Replicas](../configuration.md#schema-persistence-across-replicas-load-balancer-pattern).

**Examples:**

**Load from file (bash):**
```bash
# Read YAML file and send as string
curl -X POST http://localhost:7475/schemas/load \
  -H "Content-Type: application/json" \
  -d "$(jq -Rs '{schema_name: "ecommerce", config_content: ., validate_schema: true}' schemas/ecommerce.yaml)"
```

**Load from file (PowerShell):**
```powershell
$yamlContent = Get-Content "schemas\ecommerce.yaml" -Raw
$body = @{
    schema_name = "ecommerce"
    config_content = $yamlContent
    validate_schema = $true
} | ConvertTo-Json

Invoke-RestMethod -Method POST -Uri "http://localhost:7475/schemas/load" `
  -ContentType "application/json" `
  -Body $body
```

**Python:**
```python
import requests

# Load schema from file
with open('schemas/ecommerce.yaml', 'r') as f:
    yaml_content = f.read()

response = requests.post('http://localhost:7475/schemas/load', json={
    'schema_name': 'ecommerce',
    'config_content': yaml_content,
    'validate_schema': True
})

print(response.json())
```

---

## Schema Discovery

### POST /schemas/introspect

Introspect a ClickHouse database to get table metadata (columns, types, PKs, sample data).

```http
POST /schemas/introspect HTTP/1.1
Content-Type: application/json

{
  "database": "mydb"
}
```

**Response:**
```json
{
  "database": "mydb",
  "tables": [
    {
      "name": "users",
      "columns": [
        {"name": "id", "type": "UInt64", "is_primary_key": true, "is_in_order_by": true},
        {"name": "name", "type": "String", "is_primary_key": false, "is_in_order_by": false}
      ],
      "row_count": 1000,
      "sample": [{"id": 1, "name": "Alice"}]
    }
  ],
  "suggestions": [],
  "next_step": "Review tables and columns..."
}
```

### POST /schemas/discover-prompt

Generate LLM prompt(s) from database metadata for schema discovery. Used by the `clickgraph-client` `:discover` command.

```http
POST /schemas/discover-prompt HTTP/1.1
Content-Type: application/json

{
  "database": "mydb"
}
```

**Response:**
```json
{
  "database": "mydb",
  "total_tables": 7,
  "prompts": [
    {
      "system_prompt": "You are a database schema analyst...",
      "user_prompt": "## ClickHouse Tables...",
      "table_count": 7,
      "estimated_tokens": 2500
    }
  ]
}
```

For large schemas (40+ tables), multiple prompts are returned for batched LLM calls.

See [Schema Discovery](Schema-Discovery.md) for the full workflow.

### POST /schemas/draft

Generate a YAML schema draft from manual hints (used by the `:design` wizard).

```http
POST /schemas/draft HTTP/1.1
Content-Type: application/json

{
  "database": "mydb",
  "schema_name": "mydb",
  "nodes": [{"table": "users", "label": "User", "node_id": "user_id"}],
  "edges": [],
  "fk_edges": [],
  "options": {"auto_discover_columns": true}
}
```

---

## Health Check

### GET /health

Simple health check endpoint for monitoring and load balancers.

**Request:**
```http
GET /health HTTP/1.1
```

**Response:**
```
HTTP/1.1 200 OK
Content-Type: text/plain

service    status  version
-------    ------  -------
clickgraph healthy 0.5.0
```

**Example:**
```bash
curl http://localhost:7475/health
```

### GET /ready

Whether the server should get traffic. `/health` only says that the process is alive.

| Answer | Meaning |
|--------|---------|
| `200 {"status": "ready", "clickhouse": "ok"}` | ready |
| `503 {"status": "unavailable", "clickhouse": "error"}` | ClickHouse did not answer `SELECT 1` within a second |
| `503 {"status": "restoring", "clickhouse": "ok", "restored": 24, "total": 250}` | a background boot replay is still running (`CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND=true`, see [Persistence](#persistence)) |

On Databricks and in embedded mode nothing is pinged, and there is no `clickhouse` field: a probe
would keep the warehouse running, or wait behind a running embedded query.

When ClickHouse is down, every server that uses it is unready at the same time.

In Kubernetes, use `/health` for the liveness probe and `/ready` for the readiness probe.

---

## Observability / Stats

Aggregate metrics, a Prometheus scrape target, and a slow-query log. Cover both
the HTTP and Bolt query paths. Enabled by default
(`CLICKGRAPH_METRICS_ENABLED=true`); when disabled these endpoints return `404`.

### GET /metrics

Prometheus exposition format (`Content-Type: text/plain; version=0.0.4`) — point
a Prometheus scraper here. Exposes query counters (`clickgraph_queries_total`,
`..._by_type_total{type=…}`, `..._errors_total{class=…}`), in-flight gauge,
per-phase latency histograms (`clickgraph_query_duration_seconds_bucket{phase=…,
le=…}` for `total`/`parse`/`plan`/`render`/`sqlgen`/`exec`), result-row and
ClickHouse byte counters, plus cache and connection-pool gauges. Labels are
bounded (never raw query text, role, or tenant).

```bash
curl http://localhost:7475/metrics
```

### GET /stats

JSON snapshot for humans/dashboards: uptime, version, query counters by type and
error class, latency percentiles (p50/p95/p99 + mean) per phase, cache
hit-rate, connection-pool stats (`null` in embedded/Databricks modes), and
ClickHouse transfer bytes. When OTLP query tracing is configured
(`CLICKGRAPH_OTLP_ENDPOINT`, the metrics section below), the snapshot also
carries an `otlp` block with `sent`/`failed`/`dropped` export counters so
tracing health is observable without waiting for a log line; when tracing is
not configured the field is absent entirely (not `null`).

```bash
curl http://localhost:7475/stats | jq
```

### GET /stats/queries

Slow-query ring buffer for ad-hoc performance debugging.

| Param | Default | Meaning |
|-------|---------|---------|
| `recent`  | 20 | Most recent queries, newest first |
| `slowest` | 20 | Top-N by total time |

Each record carries `timestamp_ms`, `query_type`, `total_ms`, `exec_ms`,
`result_rows`, `outcome` (`ok` or an error class), and — only when
`CLICKGRAPH_METRICS_QUERY_PREVIEW=true` — a truncated `query_preview`.

```bash
curl "http://localhost:7475/stats/queries?recent=10&slowest=10" | jq
```

### OTLP query spans (opt-in)

Every Bolt query and every HTTP `/query` request that is translated or fails
emits one OTLP/HTTP trace span named `cypher.query` (resource
`service.name=clickgraph`; successful procedure calls, `SHOW DATABASES` and
`COPY TO` on HTTP are not traced). Attributes: `db.system`,
`cypher.query.type`, `cypher.outcome`, `cypher.schema`, `cypher.sql_queries`,
`cypher.result_rows`, `cypher.phase.*_s` timings, and `cypher.query.text` only
when enabled below. Configuration:

| Var | Default | Purpose |
|-----|---------|---------|
| `CLICKGRAPH_OTLP_ENDPOINT` | (unset) | Base URL of an OTLP/HTTP collector; traces POST to `{endpoint}/v1/traces`. Unset = no spans at all |
| `CLICKGRAPH_OTLP_INCLUDE_QUERY` | `false` | Put the literals-stripped, sanitized Cypher text in the span (writes and comments gone; values never included unmasked) |
| `CLICKGRAPH_OTLP_HEADERS` | (empty) | Static `key=value` headers for the exports, OTEL comma-separated form (e.g. `Authorization=Basic <basic64>`); values are percent-decoded per OTEL, marked sensitive, and malformed entries are warned about by position only |

Vendors mount the OTLP path wherever they like, so set `CLICKGRAPH_OTLP_ENDPOINT` to the base that makes `{endpoint}/v1/traces` the real URL — e.g. Langfuse 4.x serves OTLP at `http://<langfuse>/api/public/otel/v1/traces`, so its endpoint value is `http://<langfuse>/api/public/otel`.

| Var | Default | Purpose |
|-----|---------|---------|
| `CLICKGRAPH_METRICS_ENABLED` | `true` | Enable the endpoints + recording |
| `CLICKGRAPH_SLOW_QUERY_CAPACITY` | `128` | Ring buffer size (≤10000) |
| `CLICKGRAPH_SLOW_QUERY_THRESHOLD_MS` | `0` | Only ring queries ≥ this many ms (0 = all) |
| `CLICKGRAPH_METRICS_QUERY_PREVIEW` | `false` | Retain truncated query text in the ring (JSON only) |
| `CLICKGRAPH_METRICS_CH_SUMMARY` | `false` | Capture true `X-ClickHouse-Summary` stats (remote mode; opt-in). Accepts `true/false`, `1/0`, `yes/no`, `on/off` |

---

## Error Handling

### Query Timeout

With `--query-timeout-secs` set (default 300, `0` = no timeout), a request that runs longer
answers `408 Request Timeout`. ClickGraph also sends ClickHouse `KILL QUERY` for that
request's `query_id`, so the ClickHouse query stops instead of continuing in the
background. Every read query carries a `query_id` and, when the timeout is set,
`max_execution_time`; a query that finishes normally, or that ClickHouse itself
rejected, sends no KILL, while a transport failure still tries one (the query may
be running). The limit applies to Bolt too: Bolt had no timeout before, and a Bolt
client now sees ClickHouse's `TIMEOUT_EXCEEDED` error
(`Neo.DatabaseError.Statement.ExecutionFailed`) rather than HTTP 408. `0` turns
both off. The KILL targets the cluster node that received the query when
`CLICKHOUSE_CLUSTER` discovers the cluster; with a single load-balancer URL it
goes to the balancer and may reach a different replica.

### Error Response Format

All errors return JSON with an `error` field:

```json
{
  "error": "Error message describing what went wrong"
}
```

### HTTP Status Codes

| Code | Meaning | Example |
|------|---------|---------|
| 200 | Success | Query executed successfully |
| 400 | Bad Request | Invalid Cypher syntax |
| 404 | Not Found | Schema not found |
| 500 | Internal Error | ClickHouse connection failed |

### Common Errors

**Invalid Cypher:**
```json
{
  "error": "Failed to parse Cypher query: Syntax error near 'RETURN'"
}
```

**Schema Not Found:**
```json
{
  "error": "Schema 'unknown_schema' not found"
}
```

**ClickHouse Error:**
```json
{
  "error": "Clickhouse Error: bad response: {\"exception\": \"Code: 47. DB::Exception: Table doesn't exist\"}"
}
```

**Property Not Found:**
```json
{
  "error": "Property 'invalid_prop' not found in node schema 'User'"
}
```

---

## Advanced Features

### Multi-Schema Queries

Use `USE` clause or `schema_name` parameter:

```cypher
-- USE clause (highest priority)
USE social_network;
MATCH (u:User) RETURN u.name;

-- Schema parameter (alternative)
```

```bash
curl -X POST http://localhost:7475/query \
  -d '{"query": "MATCH (u:User) RETURN u.name", "schema_name": "social_network"}'
```

### Parameterized Queries

Prevent SQL injection and enable query plan caching:

```cypher
MATCH (u:User) WHERE u.email = $email AND u.age > $minAge
RETURN u.name, u.country
```

```bash
curl -X POST http://localhost:7475/query \
  -d '{
    "query": "MATCH (u:User) WHERE u.email = $email AND u.age > $minAge RETURN u.name",
    "parameters": {"email": "alice@example.com", "minAge": 25}
  }'
```

### Multi-Tenancy

Use view parameters for tenant isolation:

```bash
curl -X POST http://localhost:7475/query \
  -d '{
    "query": "MATCH (u:User) RETURN u.name",
    "view_parameters": {"tenant_id": "acme_corp"}
  }'
```

See [Multi-Tenancy & RBAC](Multi-Tenancy-RBAC.md) for details.

### RBAC with SET ROLE

Use ClickHouse's RBAC system:

```bash
curl -X POST http://localhost:7475/query \
  -d '{
    "query": "MATCH (u:User) RETURN u.name",
    "role": "analyst_role"
  }'
```

Requires database-managed users with granted roles. See [Multi-Tenancy & RBAC](Multi-Tenancy-RBAC.md).

---

## Performance Tips

1. **Use Parameters**: Enables query plan caching
   ```cypher
   WHERE u.id = $id  # Good - cached plan
   WHERE u.id = 123  # Bad - new plan each time
   ```

2. **Enable Query Cache**: Set environment variables
   ```bash
   export QUERY_CACHE_ENABLED=true
   export QUERY_CACHE_MAX_ENTRIES=1000
   ```

3. **Check Performance Headers**: Monitor timing
   ```bash
   curl -i http://localhost:7475/query -d '{"query":"..."}'
   # Check X-Total-Time-Ms header
   ```

4. **Use SQL-only Mode**: Debug query generation
   ```bash
   curl http://localhost:7475/query -d '{"query":"...", "sql_only": true}'
   ```

See [Performance & Query Optimization](Performance-Query-Optimization.md) for more details.

---

## Neo4j Bolt Protocol

✅ **Status**: Fully functional - Bolt Protocol 5.8 complete with all E2E tests passing

**Connection Details**:
- Protocol: Bolt v5.8 (backward compatible with 4.4, 5.0-5.7)
- Default Port: 7687
- URI: `bolt://localhost:7687`
- Authentication: NONE, BASIC (username/password)

**Features**:
- ✅ Complete query execution pipeline
- ✅ Multi-database support via session parameter
- ✅ Parameterized queries
- ✅ Result streaming (RECORD messages)
- ✅ Error handling (FAILURE responses)
- ✅ Compatible with Neo4j drivers, cypher-shell, Neo4j Browser

**Production Ready**: Both HTTP and Bolt APIs are fully functional. Choose based on your integration needs.

**Example (Working):**
```python
from neo4j import GraphDatabase

driver = GraphDatabase.driver("bolt://localhost:7687")
with driver.session(database="social_network") as session:
    result = session.run("MATCH (u:User) RETURN u.name LIMIT 10")
    for record in result:
        print(record["u.name"])
driver.close()
```

**Use with cypher-shell** (server started with `--neo4j-compat-mode`):
```bash
cypher-shell -a bolt://localhost:7687 -d social_network
> MATCH (u:User) RETURN u.name LIMIT 5;
```

See [Architecture Internals](Architecture-Internals.md) for Bolt protocol implementation details.

---

## See Also

- [Quick Start Guide](Quick-Start-Guide.md) - Get started quickly
- [Schema Configuration](Schema-Configuration-Advanced.md) - Configure your graph schemas
- [Multi-Tenancy & RBAC](Multi-Tenancy-RBAC.md) - Tenant isolation and access control
- [Performance Optimization](Performance-Query-Optimization.md) - Query optimization tips
- [Troubleshooting](Troubleshooting-Guide.md) - Common issues and solutions
- **[Complete API Documentation](../api.md)** - Technical reference with Bolt protocol details
