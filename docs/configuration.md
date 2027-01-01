# ClickGraph Configuration Guide

ClickGraph provides flexible server configuration through command-line arguments and environment variables, supporting both HTTP REST API and Neo4j Bolt protocol simultaneously.

## Quick Start

```bash
# 1. Start ClickHouse
docker-compose up -d

# 2. Set required environment variables
export CLICKHOUSE_URL="http://localhost:8123"
export CLICKHOUSE_USER="test_user"
export CLICKHOUSE_PASSWORD="test_pass"
# CLICKHOUSE_DATABASE is optional (defaults to "default")

# 3. Run ClickGraph with default settings
cargo run --bin brahmand
```

This starts:
- HTTP API server on `http://0.0.0.0:7475`
- Bolt protocol server on `bolt://0.0.0.0:7687`

## Command-Line Options

### Basic Configuration

```bash
# Default configuration (HTTP:7475, Bolt:7687)
cargo run --bin brahmand

# Show all available options
cargo run --bin brahmand -- --help

# Show version information  
cargo run --bin brahmand -- --version
```

### Port Configuration

```bash
# Custom HTTP port
cargo run --bin brahmand -- --http-port 8081

# Custom Bolt port
cargo run --bin brahmand -- --bolt-port 7688

# Both custom ports
cargo run --bin brahmand -- --http-port 8081 --bolt-port 7688
```

### Host Binding

```bash
# Bind to localhost only (more secure)
cargo run --bin brahmand -- --http-host 127.0.0.1 --bolt-host 127.0.0.1

# Bind to specific interface
cargo run --bin brahmand -- --http-host 192.168.1.100 --bolt-host 192.168.1.100

# Default: bind to all interfaces (0.0.0.0)
cargo run --bin brahmand -- --http-host 0.0.0.0 --bolt-host 0.0.0.0
```

### Protocol Selection

```bash
# Disable Bolt protocol (HTTP only)
cargo run --bin brahmand -- --disable-bolt

# Enable both protocols (default behavior)
cargo run --bin brahmand
```

### Available Options

| Option | Description | Default |
|--------|-------------|---------|
| `--http-host <HOST>` | HTTP server bind address | `0.0.0.0` |
| `--http-port <PORT>` | HTTP server port | `7475` |
| `--bolt-host <HOST>` | Bolt server bind address | `0.0.0.0` |
| `--bolt-port <PORT>` | Bolt server port | `7687` |
| `--disable-bolt` | Disable Bolt protocol server | false (Bolt enabled by default) |
| `--bolt-enabled <BOOL>` | Enable or disable the Bolt server (`--disable-bolt` wins) | `true` |
| `--help` | Show help message | - |
| `--version` | Show version information | - |

## Environment Variables

Every server option except `--disable-bolt` (use `CLICKGRAPH_BOLT_ENABLED=false`), `--daemon` and `--log-level` can also be set by an environment variable, or by a line in a `.env` file in the working directory (read first). A command-line flag beats its variable, and a variable beats the default:

| Variable | Flag | Default |
|----------|------|---------|
| `CLICKGRAPH_HOST` | `--http-host` | `0.0.0.0` |
| `CLICKGRAPH_PORT` | `--http-port` | `7475` |
| `CLICKGRAPH_BOLT_HOST` | `--bolt-host` | `0.0.0.0` |
| `CLICKGRAPH_BOLT_PORT` | `--bolt-port` | `7687` |
| `CLICKGRAPH_BOLT_ENABLED` | `--bolt-enabled <BOOL>` (and `--disable-bolt`, which always wins) | `true` |
| `CLICKGRAPH_TLS_ENABLED` | — (env only) | `false` |
| `CLICKGRAPH_TLS_CERT_FILE` | — | unset |
| `CLICKGRAPH_TLS_KEY_FILE` | — | unset |
| `CLICKGRAPH_TLS_CERT_SECRET` | — | unset |
| `CLICKGRAPH_TLS_KEY_SECRET` | — | unset |
| `CLICKGRAPH_TLS_CLIENT_CA_FILE` | — | unset |
| `CLICKGRAPH_AUDIT_ENABLED` | — (env only) | `false` |
| `CLICKGRAPH_AUDIT_FILE` | — | unset |
| `CLICKGRAPH_AUDIT_INCLUDE_QUERY` | — | `false` |
| `CLICKGRAPH_RBAC_ENABLED` | — (env only) | `false` |
| `CLICKGRAPH_RBAC_HTTP_HEADER_TRUST` | — | `false` |
| `CLICKGRAPH_RBAC_PRINCIPALS` | — | unset |
| `CLICKGRAPH_SCRATCH_DATABASE` | — (env only) | unset (empty = `gds.wcc.stream` off) |
| `CLICKGRAPH_MAX_CTE_DEPTH` | `--max-cte-depth` | `100` |
| `CLICKGRAPH_VALIDATE_SCHEMA` | `--validate-schema` | `false` |
| `CLICKGRAPH_NEO4J_COMPAT_MODE` | `--neo4j-compat-mode` | `false` |
| `CLICKGRAPH_EMBEDDED` | `--embedded` | `false` |
| `CLICKGRAPH_DATABRICKS` | `--databricks` | `false` |
| `CLICKGRAPH_QUERY_TIMEOUT_SECS` | `--query-timeout-secs` | `300` (`0` = no timeout) |
| `CLICKGRAPH_MAX_REQUEST_BODY_BYTES` | `--max-request-body-bytes` | `1048576` |
| `CLICKGRAPH_MAX_CONCURRENT_QUERIES` | `--max-concurrent-queries` | `64` (`0` = unlimited) |

A boolean takes `true/false`, `1/0`, `yes/no` or `on/off`. A value that does not parse, or is empty, stops the start with an error. A boolean flag takes no value, so a variable set to `true` is switched off by unsetting it, not by a flag (`--bolt-enabled false` is the one exception).

**Kubernetes:** a Service named `clickgraph` makes Kubernetes put `CLICKGRAPH_PORT=tcp://<ip>:<port>` in the pods of its namespace. That is not a port, so a `CLICKGRAPH_PORT` or `CLICKGRAPH_BOLT_PORT` of that form is ignored (with a note on stderr); set the variable in the pod spec, or set `enableServiceLinks: false`, to configure the port.

```bash
# ClickHouse connection (required)
export CLICKHOUSE_URL="http://localhost:8123"
export CLICKHOUSE_USER="test_user"
export CLICKHOUSE_PASSWORD="test_pass"
export CLICKHOUSE_DATABASE="brahmand"

# Server configuration (optional)
export CLICKGRAPH_PORT="7475"                 # HTTP port
export CLICKGRAPH_BOLT_PORT="7687"            # Bolt port
export CLICKGRAPH_BOLT_ENABLED="true"         # Enable/disable Bolt

# Schema configuration (required)
export GRAPH_CONFIG_PATH="./schemas/my_schema.yaml"
```

### TLS Termination

Both listeners can serve TLS instead of plaintext (#1560). This is opt-in
and compile-time gated: build with `--features tls`, then set
`CLICKGRAPH_TLS_ENABLED=true`. The ports do not change and there is no
plaintext/TLS coexistence mode — with TLS on, the HTTP port serves
`https://` through the same router and the Bolt port accepts
`bolt+tls://` (Bolt-over-WebSocket inside TLS included); with it off,
nothing changes and the default build compiles no TLS crates. Enabling
TLS on a binary built without the `tls` feature is a startup error.

Certificate and key each come from exactly one source — a `*_FILE` path
read directly, or a `*_SECRET` name resolved through the env secret
provider as `CLICKGRAPH_SECRET_<NAME>`; setting both or neither for an
item is a startup error. `CLICKGRAPH_TLS_CLIENT_CA_FILE` additionally
requires clients to present a valid client certificate (mTLS).

```bash
cargo build --release --features tls
export CLICKGRAPH_TLS_ENABLED="true"
export CLICKGRAPH_TLS_CERT_FILE="/etc/clickgraph/tls-cert.pem"
export CLICKGRAPH_TLS_KEY_FILE="/etc/clickgraph/tls-key.pem"
# optional mTLS:
# export CLICKGRAPH_TLS_CLIENT_CA_FILE="/etc/clickgraph/client-ca.pem"
./target/release/clickgraph --http-port 7475 --bolt-port 7687
# HTTPS on 7475, bolt+tls:// on 7687
```

Each TLS handshake runs in its own task with a 10 s budget, so a silent
or half-open client cannot block the accept loop for everyone else.

The published Docker image is built without the `tls` feature; see
[TLS termination in Docker](docker-deployment.md#4-tls-termination) for
how to build an image with it.

### Audit Logging

Audit logging is opt-in (#1561). Set `CLICKGRAPH_AUDIT_ENABLED=true` to
record one JSON event per HTTP query, schema load/delete/read,
SQL-generation request, Bolt auth attempt and Bolt `RUN` (plus `system`
events for schemas restored at boot). Each event carries a per-sink
monotonic `seq`, timestamp, principal, action, schema, outcome, error
class, duration and peer. Parameter values are never recorded (only
sorted parameter names); query text is included only with
`CLICKGRAPH_AUDIT_INCLUDE_QUERY=true`, and then only in
literals-stripped form.

Events go to the structured log (target `clickgraph::audit`) by default,
or append as JSON-lines to `CLICKGRAPH_AUDIT_FILE` (created `0600`) when
set. A file that cannot be opened at startup is fatal. A failed write
to the audit file after startup is logged (`audit sink write failed`)
and the event is dropped, not retried — the audited operation still
proceeds, and the missing `seq` shows the gap. With
`CLICKGRAPH_AUDIT_ENABLED` unset (the default) no sink is built and no
file is created.

### Role-Based Access Control

RBAC is opt-in (#1562). Set `CLICKGRAPH_RBAC_ENABLED=true` with
`CLICKGRAPH_RBAC_PRINCIPALS=alice=admin,bob=write,carol=read` (roles
`read < write < admin`; an unknown role, a duplicate or empty principal,
or two principals that map to the same Bolt password variable — see
below — is a startup error). With RBAC off (the default) nothing
changes. With it on there is no anonymous-role knob: an unmapped or
absent principal is denied everything except `GET /health` and `GET /ready`.

| Operation | Required role |
|---|---|
| `GET /health`, `GET /ready` | anyone (including anonymous) |
| Read queries, `POST /query/sql`, `GET /schemas`, `GET /schemas/{name}`, `POST /schemas/draft` | `read` |
| Write queries, `COPY … TO`, `apoc.export.*.query()` (both transports) | `write` |
| `POST /schemas/introspect`, `POST /schemas/discover-prompt`, `POST /schemas/load`, `DELETE /schemas/{name}`, `GET /metrics`, `GET /stats`, `GET /stats/queries` | `admin` |

Introspection and discovery are admin-only because they enumerate any
database the service user can see (with sample rows), not only graph
schemas. Denials are returned before execution — HTTP
`403 {"error":"forbidden","reason":"principal '<id>' may not <action>"}`,
Bolt `Neo.ClientError.Security.Forbidden` — and are written to the audit
log first when audit is on. With RBAC on, a client-presented ClickHouse
`role` is ignored (never passed to the executor) and recorded in audit
events as `attempted_ch_role`.

**HTTP identity and the trust warning.** The HTTP principal is the
gateway-asserted `X-ClickGraph-Principal` header; the role is always
resolved server-side from the principals map, never taken from the
client. The header is honoured **only** when
`CLICKGRAPH_RBAC_HTTP_HEADER_TRUST=true` is also set. Without it (the
default) the header is ignored entirely: every HTTP caller is
`anonymous`, so only `GET /health` and `GET /ready` are reachable over HTTP —
startup does not error either way. **Set the trust variable only behind a
gateway/proxy that strips any client-supplied header and sets its own,
or on a trusted network:** v1 has no HTTP credential verification, so
anyone who can reach the port could otherwise name any principal,
admin included. A request carrying more than one
`X-ClickGraph-Principal` header is refused with `400` before any handler
runs (only when RBAC and trust are both on).

**Bolt passwords.** Bolt identity is the authenticated username. With
RBAC on, Bolt auth is forced on with no default user, and each mapped
principal's password is provisioned from
`CLICKGRAPH_BOLT_PASSWORD_<NAME>` — the principal name upper-cased with
every non-alphanumeric character replaced by `_` (`alice` →
`CLICKGRAPH_BOLT_PASSWORD_ALICE`) — into the one shared authenticator; a
mapped principal without a resolvable password is a startup error
naming the principal (never the value). Two principals that munge to
the same variable (`bob`/`BOB`, `a-b`/`a_b`) would share a password, so
that combination is a startup error naming the collision.

### Schema Persistence Across Replicas (Load Balancer Pattern)

Runtime schema registrations (`POST /schemas/load`) can persist in a shared
ClickHouse registry table (`CLICKGRAPH_SCHEMA_PERSISTENCE=clickhouse`,
replayed at boot). Behind a load balancer with N stateless replicas sharing
that one store, boot replay alone is not enough: a schema loaded through
replica A would be invisible on replica B until B restarts. Enable periodic
refresh on **every** replica:

```bash
export CLICKGRAPH_SCHEMA_PERSISTENCE=clickhouse
export CLICKGRAPH_SCHEMA_REFRESH_SECS=60   # 0 (default) = off
```

Each interval, a replica re-reads the registry (bounded by the existing
replay budgets: 500 rows / 64 MiB — that full re-read is the cost of this
mode, roughly one bounded read per replica per interval) and converges:

- a stored row whose `registered_at_ms` stamp is newer than the stamp this
  replica has applied for that name is loaded (last-writer-wins by stamp);
- a name this replica applied that a **complete** re-read no longer
  contains was deleted on another replica and is removed locally (a
  truncated fetch never deletes anything — absence only counts when the
  fetch saw the whole table);
- a live registration made on *this* replica wins over older or equal
  stored stamps and is never clobbered by a refresh.

Boot replay still runs first, before the listener binds or in the background
(`CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND=true`); refresh waits until it is done.
Config-file schemas (`GRAPH_CONFIG_PATH`) always win: refresh neither
overwrites nor removes them.

A registry with more rows than `CLICKGRAPH_SCHEMA_REPLAY_MAX_ROWS` (default
500) or `CLICKGRAPH_SCHEMA_REPLAY_MAX_BYTES` does not converge: the newest rows
are the ones left out, and nothing is removed. Each refresh then logs a WARN;
raise the budget.

Residuals to know: stamps are wall-clock-derived (`registered_at_ms` from
the writing replica's clock). A refresh moves a replica's next stamp past
every stamp it has seen, so an overwrite wins over a row it has already read
even if the other replica's clock is ahead. Two replicas writing the same name
within one interval are still ordered by their clocks, so keep those
NTP-synced; a same-millisecond rewrite can lose to the copy already applied. Deletions propagate by absence in a complete re-read, so there are
no tombstone rows to clean up in the store; the only retained markers are
tiny per-process entries for names deleted locally (one per distinct name,
dropped when the name is later re-applied). Schemas registered locally with
persistence off or with a failed store write are not tracked and are not
removed by another replica's delete.

### Schema Bundles (`cg schema export` / `import`) and `GET /capabilities`

`cg schema export <file>` writes every schema registered on a server to
one JSON bundle (`{format_version: 1, schemas: [{name, config}]}`,
sorted by name; hard caps: 1000 schemas and 16 MiB — past them the
export/import fails loudly, never truncated). `cg schema import
<file>` validates the bundle and POSTs each schema to `/schemas/load`
sequentially, reporting ok/fail per schema and exiting non-zero if any
failed. The bundle holds schema **text only** — backing up the graph
data stays ClickHouse's job (the tables the schemas point at). A schema's
`source:` can hold credentials, so a new bundle file is readable by its
owner only (0600).

```bash
cg --server http://localhost:7475 schema export bundle.json
cg --server http://localhost:7475 schema import bundle.json
```

Server URL, by precedence: `--server` flag / `CG_SERVER` env /
`[server] url` in `~/.config/cg/config.toml`.

**Principal header (RBAC servers).** Export reads full schema configs
and import loads schemas — both are admin actions when RBAC is on, so
`cg` presents a principal: `--principal <name>` / `CG_PRINCIPAL` env /
`[server] principal` in the config file, sent as the
`X-ClickGraph-Principal` header on every request. Without it the
server answers 403 (anonymous has no role). The header is only
honoured when the server's HTTP header trust is on
(`CLICKGRAPH_RBAC_HTTP_HEADER_TRUST=true`, see the RBAC section
above) — behind a gateway that strips client-supplied headers.

**`config_content` gating.** `GET /schemas/{name}` returns only a
summary (counts and label/type names) by default — at every tier.
The full config text comes back only when asked (`?config=true`) and,
under RBAC, only to the **admin** tier (`schema_config_read`):
schema YAML can embed source credentials (e.g. an
`s3(…, 'KEY', 'SECRET')` table function), so a read-tier caller never
sees it, asked or not (403). With RBAC off any local caller may ask
(trusted single-tenant mode). `cg schema export` always asks
explicitly. The text is the live parsed config re-serialized to YAML;
comments and formatting of the original POST are not retained.

**The `default` schema.** In a server's schema list, `default` is an
alias of the config-file schema, not an independent registration.
Export therefore **skips `default`** (a note is printed), and import
**refuses** a bundle containing it — importing it would replace the
target server's default schema, silently retargeting every
unqualified query. Pass `--include-default` to either command to
bundle/import it deliberately.

**`--dry-run` (import).** Posts nothing and never calls the server.
It parses every schema locally with the same full
`GraphSchemaConfig` parse + validation + build `cg schema validate`
runs (no ClickHouse), and the `default` policy. Any failure is
reported per schema (name + error) and exits non-zero; garbage YAML
cannot pass as "valid".

**`persisted: false` (import).** With
`CLICKGRAPH_SCHEMA_PERSISTENCE=clickhouse`, a load answer carries
`persisted: true|false`. Import surfaces it per schema
(`ok 'x' (persisted: true)`) and treats `persisted: false` — loaded in
memory but **not stored**, so it would vanish on restart — as a
failure: shown, counted, and the command exits non-zero after
attempting every schema.

**Boot-replay interplay.** With background boot replay
(`CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND=true`, see “Schema Persistence”
above), `GET /schemas` carries `"schema_restore": "in_progress"`
while stored schemas are still being restored (and `/health` /
`/ready` report the phase). `cg schema export` checks that field and
**aborts without writing a file** — the list is partial mid-restore.
Server-side, `GET /schemas/{name}?config=true` during a restore
answers 503 (`Retry-After: 5`) for the same reason. Wait for
`GET /ready` to answer 200, then export.

**`GET /capabilities`** reports what this build/process supports,
derived live at request time (read tier under RBAC; public when RBAC
is off): `version`, HTTP/Bolt endpoints, `limits`, `features`, and

- `dialects`: `{"compiled": [...], "active": "<name>"}` — the dialects
  compiled into the binary (build features) beside the **active**
  server dialect this process renders queries with (the
  `--databricks` serve flag / process default);
- `procedures`: every callable procedure as `{name, source}` —
  `source` is where it is served from: `registry` (the procedure
  registry), `sql` (SQL-routed: `db.index.vector.queryNodes`,
  `db.index.fulltext.queryNodes`, `apoc.export.{csv,json,parquet}.query`,
  `apoc.path.subgraphNodes`), or `host_segment` (the `gds.*`
  project/drop/dijkstra procedures that run in-process). Entries carry
  names only — the registry has no argument metadata, so there are no
  signatures.

## Schema Configuration

### Single Schema (Traditional)

Load one graph schema from a YAML file:

```bash
export GRAPH_CONFIG_PATH="./schemas/examples/social_network.yaml"
cargo run --bin clickgraph
```

### Multi-Schema Configuration (NEW in v0.6.1)

Load multiple independent graph schemas from a single YAML file:

```yaml
# schemas/multi_schema.yaml
default_schema: social_benchmark
schemas:
  - name: social_benchmark
    graph_schema:
      nodes:
        - label: User
          database: brahmand
          table: users_bench
          node_id: user_id
          property_mappings:
            user_id: user_id
            name: full_name
      edges:
        - type: FOLLOWS
          database: brahmand
          table: user_follows_bench
          from_id: follower_id
          to_id: followed_id
          from_node: User
          to_node: User

  - name: ldbc_snb
    graph_schema:
      nodes:
        - label: Person
          database: ldbc
          table: person
          node_id: personId
          property_mappings:
            personId: personId
            firstName: firstName
      edges:
        - type: KNOWS
          database: ldbc
          table: person_knows_person
          from_id: person1Id
          to_id: person2Id
          from_node: Person
          to_node: Person
```

**Usage**:
```bash
export GRAPH_CONFIG_PATH="./schemas/multi_schema.yaml"
cargo run --bin clickgraph

# Verify schemas loaded
curl -s http://localhost:7475/schemas | jq '.schemas[] | "\(.name): \(.node_count) nodes, \(.relationship_count) edges"'

# Output:
# social_benchmark: 4 nodes, 6 edges
# ldbc_snb: 8 nodes, 16 edges
# default: 4 nodes, 6 edges  (alias for default_schema)
```

**Selecting Schema in Queries**:
```cypher
# Use specific schema
USE social_benchmark
MATCH (u:User)-[:FOLLOWS]->(f:User)
RETURN u.name, f.name

# Switch to different schema
USE ldbc_snb
MATCH (p:Person)-[:KNOWS]->(friend:Person)
RETURN p.firstName, friend.firstName

# Use default schema (no USE clause needed)
MATCH (u:User) RETURN count(u)
```

**Benefits**:
- ✅ **Isolation**: Each schema maintains independent node/edge definitions
- ✅ **Flexibility**: Switch between schemas using `USE <schema_name>`
- ✅ **Simplified Testing**: Load all test schemas from one file
- ✅ **Backward Compatible**: Single-schema YAML files still work

## LLM Schema Discovery Configuration

The `clickgraph-client` `:discover` command uses an LLM to automatically generate graph schema YAML from ClickHouse table metadata.

Two API formats are supported:
- **Anthropic** (default) — Claude API
- **OpenAI-compatible** — works with OpenAI, Ollama, vLLM, LiteLLM, Together, Groq, and any OpenAI-compatible endpoint

### Anthropic (Default)

```bash
export ANTHROPIC_API_KEY="sk-ant-api03-..."

# Optional overrides
export CLICKGRAPH_LLM_MODEL="claude-sonnet-4-20250514"    # default
export CLICKGRAPH_LLM_MAX_TOKENS=8192                      # default
```

### OpenAI-Compatible

```bash
export CLICKGRAPH_LLM_PROVIDER="openai"
export OPENAI_API_KEY="sk-..."

# Optional overrides
export CLICKGRAPH_LLM_MODEL="gpt-4o"                                      # default for openai
export CLICKGRAPH_LLM_API_URL="https://api.openai.com/v1/chat/completions" # default for openai
export CLICKGRAPH_LLM_MAX_TOKENS=8192                                      # default
```

### Local Models (Ollama, vLLM, LiteLLM)

```bash
export CLICKGRAPH_LLM_PROVIDER="openai"
export OPENAI_API_KEY="not-needed"                         # required but ignored by local servers
export CLICKGRAPH_LLM_API_URL="http://localhost:11434/v1/chat/completions"  # Ollama
export CLICKGRAPH_LLM_MODEL="llama3.1:70b"
```

### Variable Reference

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `CLICKGRAPH_LLM_PROVIDER` | No | `anthropic` | `anthropic` or `openai`. Controls API format, auth headers, and request/response shape |
| `ANTHROPIC_API_KEY` | Yes (if provider=anthropic) | — | Anthropic API key. Get one at [console.anthropic.com](https://console.anthropic.com/) |
| `OPENAI_API_KEY` | Yes (if provider=openai) | — | OpenAI or compatible API key. Falls back to `ANTHROPIC_API_KEY` if not set |
| `CLICKGRAPH_LLM_MODEL` | No | `claude-sonnet-4-20250514` (anthropic) / `gpt-4o` (openai) | Model ID passed to the API |
| `CLICKGRAPH_LLM_API_URL` | No | Provider-specific | API endpoint URL. Override for proxy, gateway, or local models |
| `CLICKGRAPH_LLM_MAX_TOKENS` | No | `8192` | Maximum tokens in the LLM response. Increase if schemas are truncated |

### Usage

```bash
# Start the client (server must be running)
clickgraph-client --url http://localhost:7475

# Run LLM-powered discovery
clickgraph-client :) :discover mydb

# Output: Generated YAML with nodes, edges, property mappings
# Prompts to save to file and/or load into server
```

### Without an API Key

If `ANTHROPIC_API_KEY` is not set, `:discover` falls back to `:introspect` which displays raw table metadata (columns, types, PKs, sample rows). You can then:
- Write the YAML manually based on the metadata
- Use the `:design` wizard for guided schema creation

### Proxy / Gateway Setup

To route LLM calls through a corporate proxy or API gateway:

```bash
# Route through a local proxy
export CLICKGRAPH_LLM_API_URL="http://localhost:4000/v1/messages"

# Route through AWS Bedrock (requires compatible endpoint)
export CLICKGRAPH_LLM_API_URL="https://bedrock-runtime.us-east-1.amazonaws.com/..."
```

### Cost Estimation

Schema discovery is a one-time operation per database. Typical costs:

| Database Size | Prompt Tokens | Response Tokens | Estimated Cost (Sonnet) |
|--------------|---------------|-----------------|------------------------|
| 5-10 tables | ~2,000 | ~1,000 | ~$0.01 |
| 20-30 tables | ~6,000 | ~3,000 | ~$0.03 |
| 50+ tables | ~15,000 (batched) | ~8,000 | ~$0.08 |

## Protocol Support

### HTTP API
- **Port**: 7475 (default)
- **Endpoint**: `POST /query`
- **Format**: JSON with Cypher queries
- **Usage**: REST API clients, web applications

### Bolt Protocol
- **Port**: 7687 (default)
- **Protocol**: Neo4j Bolt v4.4 compatible
- **Usage**: Neo4j drivers, database tools
- **Features**: Authentication, transactions, streaming

## Production Deployment Examples

### Development Setup
```bash
# Local development with both protocols
export CLICKHOUSE_URL="http://localhost:8123"
export CLICKHOUSE_USER="test_user"
export CLICKHOUSE_PASSWORD="test_pass" 
export CLICKHOUSE_DATABASE="brahmand"

cargo run --bin brahmand
```

### Secure Production Setup
```bash
# Bind to localhost only, custom ports
cargo run --bin brahmand -- \
  --http-host 127.0.0.1 --http-port 8081 \
  --bolt-host 127.0.0.1 --bolt-port 7688
```

### HTTP-Only Deployment
```bash
# Disable Bolt for REST-API only deployments
cargo run --bin brahmand -- --http-port 9090 --disable-bolt
```

### Container Deployment
```bash
# Bind to all interfaces for container deployments
cargo run --bin brahmand -- \
  --http-host 0.0.0.0 --http-port 7475 \
  --bolt-host 0.0.0.0 --bolt-port 7687
```

## Client Connections

### HTTP REST API

Connect to the HTTP API using standard HTTP clients:

```bash
# curl example
curl -X POST http://localhost:7475/query \
  -H "Content-Type: application/json" \
  -d '{"query": "MATCH (n) RETURN n LIMIT 10"}'
```

```python
# Python requests example
import requests

response = requests.post('http://localhost:7475/query', 
                        json={'query': 'MATCH (n) RETURN n LIMIT 10'})
result = response.json()
```

### Neo4j Bolt Protocol

Connect using any Neo4j driver:

```python
# Python neo4j driver
from neo4j import GraphDatabase

driver = GraphDatabase.driver("bolt://localhost:7687")
with driver.session() as session:
    result = session.run("MATCH (n) RETURN n LIMIT 10")
    for record in result:
        print(record)
```

```javascript
// Node.js neo4j-driver
const neo4j = require('neo4j-driver');

const driver = neo4j.driver('bolt://localhost:7687');
const session = driver.session();

session.run('MATCH (n) RETURN n LIMIT 10')
  .then(result => {
    result.records.forEach(record => console.log(record));
  });
```

```java
// Java Neo4j driver
Driver driver = GraphDatabase.driver("bolt://localhost:7687");
Session session = driver.session();

Result result = session.run("MATCH (n) RETURN n LIMIT 10");
while (result.hasNext()) {
    Record record = result.next();
    System.out.println(record);
}
```

### Neo4j Browser & Tools

ClickGraph is compatible with:
- **Neo4j Browser**: Connect to `bolt://localhost:7687`
- **Neo4j Desktop**: Add as remote database
- **Cypher Shell**: `cypher-shell -a bolt://localhost:7687`
- **Third-party tools**: Any tool supporting Neo4j Bolt protocol

## Monitoring & Health Checks

### Server Status
When ClickGraph starts successfully, you'll see:
```
ClickGraph v0.0.1 (fork of Brahmand)

Starting HTTP server on 0.0.0.0:7475
Starting Bolt server on 0.0.0.0:7687
Successfully bound Bolt listener to 0.0.0.0:7687
Brahmand server is running
  HTTP API: http://0.0.0.0:7475
  Bolt Protocol: bolt://0.0.0.0:7687
Bolt server loop starting, listening for connections...
```

### Health Check Endpoints
```bash
# Basic connectivity test
curl http://localhost:7475/query -X POST \
  -H "Content-Type: application/json" \
  -d '{"query": "RETURN 1 as health_check"}'
```

### Troubleshooting

**Connection refused errors:**
- Verify ClickHouse is running and accessible
- Check firewall settings for ports 7475/7687
- Ensure proper host binding (0.0.0.0 vs 127.0.0.1)

**ClickHouse connection issues:**
- Verify environment variables are set correctly
- Test ClickHouse connectivity: `curl http://localhost:8123`
- Check ClickHouse user permissions

**Port conflicts:**
- Use custom ports: `--http-port 8081 --bolt-port 7688`
- Check for other services using default ports


