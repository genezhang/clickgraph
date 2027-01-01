#!/usr/bin/env bash
# E2E: background boot replay (CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND=true).
#
# Brings up its own ClickHouse (docker compose, ports 18301/18302),
# seeds clickgraph_schema_registry directly with N rows, builds the
# server on the host, and starts it with persistence + background replay
# on. Asserts, while the restore is running: /health answers 200 with a
# `schema_restore` field, /ready answers 503 with restored/total counts,
# and an unknown schema answers 503 + Retry-After instead of 404 (checked
# on GET /schemas and on POST /query/sql). After
# the restore: /ready 200, /health schema_restore=complete, the unknown
# schema is a plain 404, and a seeded schema loads.
#
# Cleanup (trap): server killed, compose stack down, temp files removed.
# Overrides: CLICKGRAPH_BIN, BOOT_REPLAY_CH_HTTP_PORT (18301),
# BOOT_REPLAY_CH_NATIVE_PORT (18302), BOOT_REPLAY_SERVER_PORT (18475),
# BOOT_REPLAY_ROWS (200).

set -u

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CH_HTTP_PORT="${BOOT_REPLAY_CH_HTTP_PORT:-18301}"
CH_NATIVE_PORT="${BOOT_REPLAY_CH_NATIVE_PORT:-18302}"
SERVER_PORT="${BOOT_REPLAY_SERVER_PORT:-18475}"
ROWS="${BOOT_REPLAY_ROWS:-200}"
CH_URL="http://127.0.0.1:${CH_HTTP_PORT}"
CH_USER="test_user"
CH_PASS="test_pass"
CH_DB="brahmand"
SERVER_URL="http://127.0.0.1:${SERVER_PORT}"
PROJECT="clickgraph-boot-replay-e2e"
BIN="${CLICKGRAPH_BIN:-$ROOT/target/debug/clickgraph}"

TMPDIR_E2E="$(mktemp -d)"
SERVER_PID=""
COMPOSE_FILE="$TMPDIR_E2E/compose.yaml"
SERVER_LOG="$TMPDIR_E2E/server.log"
SEED_SQL="$TMPDIR_E2E/seed.sql"

fail() {
    echo "FAIL: $*" >&2
    if [ -f "$SERVER_LOG" ]; then
        echo "--- server log (tail) ---" >&2
        tail -40 "$SERVER_LOG" >&2
    fi
    exit 1
}

cleanup() {
    if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
        kill "$SERVER_PID" 2>/dev/null
        sleep 1
        kill -9 "$SERVER_PID" 2>/dev/null
    fi
    docker compose -p "$PROJECT" -f "$COMPOSE_FILE" down -v >/dev/null 2>&1
    rm -rf "$TMPDIR_E2E"
}
trap cleanup EXIT

json_field() {
    # $1 = json text, $2 = field path component (top level only)
    python3 -c '
import json, sys
try:
    data = json.loads(sys.argv[1])
    value = data.get(sys.argv[2], "<missing>")
    print(value if not isinstance(value, (dict, list)) else json.dumps(value))
except Exception:
    print("<unparsable>")
' "$1" "$2"
}

ch_query() {
    # $1 = SQL text (single statement, via stdin file or string)
    curl -sS --fail-with-body \
        "${CH_URL}/?user=${CH_USER}&password=${CH_PASS}&database=${CH_DB}" \
        --data-binary "$1" >/dev/null
}

echo "=== boot replay e2e: rows=$ROWS ch=$CH_URL server=$SERVER_URL"

# --- ClickHouse up -------------------------------------------------------
cat > "$COMPOSE_FILE" <<YAML
services:
  clickhouse:
    image: clickhouse/clickhouse-server:25.8.12
    container_name: clickgraph-boot-replay-ch
    ports:
      - "${CH_HTTP_PORT}:8123"
      - "${CH_NATIVE_PORT}:9000"
    environment:
      CLICKHOUSE_DB: ${CH_DB}
      CLICKHOUSE_USER: ${CH_USER}
      CLICKHOUSE_PASSWORD: ${CH_PASS}
YAML

# A leaked container from an aborted run must not answer our probes.
docker rm -f clickgraph-boot-replay-ch >/dev/null 2>&1 || true

docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d \
    || fail "docker compose up failed"

deadline=$(( $(date +%s) + 120 ))
until curl -sS -o /dev/null "${CH_URL}/ping" 2>/dev/null; do
    [ "$(date +%s)" -lt "$deadline" ] || fail "ClickHouse did not come up"
    sleep 1
done
echo "clickhouse is up"

# --- Seed the registry table directly ------------------------------------
# Node table the persisted schemas point at (the load path's live
# discovery read needs it to exist — same setup as the schema
# persistence e2e).
ch_query "CREATE TABLE IF NOT EXISTS e2e_dummy_table (id UInt32, title String) ENGINE = Memory" \
    || fail "dummy table create failed"

cat > "$COMPOSE_FILE.seed.py" <<'PY'
import sys

rows = int(sys.argv[1])
nodes_per_row = 25

def esc(text):
    return text.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n")

def payload(i):
    lines = [f"name: bootreplay_{i:03d}", "graph_schema:", "  nodes:"]
    for j in range(nodes_per_row):
        lines += [
            f"    - label: Doc{j}",
            "      database: brahmand",
            "      table: e2e_dummy_table",
            "      node_id: id",
            "      property_mappings:",
            "        id: id",
        ]
    lines.append("  edges: []")
    return "\n".join(lines) + "\n"

out = [
    "CREATE TABLE IF NOT EXISTS clickgraph_schema_registry ("
    "name String, source LowCardinality(String), format LowCardinality(String), "
    "payload String, registry_version UInt16, registered_at_ms UInt64, "
    "payload_len UInt64 MATERIALIZED length(payload)"
    ") ENGINE = ReplacingMergeTree(registered_at_ms) ORDER BY name"
]
for i in range(rows):
    out.append(
        "INSERT INTO clickgraph_schema_registry "
        "(name, source, format, payload, registry_version, registered_at_ms) VALUES ("
        f"'bootreplay_{i:03d}', 'api-load', 'yaml', '{esc(payload(i))}', "
        f"1, {1700000000000 + i * 1000})"
    )
sys.stdout.write(";\n".join(out) + ";\n")
PY
python3 "$COMPOSE_FILE.seed.py" "$ROWS" > "$SEED_SQL" \
    || fail "seed generation failed"

while IFS= read -r stmt; do
    [ -n "$stmt" ] || continue
    ch_query "$stmt" || fail "seed statement failed"
done < "$SEED_SQL"
echo "seeded $ROWS registry rows"

# --- Build + start the server --------------------------------------------
if [ -z "${CLICKGRAPH_BIN:-}" ]; then
    (cd "$ROOT" && cargo build --quiet) || fail "cargo build failed"
fi
[ -x "$BIN" ] || fail "server binary not found at $BIN"

# Refuse to probe someone else's server on our port.
if curl -sS -o /dev/null --max-time 2 "${SERVER_URL}/health" 2>/dev/null; then
    fail "port ${SERVER_PORT} already serves /health — pick BOOT_REPLAY_SERVER_PORT"
fi

CLICKHOUSE_URL="$CH_URL" \
CLICKHOUSE_USER="$CH_USER" \
CLICKHOUSE_PASSWORD="$CH_PASS" \
CLICKHOUSE_DATABASE="$CH_DB" \
CLICKGRAPH_SCHEMA_PERSISTENCE=clickhouse \
CLICKGRAPH_SCHEMA_REPLAY_BACKGROUND=true \
RUST_LOG=info \
"$BIN" --http-port "$SERVER_PORT" --disable-bolt >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!
echo "server pid $SERVER_PID (log: $SERVER_LOG)"

# /health must answer (200 + schema_restore field) while replay runs.
deadline=$(( $(date +%s) + 60 ))
health_body=""
while [ "$(date +%s)" -lt "$deadline" ]; do
    kill -0 "$SERVER_PID" 2>/dev/null || fail "server exited early"
    health_body="$(curl -sS --max-time 3 "${SERVER_URL}/health" 2>/dev/null)" && break
    sleep 0.2
done
[ -n "$health_body" ] || fail "/health never answered"
phase="$(json_field "$health_body" schema_restore)"
[ "$phase" != "<missing>" ] && [ "$phase" != "<unparsable>" ] \
    || fail "/health lacks schema_restore field: $health_body"
echo "health during/after boot: schema_restore=$phase"

# --- Poll /ready: must observe the restoring state, then ready -----------
saw_restoring=0
saw_503=0
saw_sql_503=0
deadline=$(( $(date +%s) + 120 ))
while true; do
    kill -0 "$SERVER_PID" 2>/dev/null || fail "server exited during replay poll"
    ready_status="$(curl -sS -o "$TMPDIR_E2E/ready.json" -w '%{http_code}' --max-time 3 "${SERVER_URL}/ready" 2>/dev/null)" || ready_status=""
    if [ "$ready_status" = "200" ]; then
        break
    fi
    if [ "$ready_status" = "503" ]; then
        saw_restoring=1
        ready_body="$(cat "$TMPDIR_E2E/ready.json")"
        restored_n="$(json_field "$ready_body" restored)"
        total_n="$(json_field "$ready_body" total)"
        case "$restored_n" in ''|*[!0-9]*) : ;; *)
            [ "$total_n" = "$ROWS" ] \
                || fail "/ready total=$total_n, want $ROWS (body: $ready_body)"
            ;;
        esac
        # Unknown schema while restoring: 503 + Retry-After, not 404.
        unknown_headers="$(curl -sS -i --max-time 3 "${SERVER_URL}/schemas/bootreplay_unknown" 2>/dev/null)" || unknown_headers=""
        unknown_status="$(printf '%s' "$unknown_headers" | head -1 | awk '{print $2}')"
        if [ "$unknown_status" = "503" ] \
            && printf '%s' "$unknown_headers" | grep -qi '^retry-after: 5'; then
            saw_503=1
        fi
        # POST /query/sql for an unknown schema while restoring: the same
        # 503 + Retry-After, in the SqlGenerationError shape.
        sql_headers="$(curl -sS -i --max-time 3 -X POST "${SERVER_URL}/query/sql" \
            -H 'content-type: application/json' \
            -d '{"query":"MATCH (n) RETURN n","target_database":"clickhouse","schema_name":"bootreplay_unknown"}' 2>/dev/null)" || sql_headers=""
        sql_status="$(printf '%s' "$sql_headers" | head -1 | awk '{print $2}')"
        if [ "$sql_status" = "503" ] \
            && printf '%s' "$sql_headers" | grep -qi '^retry-after: 5' \
            && printf '%s' "$sql_headers" | grep -q 'schema restore in progress'; then
            saw_sql_503=1
        fi
    fi
    [ "$(date +%s)" -lt "$deadline" ] || fail "/ready never became 200 (last: $ready_status)"
    sleep 0.05
done
echo "ready=200 (saw_restoring=$saw_restoring saw_unknown_503=$saw_503 saw_sql_503=$saw_sql_503)"

[ "$saw_restoring" = 1 ] || fail "never observed /ready 503 while restoring"
[ "$saw_503" = 1 ] || fail "never observed 503+Retry-After for an unknown schema during restore"
[ "$saw_sql_503" = 1 ] || fail "never observed 503+Retry-After for POST /query/sql during restore"

# --- Steady state ---------------------------------------------------------
health_body="$(curl -sS --max-time 3 "${SERVER_URL}/health")" \
    || fail "/health failed after replay"
phase="$(json_field "$health_body" schema_restore)"
[ "$phase" = "complete" ] \
    || fail "/health schema_restore=$phase after ready, want complete: $health_body"

unknown_status="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 3 "${SERVER_URL}/schemas/bootreplay_unknown")"
[ "$unknown_status" = "404" ] \
    || fail "unknown schema after restore: $unknown_status, want 404"

seeded_status="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 "${SERVER_URL}/schemas/bootreplay_000")"
[ "$seeded_status" = "200" ] \
    || fail "seeded schema bootreplay_000 after restore: $seeded_status, want 200"

echo "PASS: background boot replay e2e (health field, /ready transition, unknown-schema 503 -> 404, seeded schema restored)"
