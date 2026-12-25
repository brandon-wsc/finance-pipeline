#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"

usage() {
  cat <<'EOF' >&2
Usage:
  harness.sh launch  --run-id <id>
  harness.sh doctor  --run-id <id>
  harness.sh cleanup --run-id <id>
EOF
  exit 2
}

if [[ $# -lt 1 ]]; then
  usage
fi

CMD="$1"
shift

RUN_ID=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --run-id)
      [[ $# -ge 2 ]] || usage
      RUN_ID="$2"
      shift 2
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage
      ;;
  esac
done

if [[ -z "$RUN_ID" ]]; then
  echo "Error: --run-id is required" >&2
  usage
fi

if [[ ! "$RUN_ID" =~ ^[A-Za-z0-9._-]+$ ]]; then
  echo "Error: --run-id must match ^[A-Za-z0-9._-]+$" >&2
  exit 2
fi

SCRATCH_DIR="/tmp/finance-pipeline-verify-${RUN_ID}"
STATE_FILE="${SCRATCH_DIR}/state.env"
EVIDENCE_DIR="/tmp/finance-pipeline-verify-evidence/${RUN_ID}"
CONTAINER_NAME="finance-pipeline-verify-${RUN_ID}"

cmd_launch() {
  if [[ -f "$STATE_FILE" ]]; then
    echo "Error: run '${RUN_ID}' already has state at ${STATE_FILE}. Choose a new --run-id or run cleanup first." >&2
    exit 1
  fi

  mkdir -p "${SCRATCH_DIR}/prefect" "${EVIDENCE_DIR}"

  local container_id=""
  cleanup_on_error() {
    if [[ -n "$container_id" ]]; then
      docker rm -f "$container_id" >/dev/null 2>&1 || true
    fi
    rm -rf "$SCRATCH_DIR"
  }
  trap cleanup_on_error ERR

  container_id="$(docker run -d \
    --name "$CONTAINER_NAME" \
    -e POSTGRES_USER=finance \
    -e POSTGRES_PASSWORD=finance \
    -e POSTGRES_DB=finance_pipeline \
    -p 127.0.0.1::5432 \
    postgres:16)"

  local port_mapping pg_port
  port_mapping="$(docker port "$container_id" 5432/tcp | head -n 1)"
  pg_port="${port_mapping##*:}"
  if [[ -z "$pg_port" ]]; then
    echo "Error: failed to resolve mapped host port for container ${container_id}" >&2
    exit 1
  fi

  local db_url="postgresql://finance:finance@127.0.0.1:${pg_port}/finance_pipeline"
  local prefect_home="${SCRATCH_DIR}/prefect"

  cat >"$STATE_FILE" <<EOF
export RUN_ID="${RUN_ID}"
export CONTAINER_ID="${container_id}"
export CONTAINER_NAME="${CONTAINER_NAME}"
export PG_PORT="${pg_port}"
export DATABASE_URL="${db_url}"
export PREFECT_HOME="${prefect_home}"
export SCRATCH_DIR="${SCRATCH_DIR}"
export EVIDENCE_DIR="${EVIDENCE_DIR}"
EOF

  local ready=0
  for _ in $(seq 1 30); do
    if docker exec "$container_id" pg_isready -U finance -d finance_pipeline >/dev/null 2>&1; then
      if (cd "$REPO_ROOT" && DATABASE_URL="$db_url" uv run python -c \
        "import os, psycopg; c = psycopg.connect(os.environ['DATABASE_URL']); assert c.execute('SELECT 1').fetchone() == (1,); c.close()" \
        >/dev/null 2>&1); then
        ready=1
        break
      fi
    fi
    sleep 1
  done

  if [[ "$ready" -ne 1 ]]; then
    echo "Error: Postgres container ${container_id} did not become SQL-ready within 30s" >&2
    exit 1
  fi

  (
    cd "$REPO_ROOT"
    DATABASE_URL="$db_url" PREFECT_HOME="$prefect_home" uv run tw-seed-links \
      | tee "${EVIDENCE_DIR}/launch-seed.json"
  )

  trap - ERR
  cat <<EOF
Launch ready.
  RUN_ID:       ${RUN_ID}
  CONTAINER_ID: ${container_id}
  DATABASE_URL: ${db_url}
  STATE_FILE:   ${STATE_FILE}
  EVIDENCE_DIR: ${EVIDENCE_DIR}
EOF
}

cmd_doctor() {
  if [[ ! -f "$STATE_FILE" ]]; then
    echo "Doctor FAILED: missing state file ${STATE_FILE}. Run launch first." >&2
    exit 1
  fi

  # shellcheck disable=SC1090
  source "$STATE_FILE"

  local running
  running="$(docker inspect -f '{{.State.Running}}' "$CONTAINER_ID" 2>/dev/null || echo false)"
  if [[ "$running" != "true" ]]; then
    echo "Doctor FAILED: container ${CONTAINER_ID} (${CONTAINER_NAME}) is not running." >&2
    exit 1
  fi

  local db_report
  db_report="$(
    cd "$REPO_ROOT"
    DATABASE_URL="$DATABASE_URL" uv run python - <<'PY'
import json, os
from pathlib import Path
import psycopg

expected_tables = [
    "raw_revenue_snapshots",
    "tw_monthly_revenue",
    "tw_us_entity_links",
    "cross_market_signals",
    "signal_us_links",
    "signal_quarantine",
    "us_daily_bars",
    "us_fundamentals_snapshots",
    "us_sec_filings",
]
seed_count = len(json.loads(Path("data/seeds/tw_us_entity_links.json").read_text(encoding="utf-8")))

with psycopg.connect(os.environ["DATABASE_URL"], options="-c default_transaction_read_only=on") as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT extname FROM pg_extension WHERE extname = 'btree_gist'")
        has_gist = cur.fetchone() is not None
        cur.execute(
            """
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = 'public' AND table_name = ANY(%s)
            """,
            (expected_tables,),
        )
        found_tables = sorted(row[0] for row in cur.fetchall())
        missing_tables = sorted(set(expected_tables) - set(found_tables))
        cur.execute("SELECT COUNT(*) FROM tw_us_entity_links WHERE active = TRUE")
        active_links = int(cur.fetchone()[0])

assert has_gist, "Missing btree_gist extension"
assert not missing_tables, f"Missing tables: {missing_tables}"
assert active_links == seed_count, f"Active links ({active_links}) != seed ({seed_count})"

print(json.dumps({
    "btree_gist": has_gist,
    "tables_verified": len(found_tables),
    "active_entity_links": active_links,
    "seed_count": seed_count,
}))
PY
  )"

  local mcp_report
  mcp_report="$(
    cd "$REPO_ROOT"
    DATABASE_URL="$DATABASE_URL" uv run python "${SCRIPT_DIR}/mcp_call.py" list-tools
  )"

  (
    cd "$REPO_ROOT"
    uv run python - "$db_report" "$mcp_report" "$RUN_ID" "$CONTAINER_ID" "$PG_PORT" "$EVIDENCE_DIR" <<'PY'
import json, sys

db_info = json.loads(sys.argv[1])
mcp_info = json.loads(sys.argv[2])
expected_tools = sorted([
    "list_tracked_universe",
    "get_us_ticker_brief",
    "get_revenue_event_reactions",
    "get_us_price_history",
    "query_cross_market_signals",
])
actual_tools = sorted(mcp_info.get("tools", []))
if actual_tools != expected_tools:
    raise SystemExit(f"Doctor FAILED: MCP tools mismatch. expected={expected_tools} actual={actual_tools}")

print(json.dumps({
    "status": "ok",
    "run_id": sys.argv[3],
    "container_id": sys.argv[4],
    "pg_port": int(sys.argv[5]),
    "evidence_dir": sys.argv[6],
    "db": db_info,
    "mcp_tools": actual_tools,
}, indent=2))
PY
  )
}

cmd_cleanup() {
  if [[ -f "$STATE_FILE" ]]; then
    # shellcheck disable=SC1090
    source "$STATE_FILE"
    if [[ -n "${CONTAINER_ID:-}" ]]; then
      docker rm -f "$CONTAINER_ID" >/dev/null 2>&1 || true
    fi
  fi

  rm -rf "$SCRATCH_DIR"
  echo "Cleanup complete for run '${RUN_ID}'."
  echo "Evidence preserved at: ${EVIDENCE_DIR}"
}

case "$CMD" in
  launch) cmd_launch ;;
  doctor) cmd_doctor ;;
  cleanup) cmd_cleanup ;;
  *) usage ;;
esac
