#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${CSI_ENV_FILE:-${SCRIPT_DIR}/.env}"
API_URL="${CSI_AUTOMATION_URL:-http://127.0.0.1:8085}/api/modules/exec"

if [ -f "$ENV_FILE" ]; then
  set -a
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  set +a
fi

TOKEN="${CSI_MODULE_EXEC_TOKEN:-${MODULE_EXEC_API_TOKEN:-}}"
if [ -z "$TOKEN" ]; then
  echo "ERROR: CSI_MODULE_EXEC_TOKEN not set" >&2
  exit 1
fi

if [ "$#" -lt 3 ]; then
  echo "Usage: $0 <module_id> <department> '<json_data_object>'" >&2
  exit 1
fi

MODULE_ID="$1"
DEPARTMENT="$2"
DATA_JSON="$3"

PAYLOAD=$(printf '{"module_id":%s,"department":%s,"data":%s}' \
  "$(printf '%s' "$MODULE_ID" | python3 -c 'import sys,json; print(json.dumps(sys.stdin.read()))')" \
  "$(printf '%s' "$DEPARTMENT" | python3 -c 'import sys,json; print(json.dumps(sys.stdin.read()))')" \
  "$DATA_JSON")

curl -fsS -X POST "$API_URL" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: ${TOKEN}" \
  -d "$PAYLOAD"
echo ""
