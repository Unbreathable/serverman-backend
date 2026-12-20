#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <server-name> [backend-url]" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVER_NAME="$1"
BACKEND_URL="${2:-${BACKEND_URL:-https://kukiage.chikyuu.liphium.dev}}"
BACKEND_URL="${BACKEND_URL%/}"

session_token=$("$SCRIPT_DIR/get-session.sh" "$BACKEND_URL")

echo "Creating server '$SERVER_NAME'..." >&2
server_resp=$(curl -sS -w "\n%{http_code}" -X POST "$BACKEND_URL/servers" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $session_token" \
  -d "$(jq -n --arg name "$SERVER_NAME" '{name: $name}')")
server_code=$(tail -n1 <<< "$server_resp")
server_body=$(sed '$d' <<< "$server_resp")

if [[ "$server_code" != "200" && "$server_code" != "201" ]]; then
  echo "Create server failed ($server_code): $server_body" >&2
  exit 1
fi

jq . <<< "$server_body"
