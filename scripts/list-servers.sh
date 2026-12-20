#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BACKEND_URL="${1:-${BACKEND_URL:-https://kukiage.chikyuu.liphium.dev}}"
BACKEND_URL="${BACKEND_URL%/}"

session_token=$("$SCRIPT_DIR/get-session.sh" "$BACKEND_URL")

resp=$(curl -sS -w "\n%{http_code}" -X GET "$BACKEND_URL/servers" \
  -H "Authorization: Bearer $session_token")
code=$(tail -n1 <<< "$resp")
body=$(sed '$d' <<< "$resp")

if [[ "$code" != "200" ]]; then
  echo "List servers failed ($code): $body" >&2
  exit 1
fi

jq . <<< "$body"
