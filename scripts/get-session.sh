#!/usr/bin/env bash
set -euo pipefail

BACKEND_URL="${1:-${BACKEND_URL:-https://kukiage.chikyuu.liphium.dev}}"
BACKEND_URL="${BACKEND_URL%/}"

if [[ -n "${NRC_ACCOUNTS_FILE:-}" ]]; then
  ACCOUNTS_FILE="$NRC_ACCOUNTS_FILE"
elif [[ "$(uname -s)" == "Darwin" ]]; then
  ACCOUNTS_FILE="$HOME/Library/Application Support/gg.norisk.NoRiskClientV3/accounts.json"
else
  ACCOUNTS_FILE="$HOME/.local/share/noriskclientv3/accounts.json"
fi

if [[ ! -f "$ACCOUNTS_FILE" ]]; then
  echo "NoRisk Client accounts file not found: $ACCOUNTS_FILE" >&2
  exit 1
fi

# Pick active account, or fall back to the first one
account_json=$(jq -e '(.accounts[] | select(.active == true)) // .accounts[0]' "$ACCOUNTS_FILE")
raw_uuid=$(jq -r '.id' <<< "$account_json")
username=$(jq -r '.username' <<< "$account_json")
access_token=$(jq -r '.access_token' <<< "$account_json")

if [[ -z "$raw_uuid" || "$raw_uuid" == "null" || -z "$username" || "$username" == "null" || -z "$access_token" || "$access_token" == "null" ]]; then
  echo "Active NoRisk Client account is missing id, username, or access_token." >&2
  exit 1
fi

uuid_nodash="${raw_uuid//-/}"
uuid_dashed="${uuid_nodash:0:8}-${uuid_nodash:8:4}-${uuid_nodash:12:4}-${uuid_nodash:16:4}-${uuid_nodash:20:12}"

echo "Logging in as $username ($uuid_dashed) to $BACKEND_URL..." >&2

# 1. Request auth challenge
challenge_resp=$(curl -sS -w "\n%{http_code}" -X POST "$BACKEND_URL/auth/challenge" \
  -H "Content-Type: application/json" \
  -d "$(jq -n --arg uuid "$uuid_dashed" '{uuid: $uuid}')")
challenge_code=$(tail -n1 <<< "$challenge_resp")
challenge_body=$(sed '$d' <<< "$challenge_resp")

if [[ "$challenge_code" != "200" ]]; then
  echo "Challenge request failed ($challenge_code): $challenge_body" >&2
  exit 1
fi

challenge=$(jq -r '.challenge' <<< "$challenge_body")
challenge_token=$(jq -r '.token' <<< "$challenge_body")

# 2. Join Mojang session server
join_code=$(curl -sS -o /dev/null -w "%{http_code}" -X POST "https://sessionserver.mojang.com/session/minecraft/join" \
  -H "Content-Type: application/json" \
  -d "$(jq -n --arg accessToken "$access_token" --arg selectedProfile "$uuid_nodash" --arg serverId "$challenge" \
    '{accessToken: $accessToken, selectedProfile: $selectedProfile, serverId: $serverId}')")

if [[ "$join_code" != "204" ]]; then
  echo "Mojang session join failed ($join_code). Your Minecraft access token may be expired — open NoRisk Client to refresh it." >&2
  exit 1
fi

# 3. Confirm challenge with backend
confirm_resp=$(curl -sS -w "\n%{http_code}" -X POST "$BACKEND_URL/auth/confirm" \
  -H "Content-Type: application/json" \
  -d "$(jq -n --arg uuid "$uuid_dashed" --arg username "$username" --arg token "$challenge_token" \
    '{uuid: $uuid, username: $username, token: $token}')")
confirm_code=$(tail -n1 <<< "$confirm_resp")
confirm_body=$(sed '$d' <<< "$confirm_resp")

if [[ "$confirm_code" != "200" ]]; then
  echo "Auth confirm failed ($confirm_code): $confirm_body" >&2
  exit 1
fi

jq -r '.token' <<< "$confirm_body"
