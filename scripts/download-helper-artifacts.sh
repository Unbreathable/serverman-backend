#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
WORKFLOW_FILE="build-helper.yml"

usage() {
  echo "Usage: $(basename "$0") <commit-sha|ref> [output-dir]" >&2
  exit 1
}

if [[ $# -lt 1 || $# -gt 2 ]]; then
  usage
fi

if ! command -v gh >/dev/null 2>&1; then
  echo "error: gh CLI is required (https://cli.github.com/)" >&2
  exit 1
fi

if ! command -v jq >/dev/null 2>&1; then
  echo "error: jq is required" >&2
  exit 1
fi

cd "$REPO_DIR"

INPUT_REF="$1"
if COMMIT_SHA="$(git rev-parse --verify "${INPUT_REF}^{commit}" 2>/dev/null)"; then
  :
else
  COMMIT_SHA="$INPUT_REF"
fi

SHORT_SHA="${COMMIT_SHA:0:7}"
OUT_DIR="${2:-$REPO_DIR/dist/helper-$SHORT_SHA}"

echo "Looking up $WORKFLOW_FILE run for commit $COMMIT_SHA..."
RUN_JSON="$(gh run list \
  --workflow "$WORKFLOW_FILE" \
  --commit "$COMMIT_SHA" \
  --limit 1 \
  --json databaseId,status,conclusion,url)"

if [[ "$(jq 'length' <<< "$RUN_JSON")" -eq 0 ]]; then
  echo "error: no $WORKFLOW_FILE workflow run found for commit $COMMIT_SHA" >&2
  exit 1
fi

RUN_ID="$(jq -r '.[0].databaseId' <<< "$RUN_JSON")"
RUN_STATUS="$(jq -r '.[0].status' <<< "$RUN_JSON")"
RUN_CONCLUSION="$(jq -r '.[0].conclusion' <<< "$RUN_JSON")"
RUN_URL="$(jq -r '.[0].url' <<< "$RUN_JSON")"

if [[ "$RUN_STATUS" != "completed" ]]; then
  echo "error: workflow run $RUN_ID is not completed yet (status: $RUN_STATUS)" >&2
  echo "  $RUN_URL" >&2
  exit 1
fi

if [[ "$RUN_CONCLUSION" != "success" ]]; then
  echo "warning: workflow run $RUN_ID finished with conclusion '$RUN_CONCLUSION' ($RUN_URL)" >&2
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo "Downloading artifacts from run $RUN_ID..."
gh run download "$RUN_ID" --dir "$TMP_DIR"

mkdir -p "$OUT_DIR"

# Flatten per-artifact subdirectories into a single folder.
find "$TMP_DIR" -type f -print0 | while IFS= read -r -d '' file; do
  name="$(basename "$file")"
  mv "$file" "$OUT_DIR/$name"
  if [[ "$name" != *.exe && "$name" != *.jar ]]; then
    chmod +x "$OUT_DIR/$name"
  fi
done

echo "Downloaded artifacts to $OUT_DIR:"
ls -lh "$OUT_DIR"
