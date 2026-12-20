#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MOD_DIR="$SCRIPT_DIR/../chunk-intercept-mod"
OUT_JAR="$SCRIPT_DIR/orchestrate/serverman-chunks.jar"

java_major() {
    "$1" -version 2>&1 | sed -n 's/.*version "\([0-9]*\).*/\1/p' | head -n 1
}

# Fabric Loom requires Java 25+
current_java="${JAVA_HOME:+$JAVA_HOME/bin/java}"
current_java="${current_java:-$(command -v java || true)}"
if [[ -z "$current_java" ]] || [[ "$(java_major "$current_java")" -lt 25 ]]; then
    for candidate in /usr/lib/jvm/java-25-openjdk "$HOME"/.jdks/*25*; do
        if [[ -x "$candidate/bin/java" ]]; then
            export JAVA_HOME="$candidate"
            break
        fi
    done
fi

cd "$MOD_DIR"
./gradlew jar

JAR_PATH="$(find "$MOD_DIR/build/libs" -maxdepth 1 -name 'chunk-intercept-mod-*.jar' ! -name '*-sources.jar' | head -n 1)"
if [[ -z "$JAR_PATH" ]]; then
    echo "error: built jar not found in $MOD_DIR/build/libs" >&2
    exit 1
fi

cp "$JAR_PATH" "$OUT_JAR"
echo "Built $OUT_JAR from $(basename "$JAR_PATH")"
