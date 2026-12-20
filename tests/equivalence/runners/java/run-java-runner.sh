#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"
JAR="${SCRIPT_DIR}/target/equivalence-java-runner.jar"
LIB_DIR="${SCRIPT_DIR}/target/lib"

if [[ "${OTLP_MMAP_JAVA_REBUILD:-0}" == "1" || ! -f "${JAR}" || ! -d "${LIB_DIR}" ]]; then
    if command -v mvn >/dev/null 2>&1; then
        (cd "${REPO_ROOT}/sdk/java" && (mvn -B -q -o install -DskipTests || mvn -B -q install -DskipTests))
        (cd "${SCRIPT_DIR}" && (mvn -B -q -o package -DskipTests || mvn -B -q package -DskipTests))
    elif command -v docker >/dev/null 2>&1; then
        docker run --rm \
            -v "${HOME}/.m2:/root/.m2" \
            -v "${REPO_ROOT}:/workspace" \
            -w /workspace/sdk/java \
            maven:3.9-eclipse-temurin-25 \
            bash -c 'mvn -B -q -o install -DskipTests || mvn -B -q install -DskipTests'
        docker run --rm \
            -v "${HOME}/.m2:/root/.m2" \
            -v "${REPO_ROOT}:/workspace" \
            -w /workspace/tests/equivalence/runners/java \
            maven:3.9-eclipse-temurin-25 \
            bash -c 'mvn -B -q -o package -DskipTests || mvn -B -q package -DskipTests'
    else
        echo "error: prebuilt jar not found at ${JAR} and neither mvn nor docker is available" >&2
        exit 1
    fi
fi

exec java --enable-native-access=ALL-UNNAMED \
    -cp "${JAR}:${LIB_DIR}/*" \
    com.github.jsuereth.otlp.mmap.equivalence.RunnerMain "$@"
