#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../../../.." && pwd)"

# Resolve Python interpreter in priority order:
#   1. Explicit OTLP_MMAP_PYTHON override (e.g., an external venv with otlp_mmap_pybindings built)
#   2. Runner-local .venv
#   3. Active VIRTUAL_ENV
#   4. System python3
if [[ -n "${OTLP_MMAP_PYTHON:-}" ]]; then
    PYTHON_BIN="${OTLP_MMAP_PYTHON}"
elif [[ -x "${SCRIPT_DIR}/.venv/bin/python" ]]; then
    PYTHON_BIN="${SCRIPT_DIR}/.venv/bin/python"
elif [[ -n "${VIRTUAL_ENV:-}" && -x "${VIRTUAL_ENV}/bin/python" ]]; then
    PYTHON_BIN="${VIRTUAL_ENV}/bin/python"
else
    PYTHON_BIN="python3"
fi

# Ensure pure-Python otlp_mmap_sdk package under sdk/python/src is importable
# alongside runner modules even when otlp_mmap_sdk is not editable-installed.
SDK_SRC="${REPO_ROOT}/sdk/python/src"
if [[ -d "${SDK_SRC}" ]]; then
    export PYTHONPATH="${SCRIPT_DIR}:${SDK_SRC}${PYTHONPATH:+:${PYTHONPATH}}"
else
    export PYTHONPATH="${SCRIPT_DIR}${PYTHONPATH:+:${PYTHONPATH}}"
fi

export PYTHONDONTWRITEBYTECODE=1
export PYTHONUNBUFFERED=1

exec "${PYTHON_BIN}" "${SCRIPT_DIR}/runner.py" "$@"
