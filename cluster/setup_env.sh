#!/bin/bash
# Builds the Python environment for remote_tasks.py and tile_server.py in ~/.remoteraster_runtime/venv (first time only, or when VENV_VERSION changes).
# Run from the folder holding these scripts, on the login node: bash setup_env.sh

set -euo pipefail

source "$(dirname "$0")/runtime.sh"

VENV_DIR="${RUNTIME_DIR}/venv"
VENV_VERSION='1'
VENV_VERSION_FILE="${RUNTIME_DIR}/venv.version"

if ! { [[ -x "${VENV_DIR}/bin/python" ]] && [[ -f "${VENV_VERSION_FILE}" ]] && [[ "$(cat "${VENV_VERSION_FILE}")" == "${VENV_VERSION}" ]]; }; then
  echo "Building the cluster Python environment..."
  rm -rf "${VENV_DIR}"
  "${UV_BIN}" venv --quiet --python "${PYTHON_BIN}" "${VENV_DIR}"
  UV_CACHE_DIR="/tmp/uv-cache-${USER}" "${UV_BIN}" pip install --quiet --python "${VENV_DIR}/bin/python" numpy rasterio 'rio-tiler>=9,<10' fastapi uvicorn
  echo "${VENV_VERSION}" > "${VENV_VERSION_FILE}"
  echo "Cluster Python environment ready"
fi
