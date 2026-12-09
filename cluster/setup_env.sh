#!/bin/bash
# Builds the Python environment for remote_tasks.py and tile_server.py in ~/.remoteraster_runtime/remoteraster_venv (first time only, or when VENV_VERSION changes).
# Run from the folder holding these scripts, on the login node: bash setup_env.sh

set -euo pipefail

source "$(dirname "$0")/runtime.sh"

VENV_DIR="${RUNTIME_DIR}/remoteraster_venv"
VENV_VERSION='2' # 2: FastAPI 0.150 or later, for the tile server's telemetry option
VENV_VERSION_FILE="${RUNTIME_DIR}/remoteraster_venv.version"

# The environment was called venv before; its packages would only take up the user's home quota
rm -rf "${RUNTIME_DIR}/venv" "${RUNTIME_DIR}/venv.version"

if ! { [[ -x "${VENV_DIR}/bin/python" ]] && [[ -f "${VENV_VERSION_FILE}" ]] && [[ "$(cat "${VENV_VERSION_FILE}")" == "${VENV_VERSION}" ]]; }; then
  echo "Building the cluster Python environment..."
  rm -rf "${VENV_DIR}"
  "${UV_BIN}" venv --quiet --python "${PYTHON_BIN}" "${VENV_DIR}"
  UV_CACHE_DIR="/tmp/uv-cache-${USER}" "${UV_BIN}" pip install --quiet --python "${VENV_DIR}/bin/python" numpy rasterio 'rio-tiler>=9,<10' 'fastapi>=0.150' uvicorn
  echo "${VENV_VERSION}" > "${VENV_VERSION_FILE}"
  echo "Cluster Python environment ready"
fi
