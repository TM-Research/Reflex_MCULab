#!/usr/bin/env bash
# Launch the Power Relay + PPK2 dashboard.
#
#   ./run.sh                 # simulation on localhost
#   PRM_SIMULATE=0 ./run.sh  # configured hardware only
#   PRM_PORT=9000 ./run.sh   # custom port
set -euo pipefail
cd "$(dirname "$0")"

VENV="./venv"
if [[ ! -x "$VENV/bin/python" ]]; then
  echo "Creating virtualenv…"
  python3 -m venv "$VENV"
  "$VENV/bin/pip" install --upgrade pip wheel
  "$VENV/bin/pip" install -r backend/requirements.txt
fi

export PYTHONPATH="$PWD/backend:${PYTHONPATH:-}"
HOST="${PRM_HOST:-127.0.0.1}"
PORT="${PRM_PORT:-8000}"

echo "Starting dashboard on http://${HOST}:${PORT}"
exec "$VENV/bin/uvicorn" app.main:app --app-dir backend --host "$HOST" --port "$PORT"
