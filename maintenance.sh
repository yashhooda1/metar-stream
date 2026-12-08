#!/usr/bin/env bash
set -euo pipefail

# PROJECT_DIR (METAR_STREAM_HOME or this repo), PATH/JAVA_HOME and take_lock.
source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/scripts/env.sh"
LAKE_ROOT="${LAKE_PATH:-$PROJECT_DIR/lake}"
RETENTION_HOURS="${VACUUM_RETENTION_HOURS:-168}"
STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/metar-stream"
LOG_FILE="$STATE_DIR/delta-maintenance.log"

mkdir -p "$STATE_DIR"
if ! take_lock metar-stream-delta-maintenance; then
    echo "Delta maintenance is already running; refusing to overlap." >&2
    exit 75
fi

cd "$PROJECT_DIR"
if [[ ! -x ".venv/bin/python" ]]; then
    echo "Missing $PROJECT_DIR/.venv/bin/python; install requirements first." >&2
    exit 1
fi

{
    echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] starting Delta maintenance"
    .venv/bin/python delta_maintenance.py \
        --lake-path "$LAKE_ROOT" \
        --execute \
        --retention-hours "$RETENTION_HOURS" \
        "$@"
    echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Delta maintenance completed"
} 2>&1 | tee -a "$LOG_FILE"
