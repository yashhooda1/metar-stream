#!/usr/bin/env bash
# Export the gold snapshot and publish it to the `data` branch.
#
# Uses a git worktree at ../metar-data so the data branch is checked out in a
# separate directory. This script never switches branches in the main tree and
# never touches your working files.
set -uo pipefail

# PROJECT_DIR, PATH/JAVA_HOME setup, count_procs and take_lock live here.
source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/scripts/env.sh"
# The data-branch worktree sits next to the repo (~/metar-data for ~/metar-stream).
DATA_DIR="${METAR_DATA_DIR:-$(dirname "$PROJECT_DIR")/metar-data}"
LOG="$PROJECT_DIR/publish.log"

cd "$PROJECT_DIR" || exit 1

# Only one publish at a time. Concurrent Spark sessions contend over the Ivy
# cache and produce "unknown resolver null" resolution failures.
take_lock metar-stream-publish || exit 0

log() { echo "[$(date -u +'%Y-%m-%dT%H:%M:%SZ')] $*" >> "$LOG"; }
log "--- publish start ---"

if ! docker info >/dev/null 2>&1; then log "docker down, skipping"; exit 0; fi
if [ "$(count_procs metar_stream)" -eq 0 ]; then log "spark not running, skipping"; exit 0; fi
[ -d "$DATA_DIR" ] || { log "worktree missing at $DATA_DIR"; exit 1; }

source "$PROJECT_DIR/.venv/bin/activate" || { log "venv missing"; exit 1; }
if ! python export_dashboard.py >> "$LOG" 2>&1; then log "export failed"; exit 1; fi
[ -f docs/metar_pipeline.json ] || { log "no output"; exit 1; }


cd "$DATA_DIR" || { log "cannot enter worktree"; exit 1; }

# GitHub Actions also commits to this branch hourly, so pull before pushing.
git fetch origin data >> "$LOG" 2>&1
git rebase origin/data >> "$LOG" 2>&1 || { log "rebase failed"; git rebase --abort 2>/dev/null; exit 1; }

mkdir -p "$DATA_DIR/docs"
cp "$PROJECT_DIR/docs/metar_pipeline.json" "$DATA_DIR/docs/metar_pipeline.json"
# Ship the dbt snapshot only when dbt/refresh.sh just rebuilt it (it sets
# PUBLISH_DBT=1). The hourly job must not push a stale local copy over a newer one.
if [ "${PUBLISH_DBT:-0}" = "1" ] && [ -f "$PROJECT_DIR/docs/metar_dbt.json" ]; then
    cp "$PROJECT_DIR/docs/metar_dbt.json" "$DATA_DIR/docs/metar_dbt.json"
fi

git add docs/metar_pipeline.json >> "$LOG" 2>&1
[ "${PUBLISH_DBT:-0}" = "1" ] && [ -f docs/metar_dbt.json ] && git add docs/metar_dbt.json >> "$LOG" 2>&1
if git diff --cached --quiet; then
    log "no change in snapshot"
else
    git commit -m "snapshot $(date -u +'%Y-%m-%d %H:%M UTC')" >> "$LOG" 2>&1
    git push origin data >> "$LOG" 2>&1 && log "pushed" || log "PUSH FAILED"
fi
log "--- publish done ---"
