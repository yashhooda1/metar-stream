#!/usr/bin/env bash
# Daily dbt refresh: build models, export metrics, publish to the data branch.
# PROJECT_DIR, PATH/JAVA_HOME, count_procs and take_lock (works on macOS and Linux).
source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)/scripts/env.sh"
cd "$PROJECT_DIR" || exit 1
LOG="$PROJECT_DIR/dbt-refresh.log"
log() { echo "[$(date -u +'%Y-%m-%dT%H:%M:%SZ')] $*" | tee -a "$LOG"; }
# Step output goes only to $LOG, so on failure show its error lines and tail
# on the terminal (and in launchd's log) instead of failing blind.
fail() {
    log "$*"
    local start; start=$(grep -n "\] $STEP\$" "$LOG" | tail -1 | cut -d: -f1)
    {
        echo "---- errors from this run (full log: $LOG) ----"
        tail -n +"${start:-1}" "$LOG" | grep -iE "failure in|error in|\bERROR\b|error:|traceback|got [0-9]+ results?|completed with| FAIL " | tail -n 30
        echo "---- last 25 lines of $LOG ----"
        tail -n 25 "$LOG"
    } >&2
    exit 1
}

take_lock metar-stream-dbt-refresh || { log "refresh already running, skipping"; exit 0; }
# Silver only grows while the stream runs; with it stopped there is nothing new to model.
if [ "$(count_procs metar_stream)" -eq 0 ] && [ "${FORCE:-0}" != "1" ]; then
    log "spark not running, skipping (FORCE=1 to build anyway)"; exit 0
fi

# dbt lives in its own venv (scripts/setup_mac.sh builds it); fall back to the pipeline's.
if [ -f .venv-dbt/bin/activate ]; then source .venv-dbt/bin/activate; else source .venv/bin/activate || exit 1; fi
export METAR_LAKE_PATH="${LAKE_PATH:-$PROJECT_DIR/lake}"
export PYSPARK_SUBMIT_ARGS="--packages io.delta:delta-spark_2.12:3.2.0 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog pyspark-shell"

# Everything below runs from dbt/: the Derby metastore (dbt/metastore_db) is per
# working directory, so the catalog, dbt and the export must share it.
cd dbt || exit 1
STEP="registering source tables"; log "$STEP"
python bootstrap_catalog.py >> "$LOG" 2>&1 || fail "bootstrap failed (has the stream written silver and gold yet?)"
STEP="dbt build"; log "$STEP"
dbt build >> "$LOG" 2>&1 || fail "dbt build failed"
STEP="exporting metrics"; log "$STEP"
python export_dbt_metrics.py >> "$LOG" 2>&1 || fail "export failed"
log "exported docs/metar_dbt.json"
cd .. && PUBLISH_DBT=1 ./publish.sh
