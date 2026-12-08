#!/usr/bin/env bash
# One-time setup for running METAR Stream on a Mac (Apple Silicon or Intel).
# Safe to re-run: every step checks before it changes anything.
#
#   git clone https://github.com/yashhooda1/metar-stream ~/metar-stream
#   cd ~/metar-stream && bash scripts/setup_mac.sh
set -euo pipefail

[ "$(uname -s)" = "Darwin" ] || { echo "this script is for macOS" >&2; exit 1; }
PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
DATA_DIR="${METAR_DATA_DIR:-$(dirname "$PROJECT_DIR")/metar-data}"
cd "$PROJECT_DIR"

case "$PROJECT_DIR" in
    "$HOME/Desktop"*|"$HOME/Documents"*|"$HOME/Downloads"*|*"/Library/Mobile Documents"*)
        echo "!! $PROJECT_DIR is in a macOS-protected or iCloud-synced folder."
        echo "   launchd jobs can't read it without Full Disk Access, and iCloud will"
        echo "   try to sync the lake. Clone to ~/metar-stream instead." ;;
esac

echo ">> Homebrew packages"
command -v brew >/dev/null 2>&1 || { echo "install Homebrew first: https://brew.sh" >&2; exit 1; }
for pkg in python@3.12 openjdk@17 tmux; do
    brew list --versions "$pkg" >/dev/null 2>&1 || brew install "$pkg"
done

echo ">> Docker"
if ! command -v docker >/dev/null 2>&1; then
    echo "   no docker CLI. Install OrbStack (brew install --cask orbstack) or"
    echo "   Docker Desktop (brew install --cask docker), open it once, re-run this."
    exit 1
fi

source "$PROJECT_DIR/scripts/env.sh"   # JAVA_HOME, PATH
java -version 2>&1 | head -1

echo ">> Python venv (3.12; PySpark 3.5.1 does not support 3.13+)"
PY="$(brew --prefix python@3.12)/bin/python3.12"
if [ ! -x .venv/bin/python ] || ! .venv/bin/python -c 'import sys; sys.exit(sys.version_info[:2] != (3, 12))'; then
    rm -rf .venv
    "$PY" -m venv .venv
fi
.venv/bin/pip install -q --upgrade pip
.venv/bin/pip install -q -r requirements.txt
.venv/bin/python -c 'import pyspark, delta, confluent_kafka; print("   pyspark", pyspark.__version__)'

echo ">> dbt venv (.venv-dbt; kept apart from the pipeline's because dbt pins conflict)"
if [ ! -x .venv-dbt/bin/python ] || ! .venv-dbt/bin/python -c 'import sys; sys.exit(sys.version_info[:2] != (3, 12))'; then
    rm -rf .venv-dbt
    "$PY" -m venv .venv-dbt
fi
.venv-dbt/bin/pip install -q --upgrade pip
# session method: dbt drives an in-process PySpark, so pin the same Spark/Delta as the stream.
.venv-dbt/bin/pip install -q "pyspark==3.5.1" "delta-spark==3.2.0" "dbt-core~=1.12.0" "dbt-spark[session]"
mkdir -p "$HOME/.dbt"
if [ ! -f "$HOME/.dbt/profiles.yml" ]; then
    cp dbt/profiles.example.yml "$HOME/.dbt/profiles.yml"
elif ! grep -q '^metar_spark:' "$HOME/.dbt/profiles.yml"; then
    { echo; cat dbt/profiles.example.yml; } >> "$HOME/.dbt/profiles.yml"
fi
(cd dbt && ../.venv-dbt/bin/dbt deps --quiet)
.venv-dbt/bin/dbt --version | sed -n 2p

echo ">> data-branch worktree at $DATA_DIR (publish.sh pushes snapshots from here)"
if [ ! -d "$DATA_DIR/.git" ] && [ ! -f "$DATA_DIR/.git" ]; then
    git fetch origin data:refs/remotes/origin/data
    git worktree add "$DATA_DIR" -B data origin/data
fi

echo
echo "Done. Next:"
echo "  ./start.sh                       Redpanda + producer + Spark job in tmux"
echo "  bash scripts/install_launchd.sh  hourly publish, daily dbt refresh, weekly Delta maintenance"
echo "  bash dbt/refresh.sh              build dbt + publish now (needs ~1h of stream data first)"
echo "  ./publish.sh && tail publish.log publish once by hand to check git push works"
