# Shared environment for start.sh, publish.sh and maintenance.sh.
# Sourced, not executed. Works on macOS (Homebrew, launchd) and Linux/WSL.

# Repo root: this file lives in <repo>/scripts. METAR_STREAM_HOME overrides it.
if [ -z "${METAR_STREAM_HOME:-}" ]; then
    METAR_STREAM_HOME="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
fi
export METAR_STREAM_HOME
PROJECT_DIR="$METAR_STREAM_HOME"

# launchd and cron start with a bare PATH, so add the usual tool locations.
for d in /opt/homebrew/bin /usr/local/bin "$HOME/.orbstack/bin"; do
    case ":$PATH:" in *":$d:"*) ;; *) [ -d "$d" ] && PATH="$d:$PATH" ;; esac
done
export PATH

# PySpark 3.5 needs Java 8, 11 or 17.
if [ -z "${JAVA_HOME:-}" ] && [ "$(uname -s)" = "Darwin" ]; then
    if [ -x /usr/libexec/java_home ] && JH="$(/usr/libexec/java_home -v 17 2>/dev/null)"; then
        export JAVA_HOME="$JH"
    elif command -v brew >/dev/null 2>&1 && [ -d "$(brew --prefix openjdk@17 2>/dev/null)" ]; then
        export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
    fi
    [ -n "${JAVA_HOME:-}" ] && PATH="$JAVA_HOME/bin:$PATH"
fi

# Number of processes whose command line matches $1. macOS pgrep has no -c.
count_procs() {
    pgrep -f "$1" 2>/dev/null | wc -l | tr -d ' '
}

# Start the Docker engine if it is down: Docker Desktop or OrbStack on macOS,
# the system service on Linux. Returns non-zero if it is still down after 90s.
ensure_docker() {
    docker info >/dev/null 2>&1 && return 0
    if [ "$(uname -s)" = "Darwin" ]; then
        open -ga OrbStack 2>/dev/null || open -ga Docker 2>/dev/null
    else
        sudo systemctl start docker 2>/dev/null || sudo service docker start
    fi
    for _ in $(seq 1 90); do docker info >/dev/null 2>&1 && return 0; sleep 1; done
    return 1
}

# Non-blocking single-instance lock. flock on Linux; macOS has no flock, so a
# lock directory (mkdir is atomic) that is removed on exit.
take_lock() {
    local name="$1"
    if command -v flock >/dev/null 2>&1; then
        exec 9>"${TMPDIR:-/tmp}/$name.lock"
        flock -n 9
    else
        local dir="${TMPDIR:-/tmp}/$name.lockdir"
        if mkdir "$dir" 2>/dev/null; then
            echo $$ > "$dir/pid"
            trap 'rm -rf "'"$dir"'"' EXIT
            return 0
        fi
        # Stale lock from a process that no longer exists.
        if ! kill -0 "$(cat "$dir/pid" 2>/dev/null)" 2>/dev/null; then
            rm -rf "$dir" && mkdir "$dir" 2>/dev/null || return 1
            echo $$ > "$dir/pid"
            trap 'rm -rf "'"$dir"'"' EXIT
            return 0
        fi
        return 1
    fi
}
