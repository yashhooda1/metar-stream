#!/usr/bin/env bash
# macOS: install the hourly publish, daily dbt refresh and weekly Delta maintenance jobs as
# launchd user agents. The macOS counterpart of install_maintenance_timer.sh.
#
#   bash scripts/install_launchd.sh            install or update all three
#   bash scripts/install_launchd.sh uninstall  remove all three
set -euo pipefail

[ "$(uname -s)" = "Darwin" ] || { echo "macOS only; on Linux use install_maintenance_timer.sh" >&2; exit 1; }

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
AGENTS="$HOME/Library/LaunchAgents"
LABELS=(com.yashhooda.metar-publish com.yashhooda.metar-dbt-refresh com.yashhooda.metar-delta-maintenance)
DOMAIN="gui/$(id -u)"

mkdir -p "$AGENTS"
for label in "${LABELS[@]}"; do
    target="$AGENTS/$label.plist"
    launchctl bootout "$DOMAIN/$label" 2>/dev/null || true
    if [ "${1:-}" = "uninstall" ]; then
        rm -f "$target"
        echo "removed $label"
        continue
    fi
    sed "s|__PROJECT_DIR__|$PROJECT_DIR|g" "$PROJECT_DIR/ops/launchd/$label.plist" > "$target"
    plutil -lint "$target" >/dev/null
    launchctl bootstrap "$DOMAIN" "$target"
    echo "loaded $label"
done

[ "${1:-}" = "uninstall" ] || launchctl list | grep com.yashhooda.metar || true
