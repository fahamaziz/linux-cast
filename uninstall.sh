#!/usr/bin/env bash
set -Eeuo pipefail

APP_ID="org.linuxcast.LinuxCast"

echo "=================================="
echo "       LinuxCast Uninstaller"
echo "=================================="

rm -f "$HOME/.local/bin/linux-cast"
rm -f "$HOME/.local/share/applications/$APP_ID.desktop"
rm -f "$HOME/.local/share/icons/hicolor/scalable/apps/$APP_ID.svg"

if command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$HOME/.local/share/applications"
fi

echo
echo "LinuxCast application files removed."
echo "Your project, source code and personal configuration were not deleted."
