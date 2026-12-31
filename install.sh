#!/usr/bin/env bash
set -Eeuo pipefail

APP_ID="org.linuxcast.LinuxCast"
PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

BIN_DIR="$HOME/.local/bin"
APP_DIR="$HOME/.local/share/applications"
ICON_DIR="$HOME/.local/share/icons/hicolor/scalable/apps"

echo "=================================="
echo "       LinuxCast Installer"
echo "=================================="

for required in cargo awk; do
    if ! command -v "$required" >/dev/null 2>&1; then
        echo "ERROR: Required command not found: $required"
        exit 1
    fi
done

if [[ ! -f "$PROJECT_DIR/Cargo.toml" ||
      ! -f "$PROJECT_DIR/data/icons/$APP_ID.svg" ||
      ! -f "$PROJECT_DIR/data/$APP_ID.desktop" ]]; then
    echo "ERROR: Required project files are missing."
    exit 1
fi

echo
echo "[1/4] Building optimized release version..."
cd "$PROJECT_DIR"
cargo build --release

BINARY="$PROJECT_DIR/target/release/linux-cast"

if [[ ! -x "$BINARY" ]]; then
    echo "ERROR: Release executable was not created."
    exit 1
fi

echo
echo "[2/4] Installing executable..."
install -Dm755 "$BINARY" "$BIN_DIR/linux-cast"

echo
echo "[3/4] Installing application icon..."
install -Dm644 \
    "$PROJECT_DIR/data/icons/$APP_ID.svg" \
    "$ICON_DIR/$APP_ID.svg"

echo
echo "[4/4] Installing GNOME launcher..."
mkdir -p "$APP_DIR"

awk -v bin="$BIN_DIR/linux-cast" '
    /^Exec=/ {
        print "Exec=\"" bin "\""
        next
    }
    { print }
' "$PROJECT_DIR/data/$APP_ID.desktop" \
    > "$APP_DIR/$APP_ID.desktop"

chmod 644 "$APP_DIR/$APP_ID.desktop"

if command -v desktop-file-validate >/dev/null 2>&1; then
    desktop-file-validate "$APP_DIR/$APP_ID.desktop"
fi

if command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$APP_DIR"
fi

echo
echo "=================================="
echo "       Installation Complete"
echo "=================================="
echo "Executable: $BIN_DIR/linux-cast"
echo "Launcher:   $APP_DIR/$APP_ID.desktop"
echo "Icon:       $ICON_DIR/$APP_ID.svg"
echo
echo "You can now launch LinuxCast from the GNOME application menu."
