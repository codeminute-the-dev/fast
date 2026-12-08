#!/bin/sh
# Install fasT (made by codeminute) for your user, no root needed.   ./install.sh [--remove]
set -e
cd "$(dirname "$0")"
DATA=${XDG_DATA_HOME:-$HOME/.local/share}
BIN=$HOME/.local/bin
APPS=$DATA/applications
ICONS=$DATA/icons/hicolor/scalable/apps
if [ "${1:-}" = "--remove" ]; then
    rm -f "$BIN/fast" "$APPS/app.fast.Fast.desktop" "$ICONS/app.fast.Fast.svg"
    update-desktop-database "$APPS" 2>/dev/null || true
    echo "fasT removed. Your settings (~/.config/fast) and saved torrents (~/.local/share/fast) are kept."
    exit 0
fi
mkdir -p "$BIN" "$APPS" "$ICONS"
install -m 755 fast "$BIN/fast"
install -m 644 app.fast.Fast.svg "$ICONS/app.fast.Fast.svg"
sed "s|^Exec=fast |Exec=$BIN/fast |" app.fast.Fast.desktop > "$APPS/app.fast.Fast.desktop"
update-desktop-database "$APPS" 2>/dev/null || true
echo "Installed $BIN/fast, and fasT is in your app menu."
case ":$PATH:" in
    *":$BIN:"*) ;;
    *) echo "Note: $BIN is not on your PATH, so type the full path to run fast in a terminal." ;;
esac
printf "Open magnet links and .torrent files with fasT? [y/N] "
read -r answer || answer=
case "$answer" in
    y | Y | yes | Yes)
        xdg-mime default app.fast.Fast.desktop x-scheme-handler/magnet application/x-bittorrent
        echo "Done: magnet links and .torrent files now open in fasT." ;;
esac
