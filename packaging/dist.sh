#!/bin/bash
# Build fasT for Linux and Windows and put both downloads in one folder.
#
#   packaging/dist.sh [OUT_DIR]        (default: ~/Desktop/fasT)
#
# Windows builds need the rustup target x86_64-pc-windows-gnu, mingw-w64,
# and MSYS2's ucrt64 GTK 4 + libadwaita packages unpacked in
# build-deps/win/sysroot (packaging/windows/fetch-gtk.py gets them).
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$(pwd)
OUT=${1:-$HOME/Desktop/fasT}
VER=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
W=$ROOT/build-deps/win
SYS=$W/sysroot/ucrt64
# Here everything is already downloaded; CI sets CARGO_NET=--locked.
NET=${CARGO_NET:---offline}
STAGE=$(mktemp -d)
trap 'rm -rf "$STAGE"' EXIT

echo "Building for Linux..."
env -u PKG_CONFIG_ALLOW_CROSS -u PKG_CONFIG_SYSROOT_DIR -u PKG_CONFIG_LIBDIR -u PKG_CONFIG_PATH \
    cargo build --release $NET --quiet
echo "Building for Windows..."
( . packaging/windows/env.sh; cargo build --release $NET --quiet --target x86_64-pc-windows-gnu )

echo "Packing Linux..."
L=$STAGE/fasT-$VER-linux-x86_64
mkdir -p "$L"
install -m 755 target/release/fast "$L/fast"
install -m 755 packaging/linux/install.sh "$L/install.sh"
cp data/app.fast.Fast.svg data/app.fast.Fast.desktop packaging/linux/README.txt LICENSE "$L/"
python3 -I packaging/licenses.py "$L/licenses" x86_64-unknown-linux-gnu

echo "Packing Windows..."
WD=$STAGE/fasT-$VER-windows-x64
EXE=target/x86_64-pc-windows-gnu/release/fast.exe
mkdir -p "$WD/share/glib-2.0/schemas" "$WD/share/icons/hicolor"
cp "$EXE" "$WD/fast-cli.exe"
python3 -I packaging/pe-gui.py "$EXE" "$WD/fasT.exe"
for d in $(python3 -I packaging/dllwalk.py "$SYS/bin" "$EXE"); do cp "$SYS/bin/$d" "$WD/"; done
glib-compile-schemas --targetdir="$WD/share/glib-2.0/schemas" "$SYS/share/glib-2.0/schemas"
cp -r "$SYS/share/icons/Adwaita" "$WD/share/icons/"
cp "$SYS/share/icons/hicolor/index.theme" "$WD/share/icons/hicolor/"
sed 's/$/\r/' packaging/windows/README.txt > "$WD/README.txt"
sed 's/$/\r/' LICENSE > "$WD/LICENSE.txt"
python3 -I packaging/licenses.py "$WD/licenses" x86_64-pc-windows-gnu "$W/pkgs" "$W/db" "$WD"

mkdir -p "$OUT"
rm -f "$OUT/fasT-$VER-linux-x86_64.tar.gz" "$OUT/fasT-$VER-windows-x64.zip"
tar -C "$STAGE" -czf "$OUT/fasT-$VER-linux-x86_64.tar.gz" "fasT-$VER-linux-x86_64"
(cd "$STAGE" && zip -qr9 "$OUT/fasT-$VER-windows-x64.zip" "fasT-$VER-windows-x64")
(cd "$OUT" && sha256sum "fasT-$VER-linux-x86_64.tar.gz" "fasT-$VER-windows-x64.zip" > SHA256SUMS.txt)
# The website travels with the downloads.
rm -rf "$OUT/docs"
cp -r docs "$OUT/docs"
rm -f "$OUT/docs/CNAME" "$OUT/docs/.nojekyll"
ls -la "$OUT"
