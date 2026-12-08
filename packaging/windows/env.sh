# Source this before `cargo build --target x86_64-pc-windows-gnu`: pkg-config
# then finds GTK in build-deps/win/sysroot (see fetch-gtk.py).
W=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../build-deps/win" && pwd)
export PKG_CONFIG_ALLOW_CROSS=1
export PKG_CONFIG_SYSROOT_DIR="$W/sysroot"
export PKG_CONFIG_LIBDIR="$W/sysroot/ucrt64/lib/pkgconfig:$W/sysroot/ucrt64/share/pkgconfig"
export PKG_CONFIG_PATH="$W/sysroot/ucrt64/lib/pkgconfig"
