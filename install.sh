#!/bin/sh

set -eu

APP_ID="movie-grader"
APP_NAME="Movie Grader"
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PREFIX=${PREFIX:-"$HOME/.local"}
SKIP_BUILD=0
UNINSTALL=0

usage() {
    cat <<'EOF'
Install Movie Grader for Linux desktop use.

Usage:
  ./install.sh [--prefix PATH] [--skip-build]
  ./install.sh --uninstall [--prefix PATH]

Options:
  --prefix PATH  Install beneath PATH (default: $HOME/.local)
  --skip-build   Use the existing target/release/movie-grader binary
  --uninstall    Remove the installed binary, desktop entry, and icon
  -h, --help     Show this help

Examples:
  ./install.sh
  ./install.sh --prefix "$HOME/.local"
  sudo ./install.sh --prefix /usr/local
  ./install.sh --uninstall
EOF
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --prefix)
            if [ "$#" -lt 2 ]; then
                echo "error: --prefix requires a path" >&2
                exit 2
            fi
            PREFIX=$2
            shift 2
            ;;
        --skip-build)
            SKIP_BUILD=1
            shift
            ;;
        --uninstall)
            UNINSTALL=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "error: unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

PREFIX=$(printf '%s' "$PREFIX" | sed 's:/*$::')
[ -n "$PREFIX" ] || PREFIX=/

BIN_PATH="$PREFIX/bin/$APP_ID"
DESKTOP_PATH="$PREFIX/share/applications/$APP_ID.desktop"
ICON_PATH="$PREFIX/share/icons/hicolor/scalable/apps/$APP_ID.svg"

if [ "$UNINSTALL" -eq 1 ]; then
    rm -f "$BIN_PATH" "$DESKTOP_PATH" "$ICON_PATH"
    if command -v update-desktop-database >/dev/null 2>&1; then
        update-desktop-database "$PREFIX/share/applications" 2>/dev/null || true
    fi
    if command -v gtk-update-icon-cache >/dev/null 2>&1; then
        gtk-update-icon-cache -f -t "$PREFIX/share/icons/hicolor" 2>/dev/null || true
    fi
    echo "Uninstalled $APP_NAME from $PREFIX"
    exit 0
fi

if [ "$SKIP_BUILD" -eq 0 ]; then
    if ! command -v cargo >/dev/null 2>&1; then
        echo "error: cargo is required to build $APP_NAME" >&2
        exit 1
    fi
    echo "Building $APP_NAME release binary..."
    (
        cd "$SCRIPT_DIR"
        cargo build --release
    )
fi

SOURCE_BINARY="$SCRIPT_DIR/target/release/$APP_ID"
SOURCE_ICON="$SCRIPT_DIR/ui/assets/app-icon.svg"

if [ ! -x "$SOURCE_BINARY" ]; then
    echo "error: release binary not found: $SOURCE_BINARY" >&2
    echo "Run without --skip-build to build it." >&2
    exit 1
fi
if [ ! -f "$SOURCE_ICON" ]; then
    echo "error: application icon not found: $SOURCE_ICON" >&2
    exit 1
fi

mkdir -p \
    "$PREFIX/bin" \
    "$PREFIX/share/applications" \
    "$PREFIX/share/icons/hicolor/scalable/apps"

install -m 0755 "$SOURCE_BINARY" "$BIN_PATH"
install -m 0644 "$SOURCE_ICON" "$ICON_PATH"

cat > "$DESKTOP_PATH" <<EOF
[Desktop Entry]
Type=Application
Name=$APP_NAME
Comment=Compare movie and TV ratings from multiple sources
Exec=$BIN_PATH
Icon=$APP_ID
Terminal=false
Categories=AudioVideo;Video;
Keywords=movies;tv;ratings;imdb;rottentomatoes;metacritic;letterboxd;
StartupNotify=true
StartupWMClass=$APP_ID
EOF
chmod 0644 "$DESKTOP_PATH"

if command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$PREFIX/share/applications" 2>/dev/null || true
fi
if command -v gtk-update-icon-cache >/dev/null 2>&1; then
    gtk-update-icon-cache -f -t "$PREFIX/share/icons/hicolor" 2>/dev/null || true
fi

echo "Installed $APP_NAME:"
echo "  Binary:      $BIN_PATH"
echo "  Desktop:     $DESKTOP_PATH"
echo "  Icon:        $ICON_PATH"
echo "Launch it from your application menu or run: $BIN_PATH"
