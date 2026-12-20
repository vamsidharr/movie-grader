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

case "$PREFIX" in
    *"
"*|*"	"*|*""*)
        echo "error: install prefix cannot contain newline, carriage return, or tab" >&2
        exit 2
        ;;
esac
if printf '%s' "$PREFIX" | LC_ALL=C grep -q '[[:cntrl:]]'; then
    echo "error: install prefix contains an unsafe control character" >&2
    exit 2
fi

PREFIX=$(printf '%s' "$PREFIX" | sed 's:/*$::')
[ -n "$PREFIX" ] || PREFIX=/

BIN_PATH="$PREFIX/bin/$APP_ID"
DESKTOP_PATH="$PREFIX/share/applications/$APP_ID.desktop"
ICON_PATH="$PREFIX/share/icons/hicolor/scalable/apps/$APP_ID.svg"

if [ "$UNINSTALL" -eq 1 ]; then
    if ! command -v python3 >/dev/null 2>&1; then
        echo "error: python3 is required for safe destination traversal" >&2
        exit 1
    fi
    python3 "$SCRIPT_DIR/scripts/install-destination.py" uninstall "$PREFIX"
    # Cache databases are omitted while elevated: these external tools do not
    # provide descriptor-relative no-follow writes.  They remain best-effort for
    # an ordinary user install.
    if [ "$(id -u)" -ne 0 ] && command -v update-desktop-database >/dev/null 2>&1; then
        update-desktop-database "$PREFIX/share/applications" 2>/dev/null || true
    fi
    if [ "$(id -u)" -ne 0 ] && command -v gtk-update-icon-cache >/dev/null 2>&1; then
        gtk-update-icon-cache -f -t "$PREFIX/share/icons/hicolor" 2>/dev/null || true
    fi
    echo "Uninstalled $APP_NAME from $PREFIX"
    exit 0
fi

if [ "$SKIP_BUILD" -eq 0 ]; then
    echo "Building $APP_NAME release binary..."
    if [ "$(id -u)" -eq 0 ]; then
        if [ -z "${SUDO_USER:-}" ] || [ "$SUDO_USER" = root ] || ! command -v runuser >/dev/null 2>&1; then
            echo "error: refusing to execute build scripts as root; run the build as a non-root user" >&2
            exit 1
        fi
        if ! runuser -u "$SUDO_USER" -- sh -c 'cd "$1" && exec cargo build --release' sh "$SCRIPT_DIR"; then
            echo "error: build as $SUDO_USER failed" >&2
            exit 1
        fi
    else
        if ! command -v cargo >/dev/null 2>&1; then
            echo "error: cargo is required to build $APP_NAME" >&2
            exit 1
        fi
        (
            cd "$SCRIPT_DIR"
            cargo build --release
        )
    fi
fi

SOURCE_BINARY="$SCRIPT_DIR/target/release/$APP_ID"
SOURCE_ICON="$SCRIPT_DIR/ui/assets/app-icon.svg"

if ! command -v python3 >/dev/null 2>&1; then
    echo "error: python3 is required for safe install file handling" >&2
    exit 1
fi

expected_uid=$(id -u)
if [ "$expected_uid" -eq 0 ] && [ -n "${SUDO_UID:-}" ]; then
    expected_uid=$SUDO_UID
elif [ "$expected_uid" -eq 0 ] && [ "$SKIP_BUILD" -eq 1 ] && [ -n "${SUDO_USER:-}" ]; then
    expected_uid=$(id -u "$SUDO_USER")
fi

# Desktop Entry Exec uses a quoted argument; escape Desktop Entry reserved chars
# so installation prefixes containing spaces, quotes, or backslashes stay valid.
EXEC_BIN_PATH=$(printf '%s' "$BIN_PATH" | sed 's/\\/\\\\/g; s/"/\\"/g; s/\$/\\$/g; s/`/\\`/g; s/%/%%/g')

# The helper opens both sources and creates every destination leaf relative to
# stable no-follow directory descriptors.  No pathname staging is handed across
# processes, so an elevated installer never trusts TMPDIR for file contents.
python3 "$SCRIPT_DIR/scripts/install-destination.py" install-package \
    "$PREFIX" "$SOURCE_BINARY" "$SOURCE_ICON" "$expected_uid" "$EXEC_BIN_PATH"

# The cache tools below use path-based writes internally, so elevated installs
# deliberately leave these cosmetic databases to the package manager/session.
if [ "$(id -u)" -ne 0 ] && command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$PREFIX/share/applications" 2>/dev/null || true
fi
if [ "$(id -u)" -ne 0 ] && command -v gtk-update-icon-cache >/dev/null 2>&1; then
    gtk-update-icon-cache -f -t "$PREFIX/share/icons/hicolor" 2>/dev/null || true
fi

echo "Installed $APP_NAME:"
echo "  Binary:      $BIN_PATH"
echo "  Desktop:     $DESKTOP_PATH"
echo "  Icon:        $ICON_PATH"
echo "Launch it from your application menu or run: $BIN_PATH"
