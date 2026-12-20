#!/bin/sh
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
TMP=$(mktemp -d "${TMPDIR:-/tmp}/movie-grader-installer-test.XXXXXXXX")
trap 'rm -rf "$TMP"' EXIT HUP INT TERM
HELPER="$ROOT/scripts/install-destination.py"

cp "$ROOT/install.sh" "$TMP/install.sh"
mkdir -p "$TMP/scripts" "$TMP/target/release" "$TMP/ui/assets"
cp "$HELPER" "$TMP/scripts/install-destination.py"
printf '<svg/>' > "$TMP/ui/assets/app-icon.svg"
chmod 0644 "$TMP/ui/assets/app-icon.svg"
printf '#!/bin/sh\n' > "$TMP/real-binary"
chmod 0755 "$TMP/real-binary"
ln -s "$TMP/real-binary" "$TMP/target/release/movie-grader"

if "$TMP/install.sh" --skip-build --prefix "$TMP/prefix" >"$TMP/out" 2>"$TMP/err"; then
    echo "installer accepted a symlink build source" >&2
    exit 1
fi
if grep -q 'regular file\|safe no\|symbolic links' "$TMP/err"; then
    :
else
    echo "installer rejected symlink for an unexpected reason" >&2
    cat "$TMP/err" >&2
    exit 1
fi
[ ! -e "$TMP/prefix/bin/movie-grader" ]

# Opening a FIFO source must not wait for a writer.  Once opened, the regular-file
# verification must reject it and leave no destination behind.
mkfifo "$TMP/source-fifo"
python3 - "$HELPER" "$TMP" <<'PY'
import os, subprocess, sys
helper, root = sys.argv[1:]
source = os.path.join(root, "source-fifo")
prefix = os.path.join(root, "fifo-prefix")
result = subprocess.run(
    [sys.executable, helper, "install", prefix, source, "bin/fifo", "0644"],
    stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=3,
)
if result.returncode == 0:
    raise SystemExit("destination helper accepted a FIFO source")
if b"not a regular file" not in result.stderr:
    raise SystemExit(result.stderr.decode())
if os.path.exists(os.path.join(prefix, "bin", "fifo")):
    raise SystemExit("destination helper installed a FIFO source")
PY

# A hostile TMPDIR must not become elevated installer staging.  The fake
# mktemp deterministically returns a symlink to an attacker-owned directory;
# pathname staging writes leaves there, while the safe installer never calls it.
rm "$TMP/target/release/movie-grader"
cp "$TMP/real-binary" "$TMP/target/release/movie-grader"
mkdir "$TMP/fake-bin" "$TMP/hostile-tmp" "$TMP/attacker-staging"
cat > "$TMP/fake-bin/mktemp" <<'EOF'
#!/bin/sh
[ "$1" = -d ] && shift
template=$1
staging=${template%XXXXXXXX}attacker
ln -s -- "$ATTACKER_STAGING" "$staging"
printf '%s\n' "$staging"
EOF
chmod 0755 "$TMP/fake-bin/mktemp"
if ATTACKER_STAGING="$TMP/attacker-staging" TMPDIR="$TMP/hostile-tmp" \
    PATH="$TMP/fake-bin:$PATH" \
    "$TMP/install.sh" --skip-build --prefix "$TMP/tmpdir-prefix" >"$TMP/out" 2>"$TMP/err"; then
    :
else
    cat "$TMP/err" >&2
    echo "installer failed before completing the hostile TMPDIR check" >&2
    exit 1
fi
if [ -n "$(find "$TMP/attacker-staging" -mindepth 1 -print -quit)" ]; then
    echo "installer wrote staged files through an attacker-controlled TMPDIR symlink" >&2
    exit 1
fi
rm -rf "$TMP/tmpdir-prefix"

cat > "$TMP/fake-bin/mktemp" <<'EOF'
#!/bin/sh
[ "$1" = -d ] && shift
template=$1
staging=${template%XXXXXXXX}leaves
mkdir -m 0700 -- "$staging"
for leaf in movie-grader movie-grader.svg movie-grader.desktop; do
    ln -s -- "$ATTACKER_STAGING/$leaf" "$staging/$leaf"
done
printf '%s\n' "$staging"
EOF
chmod 0755 "$TMP/fake-bin/mktemp"
if ATTACKER_STAGING="$TMP/attacker-staging" TMPDIR="$TMP/hostile-tmp" \
    PATH="$TMP/fake-bin:$PATH" \
    "$TMP/install.sh" --skip-build --prefix "$TMP/leaf-tmpdir-prefix" >"$TMP/out" 2>"$TMP/err"; then
    :
else
    cat "$TMP/err" >&2
    echo "installer failed before completing the hostile staging leaf check" >&2
    exit 1
fi
for leaf in movie-grader movie-grader.svg movie-grader.desktop; do
    [ ! -e "$TMP/attacker-staging/$leaf" ] || {
        echo "installer followed a replacement symlink for staged leaf $leaf" >&2
        exit 1
    }
done
rm -rf "$TMP/leaf-tmpdir-prefix"

# A normal prefix containing spaces installs with fixed modes and uninstalls.
NORMAL_PREFIX="$TMP/prefix with spaces"
"$TMP/install.sh" --skip-build --prefix "$NORMAL_PREFIX" >"$TMP/out" 2>"$TMP/err"
[ -x "$NORMAL_PREFIX/bin/movie-grader" ]
[ "$(stat -c %a "$NORMAL_PREFIX/bin/movie-grader")" = 755 ]
[ "$(stat -c %a "$NORMAL_PREFIX/share/applications/movie-grader.desktop")" = 644 ]
grep -Fq "Exec=\"$NORMAL_PREFIX/bin/movie-grader\"" "$NORMAL_PREFIX/share/applications/movie-grader.desktop"
"$TMP/install.sh" --uninstall --prefix "$NORMAL_PREFIX"
[ ! -e "$NORMAL_PREFIX/bin/movie-grader" ]
[ ! -e "$NORMAL_PREFIX/share/applications/movie-grader.desktop" ]
printf 'outside-parent-original' > "$TMP/outside-parent-original"
printf 'outside-leaf-original' > "$TMP/outside-leaf-original"
printf 'replacement' > "$TMP/replacement"
mkdir -p "$TMP/safe-prefix" "$TMP/outside/dir" "$TMP/safe-leaf/share/applications"
ln -s "$TMP/outside" "$TMP/safe-prefix/share"
if python3 "$HELPER" install "$TMP/safe-prefix" "$TMP/replacement" share/dir/file 0644 >"$TMP/out" 2>"$TMP/err"; then
    echo "destination helper followed a symlink parent" >&2
    exit 1
fi
[ ! -e "$TMP/outside/dir/file" ]
ln -s "$TMP/outside-leaf-original" "$TMP/safe-leaf/share/applications/leaf"
if python3 "$HELPER" install "$TMP/safe-leaf" "$TMP/replacement" share/applications/leaf 0644 >"$TMP/out" 2>"$TMP/err"; then
    echo "destination helper followed a symlink leaf" >&2
    exit 1
fi
[ "$(cat "$TMP/outside-leaf-original")" = outside-leaf-original ]

ln -s "$TMP/outside" "$TMP/prefix-link"
if python3 "$HELPER" install "$TMP/prefix-link" "$TMP/replacement" bin/file 0644 >"$TMP/out" 2>"$TMP/err"; then
    echo "destination helper followed a symlink prefix" >&2
    exit 1
fi
[ ! -e "$TMP/outside/bin/file" ]

mkdir "$TMP/race-root" "$TMP/race-root/bin" "$TMP/race-outside"
python3 - "$HELPER" "$TMP" <<'PY'
import os, pathlib, subprocess, sys, threading
helper, root = sys.argv[1:]
source = os.path.join(root, "replacement")
prefix = os.path.join(root, "race-root")
bin_dir = os.path.join(prefix, "bin")
outside = os.path.join(root, "race-outside")
start = threading.Event()
def swap():
    start.wait()
    for _ in range(300):
        parked = bin_dir + ".parked"
        try:
            os.rename(bin_dir, parked)
            os.symlink(outside, bin_dir)
            os.unlink(bin_dir)
            os.rename(parked, bin_dir)
        except FileNotFoundError:
            pass
thread = threading.Thread(target=swap)
thread.start()
start.set()
for _ in range(20):
    result = subprocess.run(
        [sys.executable, helper, "install", prefix,
         source, "bin/movie-grader", "0755"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if result.returncode not in (0, 1):
        raise SystemExit(result.stderr.decode())
thread.join()
if (pathlib.Path(outside) / "movie-grader").exists():
    raise SystemExit("racing parent redirected a write outside the prefix")
PY

# Race a leaf between a regular file and a symlink; outside contents must remain.
mkdir -p "$TMP/leaf-race-prefix/bin"
printf 'leaf-old' > "$TMP/leaf-race-prefix/bin/leaf"
python3 - "$HELPER" "$TMP" <<'PY'
import os, pathlib, subprocess, sys, threading
helper, root = sys.argv[1:]
source = os.path.join(root, "replacement")
prefix = os.path.join(root, "leaf-race-prefix")
leaf = os.path.join(prefix, "bin", "leaf")
outside = os.path.join(root, "outside-leaf-original")
start = threading.Event()
def swap():
    start.wait()
    for _ in range(300):
        try:
            os.unlink(leaf)
            os.symlink(outside, leaf)
            os.unlink(leaf)
            with open(leaf, "wb") as stream:
                stream.write(b"leaf-old")
        except FileNotFoundError:
            pass
thread = threading.Thread(target=swap)
thread.start()
start.set()
for _ in range(20):
    result = subprocess.run(
        [sys.executable, helper, "install", prefix,
         source, "bin/leaf", "0644"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if result.returncode not in (0, 1):
        raise SystemExit(result.stderr.decode())
thread.join()
if pathlib.Path(outside).read_text() != "outside-leaf-original":
    raise SystemExit("racing leaf redirected a write outside the prefix")
PY

# Uninstall must likewise reject redirected parents and leave the target alone.
mkdir -p "$TMP/uninstall-prefix" "$TMP/uninstall-outside/bin"
printf 'keep' > "$TMP/uninstall-outside/bin/movie-grader"
ln -s "$TMP/uninstall-outside/bin" "$TMP/uninstall-prefix/bin"
if python3 "$HELPER" uninstall "$TMP/uninstall-prefix" >"$TMP/out" 2>"$TMP/err"; then
    echo "destination helper followed an uninstall symlink parent" >&2
    exit 1
fi
[ "$(cat "$TMP/uninstall-outside/bin/movie-grader")" = keep ]

mkdir -p "$TMP/uninstall-leaf-prefix/bin"
printf 'keep-leaf' > "$TMP/uninstall-leaf-outside"
ln -s "$TMP/uninstall-leaf-outside" "$TMP/uninstall-leaf-prefix/bin/movie-grader"
python3 "$HELPER" uninstall "$TMP/uninstall-leaf-prefix"
[ "$(cat "$TMP/uninstall-leaf-outside")" = keep-leaf ]
[ ! -L "$TMP/uninstall-leaf-prefix/bin/movie-grader" ]

echo "install safety tests passed"
