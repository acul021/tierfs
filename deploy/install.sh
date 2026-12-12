#!/usr/bin/env bash
# Installs a tierfs release on the target host. Run by hand as root.
#
#   install.sh <version>     download, verify and install release <version>
#   install.sh --rollback    swap the previous binary and unit back in
#
# <version> may be given as 0.1.0 or v0.1.0.
#
# The script downloads the public release assets with curl. Set
# TIERFS_USE_GH=1 to download with `gh` instead. Set
# TIERFS_VERIFY_ATTESTATION=1 to also check the build provenance of the
# tarball with `gh attestation verify` (needs gh).
#
# The script never restarts the mount. It prints the steps for a restart,
# which needs a maintenance window because applications use the mount.

set -euo pipefail

REPO="acul021/tierfs"
BIN_DIR="/usr/local/bin"
BIN="$BIN_DIR/tierfs"
PREV="$BIN_DIR/tierfs.prev"
UNIT_NAME="tierfs.service"
UNIT="/etc/systemd/system/$UNIT_NAME"
SHARE_DIR="/usr/local/share/tierfs"
# The unit that belongs to the previous binary. It lives outside
# /etc/systemd/system so systemd never sees it.
UNIT_PREV="$SHARE_DIR/$UNIT_NAME.prev"

# Temp files and directories removed on exit, and a pending swap to undo.
WORK=""
TEMPS=()
SWAP_RESTORE=()

cleanup() {
    # A swap interrupted after its second step: put the saved file back.
    if [[ ${#SWAP_RESTORE[@]} -eq 2 && -e "${SWAP_RESTORE[0]}" ]]; then
        mv -f "${SWAP_RESTORE[0]}" "${SWAP_RESTORE[1]}" || true
    fi
    local t
    for t in "${TEMPS[@]}"; do
        rm -f -- "$t"
    done
    if [[ -n "$WORK" ]]; then
        rm -rf -- "$WORK"
    fi
}
trap cleanup EXIT

die() {
    echo "error: $*" >&2
    exit 1
}

usage() {
    echo "usage: $0 <version> | $0 --rollback" >&2
    exit 2
}

# With the argument "rollback", adds the step for the database between the
# stop and the start.
print_restart_steps() {
    local n=4 db_step=""
    if [[ "${1:-}" == rollback ]]; then
        n=5
        db_step="  4. If the newer version migrated the database (the previous binary
     refuses it), check whether a rollback of the database is safe, with
     the newer binary, now $PREV:
       $PREV fsck --config <config>
     Only if its last line says \"safe now\": move the migrated database
     aside (<db>, and <db>-wal and <db>-shm if they exist) and copy the
     backup that tierfs fsck names (<db>.v2.bak or <db>.v1.bak) to <db>.
     Otherwise do not start the previous binary on the migrated database:
     swap the newer one back in with a second --rollback, or fix the
     problem forward. See Rollback in the README.
"
    fi
    cat <<EOF

The running mount was NOT restarted. The new binary takes effect on the next
start of $UNIT_NAME. Restarting the FUSE mount while applications use it
needs a maintenance window:

  1. Stop the applications that have files open in the mount.
  2. Stop tierfs, which unmounts and waits for the tier engine to shut down:
       systemctl stop $UNIT_NAME
  3. Check that the mount is gone:
       findmnt --source tierfs
${db_step}  $n. Start tierfs and check that it mounted:
       systemctl start $UNIT_NAME
       systemctl status $UNIT_NAME
       findmnt --source tierfs
  $((n + 1)). Start the applications again.
EOF
}

print_first_install_steps() {
    # The config path is whatever the unit passes to --config.
    local config
    config="$(sed -n 's/^ExecStart=.*--config[= ]\([^ ]*\).*/\1/p' "$UNIT" | head -n 1)"
    cat <<EOF

First install. Before the first start:

  1. Create the config${config:+ at $config} from the example:
       install -D -m 0640 $SHARE_DIR/tierfs.toml.example ${config:-<config path>}
     Then edit the L1 and L2 directories, the policies and the key path.
  2. Create the directories and the key file the config refers to.
  3. Enable and start the service:
       systemctl enable --now $UNIT_NAME
       systemctl status $UNIT_NAME
       findmnt --source tierfs
EOF
}

# Swaps the files at $1 and $2 so that neither path is ever missing.
swap() {
    local a="$1" b="$2"
    # renameat2(RENAME_EXCHANGE) swaps atomically. It fails without changing
    # anything if mv or the filesystem lacks support.
    if mv --exchange -T -- "$a" "$b" 2>/dev/null; then
        return
    fi
    # Fallback: keep a hard link to $a, rename $b over $a (atomic, $a is never
    # missing), then move the link to $b. If the script dies before the last
    # step, cleanup() moves the link to $b.
    local tmp
    tmp="$(dirname "$a")/.$(basename "$a").swap.$$"
    TEMPS+=("$tmp")
    ln -f -- "$a" "$tmp"
    mv -fT -- "$b" "$a"
    SWAP_RESTORE=("$tmp" "$b")
    mv -fT -- "$tmp" "$b"
    SWAP_RESTORE=()
}

rollback() {
    [[ -f "$PREV" ]] || die "$PREV does not exist, nothing to roll back to"
    [[ -f "$BIN" ]] || die "$BIN does not exist"
    swap "$BIN" "$PREV"
    echo "Swapped $PREV back in as $BIN (the replaced binary is now $PREV)."
    "$BIN" --version 2>/dev/null || true

    if [[ -f "$UNIT_PREV" && -f "$UNIT" ]]; then
        if cmp -s "$UNIT_PREV" "$UNIT"; then
            echo "$UNIT is the same for both versions."
        else
            swap "$UNIT" "$UNIT_PREV"
            systemctl daemon-reload
            echo "Swapped $UNIT_PREV back in as $UNIT and ran systemctl daemon-reload."
        fi
    fi
    cat <<EOF

The metadata database was not touched. If the newer version migrated it,
the previous binary refuses it. Restoring the backup that tierfs fsck
names is only safe if nothing changed since the upgrade. It names the
newest backup by modification time, the one of the higher version if two
have the same time: <db>.v2.bak after an upgrade from 0.2.x, <db>.v1.bak
from older releases. Step 4 below checks that, between the stop and the
start.
EOF
    print_restart_steps rollback
}

download() {
    local tag="$1" asset="$2" dest="$3"
    if [[ "${TIERFS_USE_GH:-0}" == 1 ]]; then
        command -v gh >/dev/null 2>&1 || die "TIERFS_USE_GH=1 but gh is not installed"
        gh release download "$tag" --repo "$REPO" --dir "$dest" \
            --pattern "$asset" --pattern SHA256SUMS
        return
    fi
    local base="https://github.com/$REPO/releases/download/$tag"
    local name
    for name in "$asset" SHA256SUMS; do
        curl -fsSL --proto '=https' --proto-redir '=https' --tlsv1.2 \
            -o "$dest/$name" "$base/$name" \
            || die "could not download $base/$name"
    done
}

# Installs $1 as $2 with mode $3 via a temp file in the target directory and
# a rename, so the target is never missing or half-written. A running tierfs
# keeps its old inode.
install_atomic() {
    local src="$1" dst="$2" mode="$3"
    local tmp
    tmp="$(dirname "$dst")/.$(basename "$dst").new.$$"
    TEMPS+=("$tmp")
    install -m "$mode" -o root -g root "$src" "$tmp"
    mv -fT -- "$tmp" "$dst"
}

install_release() {
    local version="${1#v}"
    [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+([-.+][0-9A-Za-z.-]+)?$ ]] \
        || die "not a version: $1"
    local tag="v$version"
    local name="tierfs-${version}-x86_64-linux-musl"
    local asset="$name.tar.gz"

    WORK="$(mktemp -d)"
    echo "Downloading $tag from $REPO ..."
    download "$tag" "$asset" "$WORK"

    # Verify the checksum before anything is extracted or installed.
    local line
    line="$(awk -v a="$asset" '$2 == a || $2 == "*" a' "$WORK/SHA256SUMS")"
    [[ -n "$line" ]] || die "SHA256SUMS has no entry for $asset"
    (cd "$WORK" && sha256sum --check --strict <<<"$line") || die "checksum mismatch for $asset"

    if [[ "${TIERFS_VERIFY_ATTESTATION:-0}" == 1 ]]; then
        command -v gh >/dev/null 2>&1 || die "TIERFS_VERIFY_ATTESTATION=1 but gh is not installed"
        gh attestation verify "$WORK/$asset" --repo "$REPO" \
            || die "build provenance check failed for $asset"
    fi

    # Only regular files and directories under $name/ may be in the tarball.
    local entries entry
    entries="$(tar -tzf "$WORK/$asset")" || die "cannot list $asset"
    while IFS= read -r entry; do
        [[ "$entry" == "$name" || "$entry" == "$name/"* ]] || die "unexpected entry in $asset: $entry"
        [[ "$entry" != *..* ]] || die "unexpected entry in $asset: $entry"
    done <<<"$entries"
    tar -C "$WORK" --no-same-owner -xzf "$WORK/$asset"
    local src="$WORK/$name" odd
    odd="$(find "$src" ! -type f ! -type d)" || die "cannot scan $src"
    [[ -z "$odd" ]] || die "$asset contains entries that are not regular files: $odd"
    local f
    for f in tierfs tierfs.service tierfs.toml install.sh README.md; do
        [[ -f "$src/$f" && ! -L "$src/$f" ]] || die "$asset does not contain the regular file $f"
    done

    local first_install=0
    [[ -f "$UNIT" ]] || first_install=1

    # Binary. Before replacing it, save the current binary and unit as the
    # pair that --rollback restores.
    if [[ -f "$BIN" ]] && cmp -s "$src/tierfs" "$BIN"; then
        echo "$BIN is already this version, leaving it and $PREV unchanged."
    else
        install -d -m 0755 "$SHARE_DIR"
        if [[ -f "$BIN" ]]; then
            install_atomic "$BIN" "$PREV" 0755
            if [[ -f "$UNIT" ]]; then
                install_atomic "$UNIT" "$UNIT_PREV" 0644
            else
                rm -f -- "$UNIT_PREV"
            fi
            echo "Kept the previous binary as $PREV and its unit as $UNIT_PREV."
        fi
        install_atomic "$src/tierfs" "$BIN" 0755
        echo "Installed $BIN ($tag)."
    fi

    # Systemd unit, only if it changed.
    if [[ -f "$UNIT" ]] && cmp -s "$src/tierfs.service" "$UNIT"; then
        echo "$UNIT is unchanged."
    else
        install_atomic "$src/tierfs.service" "$UNIT" 0644
        systemctl daemon-reload
        echo "Installed $UNIT and ran systemctl daemon-reload."
    fi

    # The example config and docs go to $SHARE_DIR. The live config is never
    # touched.
    install -d -m 0755 "$SHARE_DIR"
    install -m 0644 "$src/tierfs.toml" "$SHARE_DIR/tierfs.toml.example"
    install -m 0644 "$src/README.md" "$SHARE_DIR/README.md"
    install -m 0755 "$src/install.sh" "$SHARE_DIR/install.sh"
    echo "Installed the example config as $SHARE_DIR/tierfs.toml.example."

    if [[ "$first_install" -eq 1 ]]; then
        print_first_install_steps
    else
        print_restart_steps
    fi
}

main() {
    [[ $# -eq 1 ]] || usage
    case "$1" in
        -h | --help) usage ;;
        *) ;;
    esac
    [[ "${EUID}" -eq 0 ]] || die "run this script as root"
    case "$1" in
        --rollback) rollback ;;
        -*) usage ;;
        *) install_release "$1" ;;
    esac
}

main "$@"
