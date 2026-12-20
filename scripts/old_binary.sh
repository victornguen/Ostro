#!/bin/sh
# Builds `ostro-server` as an older commit had it, for the upgrade test (`crates/server/tests/upgrade.rs`).
#
#   scripts/old_binary.sh COMMIT OUT_DIR [release|debug]
#
# Builds from `git archive COMMIT` in a temporary directory with a target directory of its own: one shared with the
# current sources could leave the older binary where the current tests look for theirs. Copies the binary to
# OUT_DIR/ostro-server, writes its profile to OUT_DIR/profile and prints the binary's path. Release unless told
# otherwise; the test refuses a binary built in another profile than its own.
set -eu

if [ $# -lt 2 ] || [ $# -gt 3 ]; then
  echo "usage: $0 COMMIT OUT_DIR [release|debug]" >&2
  exit 2
fi
commit=$1
out=$2
profile=${3:-release}
case $profile in
  release) flag=--release ;;
  debug) flag= ;;
  *) echo "the profile is release or debug, not $profile" >&2; exit 2 ;;
esac

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# From the repository's root: run in a subdirectory, `git archive` takes only that subdirectory.
git -C "$(dirname "$0")/.." archive "$commit" | tar -x -C "$work"
# shellcheck disable=SC2086 # an empty flag is no argument
CARGO_TARGET_DIR="$work/target" cargo build --locked $flag -p ostro-server --manifest-path "$work/Cargo.toml" >&2
mkdir -p "$out"
cp "$work/target/$profile/ostro-server" "$out/ostro-server"
echo "$profile" >"$out/profile"
echo "$(cd "$out" && pwd)/ostro-server"
