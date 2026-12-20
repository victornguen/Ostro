#!/bin/sh
# Builds `ostro-server` as an older commit had it, for the upgrade test (`crates/server/tests/upgrade.rs`).
#
#   scripts/old_binary.sh COMMIT OUT_DIR [release|debug]
#
# Builds from `git archive COMMIT` in a temporary directory, with that commit's own toolchain file and a target
# directory of its own: one shared with the current sources could leave the older binary where the current tests look
# for theirs. Copies the binary to OUT_DIR/ostro-server, writes "PROFILE COMMIT" to OUT_DIR/built and prints the
# binary's path. Release unless told otherwise; the test refuses a binary built in another profile than its own.
set -eu

if [ $# -lt 2 ] || [ $# -gt 3 ]; then
  echo "usage: $0 COMMIT OUT_DIR [release|debug]" >&2
  exit 2
fi
out=$2
profile=${3:-release}
case $profile in
  release) flag=--release ;;
  debug) flag= ;;
  *) echo "the profile is release or debug, not $profile" >&2; exit 2 ;;
esac
root="$(dirname "$0")/.."
commit=$(git -C "$root" rev-parse --verify "$1^{commit}")

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
trap 'exit 1' INT TERM
# From the repository's root: run in a subdirectory, `git archive` takes only that subdirectory.
git -C "$root" archive "$commit" | tar -x -C "$work"
# In the archive, so that its toolchain file and cargo configuration apply.
# shellcheck disable=SC2086 # an empty flag is no argument
(cd "$work" && CARGO_TARGET_DIR="$work/target" cargo build --locked $flag -p ostro-server >&2)
mkdir -p "$out"
# Never a binary next to the marker of another build.
rm -f "$out/built"
cp "$work/target/$profile/ostro-server" "$out/ostro-server"
echo "$profile $commit" >"$out/built"
echo "$(cd "$out" && pwd)/ostro-server"
