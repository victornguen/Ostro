#!/bin/sh
# An example command task: it reads the number `n` it is given and answers with one more, with nothing beyond the shell,
# `cat` and `printf`.
set -eu
n=$(cat "$OSTRO_IN/n.json")
case $n in
'' | *[!0-9-]*)
    # Shell arithmetic would evaluate whatever else the file held.
    echo "add-one.sh: not a whole number: $n" >&2
    exit 1
    ;;
esac
sum=$((n + 1))
echo "add-one.sh: $n plus one is $sum"
printf '{"outputs": {"return": {"value": %s}}}\n' "$sum" >"$OSTRO_OUT/manifest.json"
