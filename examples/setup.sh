#!/bin/sh
# Prepares a local stack (`compose.yaml`): the bucket for values by reference, then the flows of the modules named
# as arguments, and the features. Safe to run again, which is how a changed flow is published.
set -eu

# How many seconds a service may take to come up.
PATIENCE=90

# curl with Signature Version 4. The keys go through its standard input, not its command line. No `--path-as-is`: curl
# 8.14.1 refuses it beside `--aws-sigv4`, and a bucket's address has nothing to normalise.
signed() {
    printf 'user = "%s:%s"\n' "$OSTRO_S3_KEY" "$OSTRO_S3_SECRET" |
        curl -K - -s -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:$OSTRO_S3_REGION:s3" \
            -H 'x-amz-content-sha256: UNSIGNED-PAYLOAD' "$@"
}

# A store that is ready refuses a request that nobody signed.
waited=0
until [ "$(curl -s -o /dev/null -w '%{http_code}' "$OSTRO_S3_ENDPOINT/")" = 403 ]; do
    waited=$((waited + 1))
    [ "$waited" -le "$PATIENCE" ] || { echo "the object store did not come up in $PATIENCE s" >&2; exit 1; }
    sleep 1
done
created=$(signed -X PUT "$OSTRO_S3_ENDPOINT/$OSTRO_S3_BUCKET")
case "$created" in
200 | 409) ;; # 409: it exists already
*) echo "cannot create the bucket $OSTRO_S3_BUCKET: status $created" >&2; exit 1 ;;
esac
versioning='<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>'
# `versioning=`: some versions of curl sign a query key that has no `=` differently from the store.
versioned=$(signed -X PUT --data-binary "$versioning" "$OSTRO_S3_ENDPOINT/$OSTRO_S3_BUCKET?versioning=")
[ "$versioned" = 200 ] || { echo "cannot enable versioning: status $versioned" >&2; exit 1; }
echo "bucket $OSTRO_S3_BUCKET is ready"

waited=0
until leader=$(ostro-server leader 2>/dev/null) && [ "$leader" != "nobody leads" ]; do
    waited=$((waited + 1))
    [ "$waited" -le "$PATIENCE" ] || { echo "no server leads after $PATIENCE s" >&2; exit 1; }
    sleep 1
done
echo "leader: $leader"

ir=$(mktemp -d)
for module in "$@"; do
    python -m ostro compile "$module" --image local --pool "$OSTRO_POOL" --out "$ir/$module"
    python -c 'import json, sys
for name, capacity in json.load(open(sys.argv[1])).items():
    print(capacity, name)' "$ir/$module/limits.json" |
        while read -r capacity name; do
            ostro-server set-limit "$name" "$capacity"
            echo "limit $name = $capacity"
        done
    for file in "$ir/$module"/*.json; do
        [ "${file##*/}" != limits.json ] || continue
        ostro-server put-flow "$file"
        echo "published ${file##*/} of $module"
    done
done
# Failures say whether the task or the platform caused them, the state keeps the times of attempts, which the console
# draws, and a flow's schedule can be paused. Every node here runs the same binary, so it is safe.
ostro-server enable-feature failure-cause
ostro-server enable-feature attempt-times
ostro-server enable-feature schedule-pause
