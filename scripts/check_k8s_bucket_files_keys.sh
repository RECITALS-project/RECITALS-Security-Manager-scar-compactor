#!/bin/bash

set -euo pipefail

mode=${1:-summary}
debug_key=${2:-}
valid_re='([0-9]{14}-[0-9]{14}_[0-9]+|[0-9]{14}-[0-9]{14}_packed_[0-9]{14})'

print_usage() {
    cat <<EOF
Checks the coherence of the file store versus the redis meta-data in k8s environments.

Usage:
  $0 summary
    Show per-host counts: valid filesystem bucket files vs Redis keys.

  $0 missing
    Show Redis keys whose file_location does not exist on disk.

  $0 dupes
    Show duplicate Redis keys pointing to the same file_location.

  $0 missing_keys
    Show filesystem buckets (valid filename only) that have no Redis key.

  $0 extra_keys
    Show Redis keys that do not match a valid filesystem bucket file.

  $0 extra_keys_verbose
    Like extra_keys, plus key details (file_location, resolved path, existence, hints).

  $0 debug_key <index/bucket_id>
    Compare one normalized key between filesystem and Redis, including byte dump.

Notes:
  - dev maps Redis ./data/... to /data-dev/...
  - prod maps Redis ./data/... to /data/...
EOF
}

if [ "$mode" = "help" ] || [ "$mode" = "--help" ] || [ "$mode" = "-h" ]; then
    print_usage
    exit 0
fi

if [ "$mode" != "summary" ] && [ "$mode" != "missing" ] && [ "$mode" != "dupes" ] && [ "$mode" != "missing_keys" ] && [ "$mode" != "extra_keys" ] && [ "$mode" != "extra_keys_verbose" ] && [ "$mode" != "debug_key" ]; then
    print_usage
    exit 1
fi

for e in dev ""; do
    for h in k8sw0{1,2,3}; do
        if [ -z "$e" ]; then
            d=/data
            a=scar-redis
        else
            d=/data-dev
            a=scar-redis-dev
        fi
        files=$(ssh $h "find $d -path '$d/*/buckets/*' ! -path '*/broken/*' -name '*.parquet'" | grep -E -c "^$d/[^/]*/buckets/$valid_re\.parquet$")
        redis_pod=$(ssh k8sm01 "kubectl -n it6g get pods -l app=$a -o jsonpath='{.items[0].metadata.name}' 2>/dev/null")
        redis_keys=$(ssh k8sm01 "kubectl -n it6g exec $redis_pod -- redis-cli KEYS 'buckets:$h:*'" | wc -l)
        echo "$h (${e:-prod}) files ($d): $files - keys ($a): $redis_keys"

        if [ "$mode" = "missing" ]; then
            ssh k8sm01 "kubectl -n it6g exec $redis_pod -- redis-cli --scan --pattern 'buckets:$h:*'" | while read -r key; do
                file_location=$(ssh k8sm01 "kubectl -n it6g exec $redis_pod -- redis-cli HGET '$key' file_location" | tr -d '\r')
                if [ -z "$file_location" ] || [ "$file_location" = "(nil)" ]; then
                    echo "missing-file_location: $key"
                    continue
                fi
                case "$file_location" in
                    ./data/*)
                        file_location="$d/${file_location#./data/}"
                        ;;
                esac
                if ! ssh $h "test -f '$file_location'"; then
                    echo "missing: $key ($file_location)"
                fi
            done
        fi

        if [ "$mode" = "dupes" ]; then
            ssh k8sm01 "kubectl -n it6g exec $redis_pod -- redis-cli --scan --pattern 'buckets:$h:*'" | while read -r key; do
                file_location=$(ssh k8sm01 "kubectl -n it6g exec $redis_pod -- redis-cli HGET '$key' file_location" | tr -d '\r')
                if [ -z "$file_location" ] || [ "$file_location" = "(nil)" ]; then
                    continue
                fi
                case "$file_location" in
                    ./data/*)
                        file_location="$d/${file_location#./data/}"
                        ;;
                esac
                printf "%s\t%s\n" "$file_location" "$key"
            done | awk -F'\t' '
                {
                    count[$1]++
                    keys[$1] = keys[$1] (keys[$1] ? " " : "") $2
                }
                END {
                    for (f in count) {
                        if (count[f] > 1) {
                            printf "dupe: %s (%d keys) %s\n", f, count[f], keys[f]
                        }
                    }
                }'
        fi

        if [ "$mode" = "missing_keys" ]; then
            tmp_files=$(mktemp)
            tmp_keys=$(mktemp)
            trap 'rm -f "$tmp_files" "$tmp_keys"' EXIT

            # Build sorted list of <index>/<bucket_id> from filesystem
            ssh $h "find $d -path '$d/*/buckets/*' ! -path '*/broken/*' -name '*.parquet'" \
                | grep -E "^$d/[^/]*/buckets/$valid_re\.parquet$" \
                | awk -F'/' '{idx=tolower($(NF-2)); file=$(NF); sub(/\.parquet$/, "", file); print idx "/" file}' \
                | sort -u > "$tmp_files"

            # Build sorted list of <index>/<bucket_id> from Redis
            ssh k8sm01 "kubectl -n it6g exec $redis_pod -- redis-cli --raw --scan --pattern 'buckets:$h:*'" \
                | tr -d '\r' \
                | while read -r key; do
                    rest="${key#buckets:$h:}"
                    index="${rest%%:*}"
                    bucket_id="${rest#*:}"
                    echo "$index/$bucket_id"
                done | LC_ALL=C sort -u > "$tmp_keys"

            # Files without keys
            LC_ALL=C comm -23 "$tmp_files" "$tmp_keys" | while read -r missing_key; do
                index="${missing_key%%/*}"
                bucket_id="${missing_key#*/}"
                bucket_id="${bucket_id%.parquet}"
                echo "missing-key: buckets:$h:$index:$bucket_id"
            done
        fi

        if [ "$mode" = "extra_keys" ] || [ "$mode" = "extra_keys_verbose" ]; then
            tmp_files=$(mktemp)
            tmp_keys=$(mktemp)
            trap 'rm -f "$tmp_files" "$tmp_keys"' EXIT

            # Build sorted list of <index>/<bucket_id> from filesystem (only valid bucket names)
            ssh $h "find $d -path '$d/*/buckets/*' ! -path '*/broken/*' -name '*.parquet'" \
                | grep -E "^$d/[^/]*/buckets/$valid_re\.parquet$" \
                | awk -F'/' '{idx=tolower($(NF-2)); file=$(NF); sub(/\.parquet$/, "", file); print idx "/" file}' \
                | LC_ALL=C sort -u > "$tmp_files"

            # Build sorted list of <index>/<bucket_id> from Redis
            ssh k8sm01 "kubectl -n it6g exec $redis_pod -- redis-cli --raw --scan --pattern 'buckets:$h:*'" \
                | tr -d '\r' \
                | while read -r key; do
                    rest="${key#buckets:$h:}"
                    index="${rest%%:*}"
                    bucket_id="${rest#*:}"
                    echo "$index/$bucket_id"
                done | LC_ALL=C sort -u > "$tmp_keys"

            # Keys without matching valid filesystem bucket filename
            LC_ALL=C comm -13 "$tmp_files" "$tmp_keys" | while read -r extra_key; do
                index="${extra_key%%/*}"
                bucket_id="${extra_key#*/}"
                redis_key="buckets:$h:$index:$bucket_id"
                echo "extra-key: $redis_key"

                if [ "$mode" = "extra_keys_verbose" ]; then
                    file_location=$(ssh k8sm01 "kubectl -n it6g exec $redis_pod -- redis-cli --raw HGET '$redis_key' file_location" | tr -d '\r')
                    reason=""
                    resolved_path=""

                    if [ -z "$file_location" ] || [ "$file_location" = "(nil)" ]; then
                        reason="missing-file_location"
                    else
                        case "$file_location" in
                            ./data/*) resolved_path="$d/${file_location#./data/}" ;;
                            *) resolved_path="$file_location" ;;
                        esac

                        if ! ssh $h "test -f '$resolved_path'"; then
                            reason="missing-on-disk"
                        elif [[ "$resolved_path" == */buckets/broken/* ]]; then
                            reason="under-broken"
                        elif ! [[ "$bucket_id" =~ ^[0-9]{14}-[0-9]{14}(_[0-9]+|_packed_[0-9]{14})$ ]]; then
                            reason="invalid-bucket-id-format"
                        else
                            reason="unknown"
                        fi
                    fi

                    echo "  file_location: ${file_location:-<nil>}"
                    echo "  resolved_path: ${resolved_path:-<n/a>}"
                    echo "  hint: $reason"
                fi
            done
        fi

        if [ "$mode" = "debug_key" ]; then
            if [ -z "$debug_key" ]; then
                echo "debug_key mode requires <index/bucket_id> as second argument"
                exit 1
            fi
            tmp_files=$(mktemp)
            tmp_keys=$(mktemp)
            trap 'rm -f "$tmp_files" "$tmp_keys"' EXIT

            # Build sorted list of <index>/<bucket_id> from filesystem
            ssh $h "find $d -path '$d/*/buckets/*' ! -path '*/broken/*' -name '*.parquet'" \
                | grep -E "^$d/[^/]*/buckets/$valid_re\.parquet$" \
                | awk -F'/' '{idx=tolower($(NF-2)); file=$(NF); sub(/\.parquet$/, "", file); print idx "/" file}' \
                | LC_ALL=C sort -u > "$tmp_files"

            # Build sorted list of <index>/<bucket_id> from Redis
            ssh k8sm01 "kubectl -n it6g exec $redis_pod -- redis-cli --raw --scan --pattern 'buckets:$h:*'" \
                | tr -d '\r' \
                | while read -r key; do
                    rest="${key#buckets:$h:}"
                    index="${rest%%:*}"
                    bucket_id="${rest#*:}"
                    echo "$index/$bucket_id"
                done | LC_ALL=C sort -u > "$tmp_keys"

            echo "debug_key: $debug_key"
            echo "files match:"
            rg -n --fixed-strings "$debug_key" "$tmp_files" || true
            echo "keys match:"
            rg -n --fixed-strings "$debug_key" "$tmp_keys" || true
            echo "files bytes:"
            rg --fixed-strings "$debug_key" "$tmp_files" | head -n 1 | od -An -t x1 || true
            echo "keys bytes:"
            rg --fixed-strings "$debug_key" "$tmp_keys" | head -n 1 | od -An -t x1 || true
        fi
    done
done
