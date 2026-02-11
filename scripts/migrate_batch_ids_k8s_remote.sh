#!/bin/bash

# Complete Migration Script to Fix Bucket IDs
# This script must be run from your local Mac
# It uses SSH to:
# - Connect to worker nodes (k8sw01, k8sw02, k8sw03) and rename files
# - Connect to master (k8sm01) and use kubectl to fix Redis

set -e

# Check prerequisites
if ! command -v ssh &> /dev/null; then
    echo "ERROR: ssh not found. Please install SSH on your Mac."
    exit 1
fi

MASTER_NODE="k8sm01"
WORKER_NODES=("k8sw01" "k8sw02" "k8sw03")
DRY_RUN="${DRY_RUN:-0}"

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
    cat <<EOF
Complete Kubernetes Remote Migration Script

Usage:
  $0
  DRY_RUN=1 $0

What this script does:
  1) Worker nodes (${WORKER_NODES[*]}):
     - Renames bucket files ending with _k8sw0X.parquet -> .parquet
     - Scans both /data and /data-dev if they exist
     - Skips query_cache and query_temp_cache trees

  2) Master node ($MASTER_NODE):
     - Finds Redis pods (scar-redis and scar-redis-dev) in namespace it6g
     - Renames keys buckets:<host>:<index>:<bucket_id> where bucket_id ends with _k8sw0X
     - Updates hash fields (bucket_id, file_location)
     - Updates related sets (bucket_ids, buckets_new)
     - Renames schema keys when present

  3) Verification:
     - Reports remaining files still matching *_k8sw0X.parquet on each worker

Safety:
  - DRY_RUN=1 prints actions and key mappings without changing files or Redis.
  - Existing target Redis keys are not overwritten (they are skipped).
EOF
    exit 0
fi

echo "=== Complete Kubernetes Remote Migration Script ==="
echo ""
echo "Scope:"
echo "- Worker nodes: ${WORKER_NODES[*]}"
echo "- Master node: $MASTER_NODE (kubectl access to namespace it6g)"
echo "- Data roots checked: /data and /data-dev (if present)"
echo ""
echo "This script performs:"
echo "1) Worker file rename:"
echo "   *_k8sw0X.parquet -> *.parquet"
echo "2) Redis migration:"
echo "   buckets:<host>:<index>:<bucket_id> where bucket_id ends with _k8sw0X"
echo "   + updates bucket_id/file_location fields"
echo "   + updates bucket_ids and buckets_new sets"
echo "   + renames schema keys when present"
echo "3) Post-run verification on all workers"
echo ""
echo "Safety checks:"
echo "- Existing destination Redis keys are skipped (not overwritten)"
echo "- query_cache and query_temp_cache are excluded from file rename search"
echo "- Use DRY_RUN=1 to print intended changes without applying them"
echo ""
if [ "$DRY_RUN" = "1" ]; then
    echo "Mode: DRY RUN (no filesystem or Redis changes will be applied)"
    echo ""
fi
read -p "Continue? (y/N): " -n 1 -r
echo
[[ ! $REPLY =~ ^[Yy]$ ]] && { echo "Cancelled"; exit 1; }

echo ""
echo "=== Phase 1: Renaming files on Worker Nodes ==="


# Phase 1: Rename files on all worker nodes
for node in "${WORKER_NODES[@]}"; do
    echo ""
    echo "=== Processing $node ==="
    
    # Check SSH connection
    if ! ssh -o ConnectTimeout=5 -o StrictHostKeyChecking=no -q "$node" "exit 0" 2>/dev/null; then
        echo "ERROR: Cannot connect to $node via SSH"
        echo "Please ensure SSH key is configured and you can access this node."
        continue
    fi
    
    echo "✓ Connected to $node"
    
    # Change to the node's home directory to run commands
    ssh "$node" "DRY_RUN=$DRY_RUN bash -c '
        # Check which environment directories exist
        for env in /data /data-dev; do
            if [ -d \"\$env\" ]; then
                echo \"Finding files in \$env...\"
                # Find files with hostname pattern
                found=0
                for f in \$(find \"\$env\" \\( -path \"*/query_cache/*\" -o -path \"*/query_temp_cache/*\" \\) -prune -o -path \"*/buckets/*.parquet\" -name \"*_$node.parquet\" -print 2>/dev/null); do
                    if [ -e \"\$f\" ]; then
                        echo \"  Renaming: \$(basename \$f)\"
                        # Rename: *_k8sw01.parquet → *.parquet
                        target=\$(echo \"\$f\" | sed \"s/_$node.parquet/.parquet/\")
                        if [ \"\$f\" != \"\$target\" ]; then
                            if [ \"\$DRY_RUN\" = \"1\" ]; then
                                echo \"  Would rename: \$(basename \"\$f\") -> \$(basename \"\$target\")\"
                            else
                                sudo mv \"\$f\" \"\$target\"
                            fi
                            ((found++))
                        fi
                    fi
                done

                if [ \$found -eq 0 ]; then
                    echo \"  No files with $node parquet files found in \${env}/buckets/\"
                else
                    if [ \"\$DRY_RUN\" = \"1\" ]; then
                        echo \"  ✓ Would rename \$found file(s) in $node\"
                    else
                        echo \"  ✓ Renamed \$found file(s) in $node\"
                    fi
                fi
            fi
        done
    '"
done


echo ""
echo "=== Phase 2: Redis Migration on Master Node ($MASTER_NODE) ==="

# Verify SSH connection to master
if ! ssh -o ConnectTimeout=10 -o StrictHostKeyChecking=no -q "$MASTER_NODE" "kubectl version" 2>/dev/null | grep -q "Server Version"; then
    echo "ERROR: Cannot connect to $MASTER_NODE via SSH"
    echo "Please ensure SSH key is configured and this node can access kubectl."
    exit 1
fi

echo "✓ Connected to $MASTER_NODE"

# Use jsonpath to find BOTH PROD and DEV Redis pods
echo ""
echo "Finding Redis pods..."

REDIS_PROD_POD=$(ssh "$MASTER_NODE" "kubectl -n it6g get pods -l app=scar-redis -o jsonpath='{.items[0].metadata.name}' 2>/dev/null")
REDIS_DEV_POD=$(ssh "$MASTER_NODE" "kubectl -n it6g get pods -l app=scar-redis-dev -o jsonpath='{.items[0].metadata.name}' 2>/dev/null")

if [ -n "$REDIS_PROD_POD" ] && [ -n "$REDIS_DEV_POD" ]; then
    echo "✓ Found PROD Redis pod: $REDIS_PROD_POD"
    echo "✓ Found DEV Redis pod: $REDIS_DEV_POD"
elif [ -n "$REDIS_PROD_POD" ]; then
    echo "✓ Found PROD Redis pod: $REDIS_PROD_POD"
    echo "✗ No DEV Redis pod found"
elif [ -n "$REDIS_DEV_POD" ]; then
    echo "✗ No PROD Redis pod found"
    echo "✓ Found DEV Redis pod: $REDIS_DEV_POD"
else
    echo "✗ Could not find any Redis pod"
    echo "  Check Redfish service status or availability of kubectl."
    exit 1
fi


echo ""
echo "=== Phase 3: Redis Key Fixup (Automatic) ==="
if [ "$DRY_RUN" = "1" ]; then
    echo "DRY RUN: No Redis changes will be made. Only counts and key mappings will be shown."
fi
echo "This will:"
echo "1. Rename bucket keys ending with _k8sw01/_k8sw02/_k8sw03"
echo "2. Update bucket_id and file_location fields"
echo "3. Update bucket_ids and buckets_new sets"
echo "4. Rename schema keys if present"

fix_redis_keys() {
    local pod="$1"
    echo ""
    echo "Running Redis fixup in pod: $pod"

    ssh "$MASTER_NODE" "kubectl -n it6g exec $pod -- sh -c '
        set -e
        tmpfile=\$(mktemp /tmp/redis_fix_XXXXXX)
        redis-cli --scan --pattern \"buckets:*_k8sw0[1-3]\" | while read -r key; do
            host=\$(echo \"\$key\" | cut -d: -f2)
            index=\$(echo \"\$key\" | cut -d: -f3)
            bucket_id=\${key#*:*:*:}

            case \"\$bucket_id\" in
                *_k8sw01) new_bucket_id=\${bucket_id%_k8sw01} ;;
                *_k8sw02) new_bucket_id=\${bucket_id%_k8sw02} ;;
                *_k8sw03) new_bucket_id=\${bucket_id%_k8sw03} ;;
                *) continue ;;
            esac

            new_key=\"buckets:\$host:\$index:\$new_bucket_id\"

            if [ \"$DRY_RUN\" = \"1\" ]; then
                echo \"WOULD FIX: \$key -> \$new_key\"
                echo \"\$key -> \$new_key\" >> \"\$tmpfile\"
                continue
            fi

            if [ \"\$(redis-cli exists \"\$new_key\")\" -ne 0 ]; then
                echo \"SKIP: target key exists: \$new_key\"
                continue
            fi

            file_location=\$(redis-cli hget \"\$key\" file_location)
            new_file_location=\$(echo \"\$file_location\" | sed -E \"s/_k8sw0[1-3]\\.parquet$/.parquet/; s/\\/k8sw0[1-3]\\//\\//g\")

            redis-cli hset \"\$key\" bucket_id \"\$new_bucket_id\" file_location \"\$new_file_location\" >/dev/null
            redis-cli rename \"\$key\" \"\$new_key\"

            redis-cli srem \"bucket_ids:\$host:\$index\" \"\$bucket_id\" >/dev/null
            redis-cli sadd \"bucket_ids:\$host:\$index\" \"\$new_bucket_id\" >/dev/null

            redis-cli srem \"buckets_new:\$host:\$index\" \"\$bucket_id\" >/dev/null
            redis-cli sadd \"buckets_new:\$host:\$index\" \"\$new_bucket_id\" >/dev/null

            schema_key=\"schema:\$host:\$index:\$bucket_id\"
            new_schema_key=\"schema:\$host:\$index:\$new_bucket_id\"
            if [ \"\$(redis-cli exists \"\$schema_key\")\" -ne 0 ]; then
                redis-cli rename \"\$schema_key\" \"\$new_schema_key\" >/dev/null
            fi

            echo \"FIXED: \$key -> \$new_key\"
            echo \"\$key -> \$new_key\" >> \"\$tmpfile\"
        done

        echo \"--- Summary for pod: $pod ---\"
        if [ -s \"\$tmpfile\" ]; then
            echo \"Total keys changed: \$(wc -l < \"\$tmpfile\")\"
            echo \"Changed keys:\"
            cat \"\$tmpfile\"
        else
            echo \"No keys changed\"
        fi
        rm -f \"\$tmpfile\"
    '"
}

if [ -n "$REDIS_PROD_POD" ]; then
    fix_redis_keys "$REDIS_PROD_POD"
fi

if [ -n "$REDIS_DEV_POD" ]; then
    fix_redis_keys "$REDIS_DEV_POD"
fi

echo ""
echo "=== Phase 4: Running and Verification ==="
echo ""

echo "Check how many files remain that need to be renamed:"
echo ""

for node in "${WORKER_NODES[@]}"; do
    echo "Checking $node for remaining files..."

    ssh "$node" "bash -c '
        count=0
        for env in /data /data-dev; do
            if [ -d \"\$env\" ]; then
                count=\$((count + \$(find \"\$env\" \\( -path \"*/query_cache/*\" -o -path \"*/query_temp_cache/*\" \\) -prune -o -path \"*/buckets/*.parquet\" -name \"*_$node.parquet\" -print 2>/dev/null | wc -l)))
            fi
        done
        if [ \$count -eq 0 ]; then
            echo \"  ✓ No remaining files need renaming on $node\"
        else
            echo \"  \$count file(s) would still need renaming on $node\"
        fi
    '"
done


echo ""
echo "=== Summary ==="
echo ""
echo "✓ Phase 1: File renaming completed for all worker nodes"
echo "✓ Phase 2: Redis pod discovery completed:"

if [ -n "$REDIS_PROD_POD" ]; then
    echo "  - PROD Redis: $REDIS_PROD_POD"
fi

if [ -n "$REDIS_DEV_POD" ]; then
    echo "  - DEV Redis: $REDIS_DEV_POD"
fi
