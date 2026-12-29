#!/usr/bin/env bash
# Run inside the master container, with a fresh output directory per invocation.
set -euo pipefail
cd /workspace
export PYTHONPATH=/workspace
batch=20261222T212424_4fff9eb8
source_dir=${1:-/workspace/ingestion/staging/context}
if [[ ! -f "$source_dir/SHA256SUMS.txt" ]]; then
    echo "Run python -m ingestion.collect_context on the host first, or pass /workspace/Dataset/context for offline mode." >&2
    exit 1
fi
out=$(mktemp -d /tmp/ship.XXXXXXXX)
echo "Run directory: $out"
hdfs dfsadmin -safemode wait
if ! hdfs dfs -test -d /lakehouse/silver/silver_ship_events/_delta_log; then
    python3 -m ingestion --resume "$batch" --hdfs
    spark-submit processing/bronze_to_silver/job.py --batch-id "$batch" --mode init
fi
version=${SILVER_VERSION:-0}
spark-submit processing/silver_to_gold/job.py --silver-version "$version" --snapshot-dir "$out/snapshot"
spark-submit processing/silver_to_gold/verify_gold.py --silver-version "$version"
python3 -m ingestion.context "$source_dir" --hdfs
spark-submit processing/context.py --yarn --source "$source_dir" --snapshot "$out/snapshot"
echo "SNAPSHOT=$out/snapshot"
