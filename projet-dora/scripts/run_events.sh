#!/usr/bin/env bash
# Lance le job Spark. Les arguments sont transmis au job :
#   scripts/run_events.sh --start-date 2026-01-01 --end-date 2026-01-31
set -euo pipefail
cd "$(dirname "$0")/.."

DEST="${DATALAKE:-/user/$(whoami)/datalake}"
rm -f dora.zip
(cd src && python3 -m zipfile -c ../dora.zip dora)

# 8 partitions de shuffle : adapté au Docker (2 vCores) ; à augmenter sur le cluster.
spark-submit \
  --master "${SPARK_MASTER:-yarn}" \
  --deploy-mode client \
  --conf "spark.sql.shuffle.partitions=${SHUFFLE_PARTITIONS:-8}" \
  --py-files dora.zip \
  jobs/build_events.py --base-path "$DEST" "$@"
