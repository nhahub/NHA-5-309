#!/usr/bin/env bash
# One-shot: create the lake directories in HDFS and upload the CSVs mounted at /data (idempotent).
set -euo pipefail
echo "waiting for HDFS ..."
until hdfs dfs -ls / >/dev/null 2>&1; do sleep 3; done
hdfs dfsadmin -safemode wait
for d in raw cleaned analytics staging checkpoints stream; do hdfs dfs -mkdir -p "/supply-chain/$d"; done
for d in raw cleaned; do
  if ls /data/$d/*.csv >/dev/null 2>&1; then hdfs dfs -put -f /data/$d/*.csv "/supply-chain/$d/"; else echo "no CSV in /data/$d (skipped)"; fi
done
hdfs dfs -chmod -R 777 /supply-chain
hdfs dfs -ls -R /supply-chain | head -40
