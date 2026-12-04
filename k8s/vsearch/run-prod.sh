#!/usr/bin/env bash
# Builds the shaded jar, copies it to HDFS on the production cluster and (re)submits the vsearch job.
set -euo pipefail
cd "$(dirname "$0")/../.."
mvn clean spotless:apply package -DskipTests
rclone --progress copyto target/gbif-spark-batch-*-shaded.jar prod:/tmp/gbif-spark-batch-shaded.jar
kubectl --context production -n production delete -f k8s/vsearch/manifest-prod.yaml --ignore-not-found
kubectl --context production -n production apply -f k8s/vsearch/manifest-prod.yaml
