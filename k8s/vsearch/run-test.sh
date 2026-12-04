#!/usr/bin/env bash
# Builds the shaded jar, copies it to HDFS on the test cluster and (re)submits the vsearch job.
set -euo pipefail
cd "$(dirname "$0")/../.."
mvn clean spotless:apply package -DskipTests
rclone --progress copyto target/gbif-spark-batch-*-shaded.jar test:/tmp/gbif-spark-batch-shaded.jar
kubectl --context test -n test delete -f k8s/vsearch/manifest-test.yaml --ignore-not-found
kubectl --context test -n test apply -f k8s/vsearch/manifest-test.yaml
