#!/usr/bin/env bash
# Runs the S3, Kafka and OKF sinks against real stores: starts RustFS and
# Apache Kafka (compose/stores.yml), runs the storesTest task, which also stops
# and starts them while the core delivers, and removes them again.
# Requires Docker with compose. STORES_S3_PORT (9000), STORES_KAFKA_PORT (9092)
# and STORES_KAFKA_SASL_PORT (9094) are the ports on this machine. Arguments go
# to Gradle.
# Usage: scripts/stores-test.sh [GRADLE_ARGUMENT...]
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
# The tests call docker compose on this stack too.
export COMPOSE_FILE="$PWD/compose/stores.yml"
export COMPOSE_PROJECT_NAME="stores-test-$$"
cleanup() {
  result=$?
  trap - EXIT
  if (( result != 0 )); then docker compose logs --no-color --tail 60 >&2 || true; fi
  docker compose down --volumes --timeout 10 || result=1
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
docker compose up --detach --wait --wait-timeout 120
./gradlew :grpc-integration-sinks:storesTest "$@"
