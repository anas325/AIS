#!/usr/bin/env bash
# Run the compose stack with the Azure override. Used by ais-stack.service and by hand:
#   infra/azure/stack.sh up | stop | down | ps | logs [svc] | pull | <any docker compose args>
# Always-on profiles: apps (producer, consumer) and streaming (spark-stream).
# Extra profiles for one session: PROFILES="tools notebooks" infra/azure/stack.sh up
set -euo pipefail
cd "$(dirname "$0")/../.."

profiles=(--profile apps --profile streaming)
for p in ${PROFILES:-}; do profiles+=(--profile "$p"); done

compose=(docker compose -f docker-compose.yml -f docker-compose.azure.yml "${profiles[@]}")

case "${1:-up}" in
  up)   shift || true; exec "${compose[@]}" up -d --build --remove-orphans "$@" ;;
  *)    exec "${compose[@]}" "$@" ;;
esac
