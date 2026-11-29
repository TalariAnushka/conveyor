#!/usr/bin/env bash
# Chaos demo: enqueue slow jobs, SIGKILL a worker mid-flight, prove nothing is lost.
# Run with the compose stack up:  ./scripts/chaos.sh
set -euo pipefail
API=${API:-http://localhost:8080}
N=${N:-60}
# On a deployment with ADMIN_TOKEN set, pass TOKEN=... ; COMPOSE_DIR is where docker-compose.yml lives.
AUTH=()
[ -n "${TOKEN:-}" ] && AUTH=(-H "Authorization: Bearer $TOKEN")
cd "${COMPOSE_DIR:-.}"

echo "==> enqueueing $N jobs that each take 4s"
ids=()
for i in $(seq 1 "$N"); do
  ids+=("$(curl -s "${AUTH[@]}" -XPOST "$API/v1/jobs" -d '{"type":"sleep","payload":{"ms":4000}}' | jq -r .id)")
done
sleep 1
curl -s "$API/v1/queues" | jq -c '.queues[] | select(.queue=="default")'

victim=$(docker compose ps -q worker | head -1)
echo "==> kill -9 worker container ${victim:0:12} while it holds leases"
docker kill --signal KILL "$victim" >/dev/null

echo "==> waiting for the reaper to reclaim expired leases (visibility timeout 15s)"
while :; do
  q=$(curl -s "$API/v1/queues" | jq '.queues[] | select(.queue=="default")')
  echo "   $(echo "$q" | jq -c .)"
  [ "$(echo "$q" | jq '.ready+.delayed+.inflight')" = "0" ] && break
  sleep 3
done

echo "==> final state of the $N jobs"
for id in "${ids[@]}"; do curl -s "$API/v1/jobs/$id"; done \
  | jq -s '{total: length, by_status: (group_by(.status) | map({(.[0].status): length}) | add),
            retried_after_crash: map(select(.attempts > 1)) | length}'
docker compose up -d worker >/dev/null   # bring the dead replica back
