#!/usr/bin/env bash
# End-to-end failure demo against the docker-compose cluster.
#   docker compose up -d --build && ./scripts/chaos-demo.sh
set -euo pipefail
GW=${GW:-http://localhost:8080}

echo "== writing 50 objects (half erasure-coded, half replicated)"
mkdir -p /tmp/chaos && for i in $(seq 1 50); do
  head -c $((RANDOM * 8 + 1)) /dev/urandom > /tmp/chaos/obj$i
  scheme=$([ $((i % 2)) -eq 0 ] && echo erasure || echo replicated)
  curl -fsS -X PUT --data-binary @/tmp/chaos/obj$i "$GW/objects/obj$i?scheme=$scheme" > /dev/null
done

echo "== killing two storage nodes at once"
docker compose kill node3 node6
sleep 3   # heartbeat notices, auto-repair starts

echo "== verifying every object byte-for-byte while 2 nodes are down"
bad=0
for i in $(seq 1 50); do
  curl -fsS "$GW/objects/obj$i" -o /tmp/chaos/got$i || { echo "read failed: obj$i"; bad=$((bad+1)); continue; }
  cmp -s /tmp/chaos/obj$i /tmp/chaos/got$i || { echo "MISMATCH obj$i"; bad=$((bad+1)); }
done
echo "failed or corrupt reads: $bad / 50"

echo "== cluster status"
curl -fsS "$GW/cluster"; echo
echo "== explicit scrub (re-reads and checksums every shard)"
curl -fsS -X POST "$GW/admin/repair?scrub=true"; echo
