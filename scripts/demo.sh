#!/usr/bin/env bash
# End-to-end demo: 3 real processes, real TCP, real WAL on disk.
# Writes data, SIGKILLs the leader, shows the data survives, restarts the node.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o bin/ ./cmd/...
DATA=$(mktemp -d); PIDS=()
CLUSTER='n1=127.0.0.1:7001@127.0.0.1:8001,n2=127.0.0.1:7002@127.0.0.1:8002,n3=127.0.0.1:7003@127.0.0.1:8003'
trap 'kill "${PIDS[@]}" 2>/dev/null || true; rm -rf "$DATA"' EXIT

start() { # id index
  ./bin/raftkvd -id "$1" -data "$DATA" -cluster "$CLUSTER" -log-level warn 2>>"$DATA/$1.log" &
  PIDS[$2]=$!
}
leader_port() {
  for p in 8001 8002 8003; do
    curl -s --max-time 1 "127.0.0.1:$p/v1/status" 2>/dev/null | grep -q '"role":"leader"' && { echo "$p"; return; }
  done
}
wait_leader() { for _ in $(seq 50); do [ -n "$(leader_port)" ] && return; sleep 0.2; done; echo "no leader" >&2; exit 1; }

echo "== starting 3 nodes"
start n1 0; start n2 1; start n3 2
wait_leader
L=$(leader_port); echo "leader is on :$L"

echo "== writes (sent to a follower; curl -L follows the 307 redirect to the leader)"
for i in 1 2 3; do curl -sL -X PUT -d "value-$i" "127.0.0.1:8001/v1/kv/key$i"; done
curl -sL 127.0.0.1:8002/v1/kv/key2; echo

echo "== kill -9 the leader (:$L)"
IDX=$((L - 8001)); kill -9 "${PIDS[$IDX]}"; wait "${PIDS[$IDX]}" 2>/dev/null || true
sleep 0.5; wait_leader
NL=$(leader_port); echo "new leader is on :$NL"
for p in 8001 8002 8003; do [ "$p" != "$L" ] && SURV=$p; done
echo "key1 -> $(curl -sL 127.0.0.1:$SURV/v1/kv/key1)   (data survived)"
curl -sL -X PUT -d "written-during-outage" "127.0.0.1:$SURV/v1/kv/key4"

echo "== restart the dead node: it recovers from its WAL and catches up"
start "n$((IDX + 1))" "$IDX"
sleep 2
echo "stale read from restarted node: key4 -> $(curl -s "127.0.0.1:$L/v1/kv/key4?stale=true")"
echo "== status"; curl -s "127.0.0.1:$L/v1/status"; echo
echo "== OK"
