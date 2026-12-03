#!/bin/bash
# usage: ./demo.sh offline | discover | p2p | conflict | e2e   run one demo
#        ./demo.sh nodes [seconds]                              just run the 3 nodes (default 40 s)
# Put settings in front, e.g.: RM_FAIL_INJECT=1 RM_FAIL_PERIOD_S=8 RM_FAIL_MAX_S=3 ./demo.sh nodes 40
MODE=${1:-offline}
taskkill.exe -F -IM rescue_mesh.exe > /dev/null 2>&1
export RM_NODES="1@127.0.0.1:7001,2@127.0.0.1:7002,3@127.0.0.1:7003"
export RM_CLIENT_BIND=127.0.0.1

cargo build -q 2>/dev/null || { cargo build 2>&1 | grep -E "^error" -A8; exit 1; }
BIN=target/debug/rescue_mesh
[ -f "$BIN.exe" ] && BIN="$BIN.exe"

mkdir -p demo_logs
for i in 1 2 3; do
  RM_NODE_ID=$i $BIN node > demo_logs/node$i.log 2>&1 &
done
sleep 5

if [ "$MODE" = "nodes" ]; then
  sleep "${2:-40}"
  grep -h "^FAILINJECT" demo_logs/node1.log
else
  $BIN $MODE
fi

sleep "${RM_SETTLE_S:-0}"
taskkill.exe -F -IM rescue_mesh.exe > /dev/null 2>&1
pkill -f "rescue_mesh node" 2>/dev/null
