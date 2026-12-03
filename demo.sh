#!/bin/bash
# usage: ./demo.sh offline   (or discover, p2p, conflict, e2e)
MODE=${1:-offline}
export RM_NODES="1@127.0.0.1:7001,2@127.0.0.1:7002,3@127.0.0.1:7003"
export RM_CLIENT_BIND=127.0.0.1

cargo build -q || exit 1
BIN=target/debug/rescue_mesh
[ -f "$BIN.exe" ] && BIN="$BIN.exe"

for i in 1 2 3; do
  RM_NODE_ID=$i $BIN node > /dev/null 2>&1 &
done
sleep 5

$BIN $MODE

# stop the nodes (the .exe needs taskkill, plain kill only works on Linux builds)
taskkill.exe /F /IM rescue_mesh.exe > /dev/null 2>&1
pkill -f "rescue_mesh node" 2>/dev/null
