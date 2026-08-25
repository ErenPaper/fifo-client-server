#!/usr/bin/env bash
# Minimal end-to-end smoke test for pipebus, no manual typing required:
#   1. start the broker
#   2. open a listener subscribed to "news" that records what it receives
#   3. publish a message to "news"
#   4. show the listener got it, then tear everything down
set -euo pipefail
cd "$(dirname "$0")/.."

./pipebus-broker & BROKER=$!
trap 'kill $BROKER 2>/dev/null || true; kill ${LISTENER:-} 2>/dev/null || true' EXIT
sleep 0.3

OUT=$(mktemp)
# a listener: subscribe to "news", then sit idle so the broker can push to it
{ printf 'sub news\n'; sleep 1.5; } | ./pipebus-client >"$OUT" & LISTENER=$!
sleep 0.5

./pipebus-client --pub news "hello over named pipes"
sleep 0.7

echo "----- listener received -----"
grep -o 'MSG .*' "$OUT" || { echo "FAIL: no message delivered"; exit 1; }
echo "-----------------------------"
echo "OK"
rm -f "$OUT"
