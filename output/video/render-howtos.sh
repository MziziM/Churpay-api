#!/usr/bin/env bash
cd "$(dirname "$0")"
for id in join give monthly checkin history apologies register door kids cash plan money pastor; do
  node --experimental-websocket render-howto.mjs "$id" 2>&1 | tail -1
done
echo ALL DONE
