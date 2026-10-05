#!/usr/bin/env bash
cd "$(dirname "$0")"
for id in monthly checkin; do node --experimental-websocket render-short.mjs "$id" 2>&1 | tail -1; node --experimental-websocket render-howto.mjs "$id" 2>&1 | tail -1; done
echo FIXED DONE
