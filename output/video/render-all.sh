#!/usr/bin/env bash
cd "$(dirname "$0")"
for id in tithe monthly guest projects checkin kids apologies churchlife scan visitor cash pastor money plan what; do
  node --experimental-websocket render-short.mjs "$id" 2>&1 | tail -1
done
echo ALL DONE
