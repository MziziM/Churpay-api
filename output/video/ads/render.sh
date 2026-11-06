#!/bin/bash
# Renders every post in posts.js (or the ids given) to out/<id>.png at 1080x1350.
cd "$(dirname "$0")"; mkdir -p out
ids="$@"; [ -z "$ids" ] && ids=$(grep -o "id:'[^']*'" posts.js | cut -d"'" -f2)
for id in $ids; do
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless=new --disable-gpu --allow-file-access-from-files --hide-scrollbars --virtual-time-budget=3000 --window-size=1080,1350 --screenshot="$PWD/out/$id.png" "file://$PWD/ad.html?id=$id" 2>/dev/null
done
