#!/usr/bin/env bash
# Builds churpay-overview.mp4 from frames/scene-NN.png: each scene drifts in slowly, scenes cross-fade.
set -euo pipefail
cd "$(dirname "$0")"
D=(6 9 11 10 11 10 11 10 11 11 11 10 10 10 11 10 12 9)
FADE=0.6
FPS=30
for i in "${!D[@]}"; do
  n=$(printf "%02d" "$i"); d=${D[$i]}; frames=$((d*FPS))
  ffmpeg -loglevel error -y -loop 1 -framerate $FPS -t "$d" -i "frames/scene-$n.png" \
    -vf "scale=3840:2160:flags=lanczos,zoompan=z='1+0.035*on/${frames}':d=${frames}:x='iw/2-(iw/zoom/2)':y='ih/2-(ih/zoom/2)':s=1920x1080:fps=${FPS},format=yuv420p" \
    -frames:v "$frames" -c:v libx264 -preset medium -crf 16 "clips/c$n.mp4"
done
# cross-fade chain
inputs=(); for i in "${!D[@]}"; do inputs+=(-i "clips/c$(printf "%02d" "$i").mp4"); done
filter=""; prev="0:v"; offset=0
for ((i=1; i<${#D[@]}; i++)); do
  offset=$(python3 -c "print(round(${offset} + ${D[$((i-1))]} - ${FADE}, 3))")
  out="v$i"; filter+="[${prev}][${i}:v]xfade=transition=fade:duration=${FADE}:offset=${offset}[${out}];"; prev="$out"
done
filter+="[${prev}]format=yuv420p[vout]"
ffmpeg -loglevel error -y "${inputs[@]}" -f lavfi -i anullsrc=channel_layout=stereo:sample_rate=48000 \
  -filter_complex "$filter" -map "[vout]" -map "${#D[@]}:a" -shortest -c:v libx264 -preset slow -crf 18 -profile:v high -r $FPS -c:a aac -b:a 128k -movflags +faststart churpay-overview.mp4
ffprobe -v error -show_entries format=duration -of csv=p=0 churpay-overview.mp4
