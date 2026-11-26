#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
SOURCE_VIDEO="${1:-$ROOT_DIR/churpay_story_explainer.mp4}"
OUTPUT_VIDEO="${2:-$ROOT_DIR/churpay-web/public/assets/marketing/churpay-explainer-90s.mp4}"
NARRATION="$ROOT_DIR/marketing/video/churpay_90s/narration.txt"
MUSIC_LOOP="/Library/Audio/Apple Loops/Apple/01 Hip Hop/Epoch Ambient Piano.caf"
WORK_DIR="$(mktemp -d /private/tmp/churpay-90s.XXXXXX)"

cleanup() {
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

if [[ ! -f "$SOURCE_VIDEO" ]]; then
  echo "Missing visual master: $SOURCE_VIDEO" >&2
  exit 1
fi

if [[ ! -f "$MUSIC_LOOP" ]]; then
  echo "Missing Apple Loop used for the soundtrack: $MUSIC_LOOP" >&2
  exit 1
fi

mkdir -p "$(dirname "$OUTPUT_VIDEO")"

# Tessa is macOS's South African English voice. The rate places the final line
# over the CTA while leaving a short, intentional logo hold at the end.
VOICE_TEXT="$(tr '\n' ' ' < "$NARRATION")"
say -v Tessa -r 142 -o "$WORK_DIR/voiceover.aiff" "$VOICE_TEXT"

# The macOS speech service can occasionally return an empty AIFF while it is
# warming up. Retry once and stop instead of silently producing a mute export.
if (( $(wc -c < "$WORK_DIR/voiceover.aiff") < 1000000 )); then
  sleep 0.5
  say -v Tessa -r 142 -o "$WORK_DIR/voiceover.aiff" "$VOICE_TEXT"
fi
if (( $(wc -c < "$WORK_DIR/voiceover.aiff") < 1000000 )); then
  echo "Voiceover synthesis did not produce a complete track." >&2
  exit 1
fi

# Loop a restrained ambient piano bed and shape it for unobtrusive voiceover use.
ffmpeg -hide_banner -loglevel warning -y \
  -stream_loop -1 -i "$MUSIC_LOOP" \
  -t 91 \
  -af "highpass=f=90,lowpass=f=9000,volume=0.16,afade=t=in:st=0:d=2.5,afade=t=out:st=86:d=5" \
  -ar 48000 -ac 2 "$WORK_DIR/music.wav"

# Preserve the approved visual master, duck the music beneath narration, and
# normalize the complete mix for clear playback on phones, laptops, and TVs.
ffmpeg -hide_banner -loglevel warning -y \
  -i "$SOURCE_VIDEO" \
  -i "$WORK_DIR/voiceover.aiff" \
  -i "$WORK_DIR/music.wav" \
  -filter_complex "[1:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,adelay=700|700,highpass=f=85,lowpass=f=12500,acompressor=threshold=0.09:ratio=3:attack=8:release=180:makeup=1.25,asplit=2[voice][key];[key]apad=whole_dur=91[keypad];[2:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo[music];[music][keypad]sidechaincompress=threshold=0.025:ratio=8:attack=20:release=450[ducked];[voice][ducked]amix=inputs=2:duration=longest:normalize=0,apad=whole_dur=91,loudnorm=I=-16:TP=-1.5:LRA=8[audio]" \
  -map 0:v:0 -map "[audio]" \
  -c:v copy -c:a aac -b:a 192k -ar 48000 \
  -t 91 -movflags +faststart "$OUTPUT_VIDEO"

echo "Created $OUTPUT_VIDEO"
