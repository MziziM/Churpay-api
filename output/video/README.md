# Churpay videos

The standard for Churpay's videos (founder, 2026-10-05). All screens use Demo Church data only.

| What | Template | Storyboards | Build |
|---|---|---|---|
| YouTube overview (16:9, 2:53) | `scenes.html` | inside `scenes.html` | `render-scenes.mjs`, then `build-video.sh` |
| Short videos, TikTok and WhatsApp (9:16) | `short.html` | `shorts-spec.js` | `node --experimental-websocket render-short.mjs <id>` |
| YouTube how-tos (16:9) | `howto.html` | `howto-spec.js` | `node --experimental-websocket render-howto.mjs <id>` |
| New-look launch film (16:9 + 9:16, 68 s, with music), real screenshots | `newlook-launch/film-real.html` | timeline inside it; screens in `newlook-launch/real/` (Android emulator, `capture-portal.mjs`, card machine web build via `capture-card.mjs`); original music from `music.py` (no samples) | serve `newlook-launch` on :8765; `python3 music.py 68 64.9 music-wide.wav` (tall: `67 63.9 music-tall.wav`); then `FILM=film-real.html MUSIC=music-wide.wav node --experimental-websocket render.mjs wide` (or `tall`) from `newlook-launch` |
| Thumbnails and covers | `thumb.html` | inside `render-thumbs.mjs` | `node --experimental-websocket render-thumbs.mjs` |
| Voiceover scripts | | | `node make-scripts.js`, `node make-howto-scripts.js` |

## Screens

`shots/` holds the captured screens. `shots/boxes.json` records where each label sits on each screen, so the rings can find the button to highlight.

- **Member, kiosk and pastor screens:** taken from the locked prototypes by `shots-proto.mjs`. That script also makes them match the real app: no "Bring a guest", only Stop on recurring plans, and no PayShap.
- **Portal screens:** taken from the local harness by `shots-portal*.mjs`.
- **The church registration steps:** taken from churpay.com/onboarding by `shots-site.mjs`. Nothing is submitted.

Before captioning a prototype screen, check the label exists in App.js.
