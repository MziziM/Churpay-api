# Churpay × DaVinci AI — Full Production Guide

Complete script, generation prompts, and the exact pictures to overlay.
Based on what went wrong in the first generation: garbled text ("Tine - Offering", "Paytast"), an invented "C" logo, and dollar/yen signs. The rules below prevent all three.

---

## Part 1 — The 5 Golden Rules for DaVinci AI

1. **Generate ONE scene per clip (5–10s each), not a montage.** You get better quality, and you can regenerate a single bad scene without losing the rest.
2. **Never let the AI create text, logos, or UI.** End every prompt with:
   > *No on-screen text, no captions, no logos, no words, no numbers, no currency symbols anywhere in the frame.*
   AI text is always garbled. You add all text, logos and app screens yourself in the editor.
3. **Phone/tablet screens must be BLANK.** Ask for "phone with a plain solid teal screen" — then overlay a real app screenshot on top in the editor (corner-pin it to the screen).
4. **Repeat the same style block in every prompt** so the scenes cut together as one film (block provided below).
5. **Say "South African" and "no money imagery"** where relevant — otherwise you get US churches and dollar bills.

### Reusable style block (paste at the end of EVERY prompt)

> Cinematic commercial style, shallow depth of field, warm natural light, teal and white color accents, South African setting, diverse Black South African people, 4K, smooth slow camera movement. No on-screen text, no captions, no logos, no words, no numbers, no currency symbols.

---

## Part 2 — Full Narration Script (~90 seconds, ~200 words)

Record this as one voiceover (ElevenLabs → search a South African English voice, or record it yourself). Pace ~140 words/min.

> Every week, churches across South Africa open their doors — and their members open their hearts. But behind every offering is a challenge: counting cash by hand, chasing paper records, and never quite knowing where the numbers stand.
>
> For members, giving should feel simple. And for leaders, running a church shouldn't mean drowning in admin.
>
> Meet Churpay — church giving, made simple. One platform where members give fast, and leaders run church smarter.
>
> With the Churpay app, members join their church with a simple code, choose a fund — tithe, offering, or a building project — and give in seconds, once-off or every month, through secure Paystack checkout. Every gift comes with an instant receipt and a full giving history.
>
> For churches, Churpay is a complete operating system. Register in five quick steps, and watch giving arrive on a real-time finance dashboard. Approve Sunday's cash count, track services, people and care — and let funds settle straight into your church's own bank account, with statements and reports ready when you need them.
>
> Churpay. Give fast. Run church smarter. Get started today — secured by Churpay, powered by Paystack.

---

## Part 3 — Scene-by-Scene: DaVinci Prompt + Pictures You Add

### Scene 1 — Hook (0:00–0:12)
**Narration:** "Every week, churches across South Africa open their doors — and their members open their hearts. But behind every offering is a challenge..."
**DaVinci prompt:** *Sunday morning worship service inside a South African church, sunlight streaming through windows onto a joyful congregation singing, slow dolly forward down the aisle. Cut to a woven offering basket passing along a pew, hands gently placing folded envelopes inside.* + style block
**You add:** nothing — let the footage breathe. (Optional: small corner watermark `app-store-assets/churpay-wordmark-2048.png` at 60% opacity.)

### Scene 2 — Problem (0:12–0:25)
**Narration:** "...counting cash by hand, chasing paper records... For members, giving should feel simple. And for leaders, running a church shouldn't mean drowning in admin."
**DaVinci prompt:** *Church office after a service: two tired volunteers at a desk sorting piles of paper envelopes and handwritten ledger books, stacks of documents, slightly desaturated moody lighting, overhead angle.* + style block. **Important:** ask for *paper envelopes and ledgers*, NOT cash — this avoids AI-generated dollar bills.
**You add:** text overlay in editor — "Manual counting. Paper records. No visibility." (white Codec Pro Bold, appears word-group by word-group).

### Scene 3 — Solution Reveal (0:25–0:35)
**Narration:** "Meet Churpay — church giving, made simple. One platform where members give fast, and leaders run church smarter."
**DaVinci prompt:** *A single smartphone standing upright in a bright white studio, plain solid teal screen, soft light sweep passing across, slow elegant camera orbit, premium product launch aesthetic.* + style block
**You add:**
- Your splash screenshot corner-pinned onto the blank screen — take it from the app, or use `Brand ID/churpay (1024 x 1024 px)trans.png` centered on a teal frame
- Logo overlay beside the phone: `app-store-assets/churpay-wordmark-2048.png`
- Text: "Church giving, made simple."

### Scene 4 — Members: Join (0:35–0:43)
**Narration:** "With the Churpay app, members join their church with a simple code..."
**DaVinci prompt:** *Young South African woman on a bright living-room couch holding her phone with a plain solid teal screen, smiling as she taps, over-the-shoulder angle, morning light.* + style block
**You add:** real screenshot of the **Find your church / Join code** screen (GFC-DEMO) pinned onto her phone screen. Text overlay: "Join with your church code".

### Scene 5 — Members: Give (0:43–0:52)
**Narration:** "...choose a fund — tithe, offering, or a building project — and give in seconds... through secure Paystack checkout."
**DaVinci prompt:** *Macro close-up of a thumb tapping a large teal button on a phone with a plain white screen, crisp modern fintech commercial style. Then: a man in a church parking lot glancing at his phone and smiling before walking toward the church entrance.* (generate as two clips) + style block
**You add:** real **Give screen** screenshot (fund chips + amount + "Pay with Paystack" button) pinned to the phone. Text: "Tithe · Offering · Projects".

### Scene 6 — Members: Receipts (0:52–0:58)
**Narration:** "Every gift comes with an instant receipt and a full giving history."
**DaVinci prompt:** *Phone resting on a wooden table next to a coffee cup, plain white screen, gentle push-in, soft daylight.* + style block
**You add:** real **receipt + History tab** screenshots sliding up on the screen. Text: "Instant receipts. Full history."

### Scene 7 — Churches: Onboard (0:58–1:06)
**Narration:** "For churches, Churpay is a complete operating system. Register in five quick steps..."
**DaVinci prompt:** *A pastor and church administrator side by side at a laptop in a warm modern church office, pointing at the blank white screen and nodding, optimistic mood.* + style block
**You add:** screenshot of the **onboarding wizard** (churpay-web `/onboarding`, "Join Churpay · Step 3 of 5") pinned to the laptop. Text: "Church · You · Get paid · Verify · Review".

### Scene 8 — Churches: Dashboard (1:06–1:15)
**Narration:** "...watch giving arrive on a real-time finance dashboard. Approve Sunday's cash count, track services, people and care..."
**DaVinci prompt:** *Over-the-shoulder shot of a pastor holding a tablet with a plain solid dark screen in a church office, subtle head nod, shallow focus, sleek professional.* + style block
**You add:** real **Finance dashboard** screenshot (THIS MONTH figure, bar chart, Sunday's cash count) pinned to the tablet. If pinning to a moving tablet is hard, do what I did in the fixed cut: blur the screen and float a flat dashboard card on top.

### Scene 9 — Churches: Settlement (1:15–1:22)
**Narration:** "...let funds settle straight into your church's own bank account, with statements and reports ready when you need them."
**DaVinci prompt:** *Abstract elegant animation: streams of glowing teal light particles flowing from many small points across a dark background, converging into a classical bank building silhouette outlined in teal neon light.* + style block. **Critical:** add *"no dollar signs, no currency symbols, no coins, no banknotes"* — this is the shot that generated $ signs last time.
**You add:** text overlay "Funds settle to your church bank."

### Scene 10 — CTA (1:22–1:31)
**Don't generate this one.** AI will mangle your logo again. Build it in the editor: white background, your logo, tagline, button.
**You add:**
- `app-store-assets/churpay-wordmark-2048.png` centered
- "Give fast. Run church smarter." (Codec Pro Bold, black)
- Teal rounded button: "Get started today"
- Small line: "Secured by Churpay · powered by Paystack"
- (Or reuse the final 1.7s of my `churpay_promo_fixed.mp4` / the CTA scene from `churpay_story_explainer.mp4`.)

---

## Part 4 — Pictures Checklist

**From your repo (ready now):**

| Asset | File | Use |
|---|---|---|
| Wordmark (hi-res) | `app-store-assets/churpay-wordmark-2048.png` | corner watermark, reveal, CTA |
| Mark only | `app-store-assets/churpay-mark-2048.png` / `churpay-mark.svg` | app icon moments, bug top-right |
| Transparent logo | `Brand ID/churpay (1024 x 1024 px)trans.png` | dark backgrounds |
| App icon | `app-store-assets/churpay-app-icon-1024.png` | phone home-screen shot |

**Screenshots to capture (phone: member app · browser: churpay-web):**

1. Splash / sign-in — "Welcome back to your church."
2. Find your church + Join code (use GFC-DEMO)
3. Give screen — fund chips, amount, "Pay with Paystack"
4. Success + Churpay receipt
5. History tab
6. Onboarding wizard — "Join Churpay · Step 3 of 5" (Get paid step)
7. Pastor Finance screen — THIS MONTH + Sunday's cash count
8. A statement/export screen

Tip: capture at highest resolution, light mode, with **demo data only** (no real member names or amounts).

**Optional extras:** real photos of a partner church exterior/congregation (with permission) — one real shot mixed in raises trust more than any AI footage.

---

## Part 5 — Assembly in DaVinci Resolve

1. Lay the voiceover on the timeline first; cut clips to match its rhythm.
2. Corner-pin screenshots onto blank screens (Fusion > Planar Tracker for moving shots; static shots just need Transform).
3. Captions: auto-transcribe the VO, style white Codec Pro on a 70%-black rounded strip, bottom-center, max 2 lines.
4. Music: uplifting ~100 BPM corporate track, −12 dB under the voice, swell at Scene 3 and Scene 10.
5. Color: add a subtle teal tint to shadows across all clips so AI footage from different generations matches.
6. Export: 1080p (or 4K) 16:9 for YouTube; then a 9:16 crop for WhatsApp/TikTok with captions re-centered.
