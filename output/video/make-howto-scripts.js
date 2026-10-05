// node make-howto-scripts.js → howtos/VOICEOVER-SCRIPTS.txt and howtos/YOUTUBE-DESCRIPTIONS.txt
global.window = {};
require("./howto-spec.js");
const fs = require("fs");
const INTRO = 6, OUTRO = 5.5;
const clock = (s) => `${Math.floor(s / 60)}:${String(Math.floor(s % 60)).padStart(2, "0")}`;
let vo = "CHURPAY HOW-TO VIDEOS · VOICEOVER SCRIPTS (for CapCut)\n\nHOW TO RECORD\n- In CapCut: open the video, tap Audio > Voiceover, and read each line when its step appears (times below).\n- Friendly and clear, like showing a church member on your own phone. Quiet room, phone close.\n- Each step stays on screen as long as its line needs. If you read slower, stretch that part of the video in CapCut (select it > Speed, or Split and drag), or read a little faster.\n- The opening (0:00) and closing lines can be read over the title and end cards.\n- Export 1080p (1920 x 1080). Upload the -youtube file to YouTube.\n";
let yt = "CHURPAY HOW-TO VIDEOS · YOUTUBE TITLES AND DESCRIPTIONS\n\nTip: put them all in one YouTube playlist called \"Churpay how-to\", and link the playlist from churpay.com.\n";
for (const [id, h] of Object.entries(window.HOWTOS)) {
  const durOf = (s) => s.dur || Math.max(6, Math.min(13, Math.round(((s.say || '').split(/\s+/).length / 2.5 + 1.6) * 2) / 2));
  let at = INTRO; const times = h.steps.map((s) => { const a = at; at += durOf(s); return a; });
  const len = at + OUTRO;
  vo += `\n\n========================================\n${h.title.toUpperCase()}\nFile: churpay-${id}-youtube.mp4 · ${clock(len)} · for ${h.audience}\n\n`;
  vo += `0:00  [Title card: ${h.title}]\n       "${h.title}. Here's how, in ${h.steps.length} simple steps."\n`;
  h.steps.forEach((s, i) => { vo += `${clock(times[i])}  [Step ${i + 1}: ${s.title}]\n       "${s.say}"\n`; });
  vo += `${clock(at)}  [End card: ${h.outroTitle || "That's it"} · ${h.outroLink || "churpay.com/app"}]\n       "${h.outroTitle ? h.outroTitle + "." : "That's it."} ${(h.outroSmall || "Get the Churpay app at")} ${(h.outroLink || "churpay.com/app").replace(/\./g, " dot ").replace(/\//g, " slash ")}."\n`;
  const link = h.outroLink || "churpay.com/app";
  yt += `\n\n========================================\nTITLE: ${h.title} | Churpay\n\nDESCRIPTION:\n${h.title}, step by step, in under ${Math.ceil(len / 60)} minute${Math.ceil(len / 60) === 1 ? "" : "s"}.\n\n${h.steps.map((s, i) => `${i + 1}. ${s.title}`).join("\n")}\n\n${/church/i.test(h.audience) || /admin|pastor/i.test(h.audience) ? `Bring your church onto Churpay: https://churpay.com/onboarding\nBook a demo: https://churpay.com/book-demo` : `Get the Churpay app: https://churpay.com/app\nAsk your church for its join code.`}\nMore how-to videos: (your playlist link)\n\n#Churpay #ChurchGiving #ChurchAdmin #SouthAfrica\n\nFILE: churpay-${id}-youtube.mp4 · THUMBNAIL: churpay-${id}-thumb.jpg\n`;
}
fs.mkdirSync("howtos", { recursive: true });
fs.writeFileSync("howtos/VOICEOVER-SCRIPTS.txt", vo);
fs.writeFileSync("howtos/YOUTUBE-DESCRIPTIONS.txt", yt);
console.log("scripts and descriptions for", Object.keys(window.HOWTOS).length, "videos");
