// node --experimental-websocket render-short.mjs <id> [stills]  → howtos/<id>-youtube.mp4 + -small.mp4, or stills sheet
import fs from "node:fs";
import { execFileSync } from "node:child_process";
import { browser } from "./cdp.mjs";
const [id, mode] = process.argv.slice(2);
const SPRITE = fs.readFileSync("/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/illustrations-sunset.svg.html", "utf8");
const dir = `howto-frames/${id}`; fs.rmSync(dir, { recursive: true, force: true }); fs.mkdirSync(dir, { recursive: true }); fs.mkdirSync("howtos", { recursive: true });
const b = await browser({ port: 9341 + Math.floor(Math.random() * 400) });
await b.size(1920, 1080, 1);
await b.go(`file:///Users/mzizimzwakhe/Documents/Churpay-demo/output/video/howto.html?v=${id}`, 2500);
await b.js(`document.getElementById('sprite').innerHTML = ${JSON.stringify(SPRITE)}; 1`);
await b.js("document.fonts.ready.then(()=>Promise.all([...document.images].map(im=>im.complete?1:new Promise(r=>{im.onload=im.onerror=r}))))");
await b.sleep(500);
const len = await b.js("window.VIDEO_LENGTH");
const FPS = 30;
const times = mode === "stills" ? await b.js("[3].concat(HOWTOS[new URLSearchParams(location.search).get('v')].steps.map((s)=>s.at + 2.4))") : Array.from({ length: Math.round(len * FPS) }, (_, i) => i / FPS);
let i = 0;
for (const t of times) {
  await b.js(`render(${t})`);
  const r = await b.send("Page.captureScreenshot", { format: "jpeg", quality: 92 });
  fs.writeFileSync(`${dir}/f${String(i).padStart(4, "0")}.jpg`, Buffer.from(r.data, "base64")); i++;
}
await b.close();
if (mode === "stills") {
  execFileSync("ffmpeg", ["-loglevel", "error", "-y", "-framerate", "1", "-i", `${dir}/f%04d.jpg`, "-vf", "scale=640:-1,tile=3x3", "-frames:v", "1", `howtos/${id}-stills.png`]);
  console.log(`stills ${i} -> howtos/${id}-stills.png`);
} else {
  execFileSync("ffmpeg", ["-loglevel", "error", "-y", "-framerate", String(FPS), "-i", `${dir}/f%04d.jpg`, "-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=48000", "-map", "0:v", "-map", "1:a", "-shortest", "-c:v", "libx264", "-preset", "slow", "-crf", "18", "-pix_fmt", "yuv420p", "-profile:v", "high", "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart", `howtos/churpay-${id}-youtube.mp4`]);
  execFileSync("ffmpeg", ["-loglevel", "error", "-y", "-i", `howtos/churpay-${id}-youtube.mp4`, "-vf", "scale=1280:720:flags=lanczos", "-c:v", "libx264", "-preset", "slow", "-crf", "26", "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "96k", "-movflags", "+faststart", `howtos/churpay-${id}-small.mp4`]);
  fs.rmSync(dir, { recursive: true, force: true });
  console.log(`video ${id} ${len}s`);
}
