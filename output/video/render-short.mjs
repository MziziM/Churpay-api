// node --experimental-websocket render-short.mjs <id> [stills]  → shorts/<id>-tiktok.mp4 + -whatsapp.mp4, or stills sheet
import fs from "node:fs";
import { execFileSync } from "node:child_process";
import { browser } from "./cdp.mjs";
const [id, mode] = process.argv.slice(2);
const SPRITE = fs.readFileSync("/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/illustrations-sunset.svg.html", "utf8");
const dir = `short-frames/${id}`; fs.rmSync(dir, { recursive: true, force: true }); fs.mkdirSync(dir, { recursive: true }); fs.mkdirSync("shorts", { recursive: true });
const b = await browser({ port: 9341 + Math.floor(Math.random() * 400) });
await b.size(1080, 1920, 1);
await b.go(`file:///Users/mzizimzwakhe/Documents/Churpay-demo/output/video/short.html?v=${id}`, 2500);
await b.js(`document.getElementById('sprite').innerHTML = ${JSON.stringify(SPRITE)}; 1`);
await b.js("document.fonts.ready.then(()=>Promise.all([...document.images].map(im=>im.complete?1:new Promise(r=>{im.onload=im.onerror=r}))))");
await b.sleep(500);
const len = await b.js("window.VIDEO_LENGTH");
const FPS = 30;
const times = mode === "stills" ? await b.js("SHORTS[new URLSearchParams(location.search).get('v')].scenes.map((s)=>s.at + Math.min(2.4, (s.dur||4.4)*0.55))") : Array.from({ length: Math.round(len * FPS) }, (_, i) => i / FPS);
let i = 0;
for (const t of times) {
  await b.js(`render(${t})`);
  const r = await b.send("Page.captureScreenshot", { format: "jpeg", quality: 92 });
  fs.writeFileSync(`${dir}/f${String(i).padStart(4, "0")}.jpg`, Buffer.from(r.data, "base64")); i++;
}
await b.close();
if (mode === "stills") {
  const inputs = []; for (let k = 0; k < i; k++) inputs.push("-i", `${dir}/f${String(k).padStart(4, "0")}.jpg`);
  const f = Array.from({ length: i }, (_, k) => `[${k}]scale=240:-1[s${k}]`).join(";") + ";" + Array.from({ length: i }, (_, k) => `[s${k}]`).join("") + `hstack=${i}`;
  execFileSync("ffmpeg", ["-loglevel", "error", "-y", ...inputs, "-filter_complex", f, `shorts/${id}-stills.png`]);
  console.log(`stills ${i} -> shorts/${id}-stills.png`);
} else {
  execFileSync("ffmpeg", ["-loglevel", "error", "-y", "-framerate", String(FPS), "-i", `${dir}/f%04d.jpg`, "-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=48000", "-map", "0:v", "-map", "1:a", "-shortest", "-c:v", "libx264", "-preset", "slow", "-crf", "18", "-pix_fmt", "yuv420p", "-profile:v", "high", "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart", `shorts/churpay-${id}-tiktok.mp4`]);
  execFileSync("ffmpeg", ["-loglevel", "error", "-y", "-i", `shorts/churpay-${id}-tiktok.mp4`, "-vf", "scale=720:1280:flags=lanczos", "-c:v", "libx264", "-preset", "slow", "-crf", "26", "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "96k", "-movflags", "+faststart", `shorts/churpay-${id}-whatsapp.mp4`]);
  fs.rmSync(dir, { recursive: true, force: true });
  console.log(`video ${id} ${len}s`);
}
