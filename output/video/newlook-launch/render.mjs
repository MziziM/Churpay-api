// Renders film.html frame by frame in headless Chrome and pipes the frames to ffmpeg. MUSIC=<wav> adds the sound track (else silent).
// Serve this folder first (python3 -m http.server 8765 --directory output/video/newlook-launch), then:
//   node --experimental-websocket render.mjs wide            -> churpay-new-look-16x9.mp4
//   node --experimental-websocket render.mjs tall            -> churpay-new-look-9x16.mp4
//   node --experimental-websocket render.mjs wide stills 3,10  -> stills/wide-3.png, stills/wide-10.png
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
const CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const here = path.dirname(new URL(import.meta.url).pathname);
const mode = process.argv[2] || "wide";
const stills = process.argv[3] === "stills" ? process.argv[4].split(",").map(Number) : null;
const FPS = 30, PORT = (mode === "tall" ? 9352 : 9351) + (process.argv[3] === "stills" ? 20 : 0);
const [W, H] = mode === "tall" ? [1080, 1920] : [1920, 1080];
const PAGE = process.env.FILM || "film.html", TAG = process.env.FILM ? "-real" : "";

const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nl-chrome-"));
const proc = spawn(CHROME, ["--headless=new", `--remote-debugging-port=${PORT}`, `--user-data-dir=${dir}`, "--hide-scrollbars", "--force-color-profile=srgb", "--no-first-run", "--disable-background-timer-throttling", "about:blank"], { stdio: "ignore" });
for (let i = 0; i < 60; i++) { try { await (await fetch(`http://127.0.0.1:${PORT}/json/version`)).json(); break; } catch { await sleep(200); } }
const page = (await (await fetch(`http://127.0.0.1:${PORT}/json/list`)).json()).find((t) => t.type === "page");
const ws = new WebSocket(page.webSocketDebuggerUrl);
await new Promise((r) => (ws.onopen = r));
let id = 0; const pending = new Map();
ws.onmessage = (m) => { const d = JSON.parse(m.data); if (d.id && pending.has(d.id)) { pending.get(d.id)(d); pending.delete(d.id); } };
const send = (method, params = {}) => new Promise((res, rej) => { const i = ++id; pending.set(i, (d) => (d.error ? rej(new Error(method + ": " + d.error.message)) : res(d.result))); ws.send(JSON.stringify({ id: i, method, params })); });
const js = async (expr) => { const r = await send("Runtime.evaluate", { expression: expr, awaitPromise: true, returnByValue: true }); if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description || r.exceptionDetails.text); return r.result.value; };
await send("Page.enable"); await send("Runtime.enable");
await send("Emulation.setDeviceMetricsOverride", { width: W, height: H, deviceScaleFactor: 1, mobile: false });
await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-reduced-motion", value: "reduce" }] });
await send("Page.navigate", { url: `http://127.0.0.1:8765/${PAGE}?mode=${mode}` });
for (let i = 0; i < 100; i++) { await sleep(300); try { if (await js("window.filmReady && window.filmReady()")) break; } catch {} }
await sleep(2500); // fonts, pictures, the demos' own first paint
await js("window.filmReady()");
const shot = async () => Buffer.from((await send("Page.captureScreenshot", { format: "png" })).data, "base64");

if (stills) {
  fs.mkdirSync(path.join(here, "stills"), { recursive: true });
  for (const t of stills) { await js(`seek(${t})`); await sleep(120); fs.writeFileSync(path.join(here, "stills", `${mode}${TAG}-${t}.png`), await shot()); }
} else {
  const dur = await js("window.DUR");
  const outFile = path.join(here, mode === "tall" ? `churpay-new-look${TAG}-9x16.mp4` : `churpay-new-look${TAG}-16x9.mp4`);
  const ff = spawn("ffmpeg", ["-loglevel", "error", "-y", "-f", "image2pipe", "-framerate", String(FPS), "-i", "-", ...(process.env.MUSIC ? ["-i", process.env.MUSIC] : ["-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=48000"]),
    "-shortest", "-c:v", "libx264", "-preset", "slow", "-crf", "18", "-pix_fmt", "yuv420p", "-profile:v", "high", "-r", String(FPS), "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart", outFile], { stdio: ["pipe", "inherit", "inherit"] });
  const n = Math.round(dur * FPS);
  for (let f = 0; f < n; f++) {
    await js(`seek(${(f / FPS).toFixed(4)})`);
    const buf = await shot();
    if (!ff.stdin.write(buf)) await new Promise((r) => ff.stdin.once("drain", r));
    if (f % 150 === 0) console.log(`${mode}: ${(f / FPS).toFixed(0)}s of ${dur}s`);
  }
  ff.stdin.end(); await new Promise((r) => ff.on("close", r));
  console.log("wrote", outFile);
}
ws.close(); proc.kill("SIGKILL");
