// Captures the real church portal (new look) from a local API, signed in as Demo Church's admin.
// node --experimental-websocket capture-portal.mjs <apiBase> <tokenFile> <outDir> [width height]
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
const CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const [base, tokFile, outDir, w = "1440", h = "900"] = process.argv.slice(2);
const token = JSON.parse(fs.readFileSync(tokFile, "utf8")).admin;
const W = +w, H = +h, PORT = 9361 + (W % 7);
fs.mkdirSync(outDir, { recursive: true });
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nl-portal-"));
const proc = spawn(CHROME, ["--headless=new", `--remote-debugging-port=${PORT}`, `--user-data-dir=${dir}`, "--hide-scrollbars", "--force-color-profile=srgb", "--no-first-run", "about:blank"], { stdio: "ignore" });
for (let i = 0; i < 60; i++) { try { await (await fetch(`http://127.0.0.1:${PORT}/json/version`)).json(); break; } catch { await sleep(200); } }
const page = (await (await fetch(`http://127.0.0.1:${PORT}/json/list`)).json()).find((t) => t.type === "page");
const ws = new WebSocket(page.webSocketDebuggerUrl);
await new Promise((r) => (ws.onopen = r));
let id = 0; const pending = new Map();
ws.onmessage = (m) => { const d = JSON.parse(m.data); if (d.id && pending.has(d.id)) { pending.get(d.id)(d); pending.delete(d.id); } };
const send = (method, params = {}) => new Promise((res, rej) => { const i = ++id; pending.set(i, (d) => (d.error ? rej(new Error(method + ": " + d.error.message)) : res(d.result))); ws.send(JSON.stringify({ id: i, method, params })); });
const js = async (expr) => { const r = await send("Runtime.evaluate", { expression: expr, awaitPromise: true, returnByValue: true }); if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description || r.exceptionDetails.text); return r.result.value; };
const shot = async (name) => { const r = await send("Page.captureScreenshot", { format: "png" }); fs.writeFileSync(path.join(outDir, name + ".png"), Buffer.from(r.data, "base64")); console.log("shot", name); };
await send("Page.enable"); await send("Runtime.enable");
// the local Demo Church logo lives at localhost:4012; serve it from this API instead
await send("Fetch.enable", { patterns: [{ urlPattern: "http://localhost:4012/*" }] });
ws.addEventListener("message", (m) => { const d = JSON.parse(m.data); if (d.method === "Fetch.requestPaused") send("Fetch.continueRequest", { requestId: d.params.requestId, url: d.params.request.url.replace("localhost:4012", new URL(base).host) }).catch(() => {}); });
await send("Emulation.setDeviceMetricsOverride", { width: W, height: H, deviceScaleFactor: 2, mobile: false });
await send("Page.navigate", { url: `${base}/admin/` }); await sleep(1500);
await js(`localStorage.setItem('churpay.admin.token', ${JSON.stringify(token)}); localStorage.setItem('churpay.news.seen','9999-12-31'); localStorage.setItem('churpay.admin.theme','light'); true`);
const steps = JSON.parse(process.env.STEPS || "[]");
for (const s of steps) {
  if (s.go) { await send("Page.navigate", { url: `${base}${s.go}` }); await sleep(s.wait || 6000); }
  if (s.click) { const ok = await js(`(()=>{const want=${JSON.stringify(s.click)};const els=[...document.querySelectorAll('button,a,[role=tab]')].filter(e=>e.offsetParent&&e.textContent.trim().replace(/\s+/g,' ').startsWith(want));if(!els.length)return false;els[0].click();return true;})()`); console.log("click", s.click, ok); await sleep(s.wait || 3500); }
  if (s.scroll != null) { await js(`window.scrollTo(0,${s.scroll});true`); await sleep(700); }
  if (s.eval) console.log(await js(s.eval));
  await js(`document.querySelectorAll('img').forEach(i=>{if(i.src.includes('localhost:4012'))i.src=i.src.replace('localhost:4012',location.host)});true`); await sleep(400);
  if (s.shot) await shot(s.shot);
}
ws.close(); proc.kill("SIGKILL");
