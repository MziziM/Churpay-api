// Captures the real card machine app (web build served by a local API), signed in as a Demo Church card machine.
// STEPS='[...]' node --experimental-websocket capture-card.mjs <base> <tokenFile> <outDir> [width height]
// steps: {click:"text"} {type:"text"} {key:"1"} {wait:ms} {sql:"..."} {shot:"name"}
import { spawn, execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
const CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const [base, tokFile, outDir, w = "360", h = "720"] = process.argv.slice(2);
const token = fs.readFileSync(tokFile, "utf8").trim();
const W = +w, H = +h, PORT = 9371;
fs.mkdirSync(outDir, { recursive: true });
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nl-card-"));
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
await send("Fetch.enable", { patterns: [{ urlPattern: "http://localhost:4012/*" }] });
ws.addEventListener("message", (m) => { const d = JSON.parse(m.data); if (d.method === "Fetch.requestPaused") send("Fetch.continueRequest", { requestId: d.params.requestId, url: d.params.request.url.replace("localhost:4012", new URL(base).host) }).catch(() => {}); });
await send("Emulation.setDeviceMetricsOverride", { width: W, height: H, deviceScaleFactor: 3, mobile: true });
await send("Emulation.setTouchEmulationEnabled", { enabled: true });
await send("Page.navigate", { url: `${base}/cm.html` }); await sleep(1500);
await js(`localStorage.setItem('churpay.cardmachine.token', ${JSON.stringify(token)}); true`);
await send("Page.navigate", { url: `${base}/cm.html` }); await sleep(6000);
// find the smallest visible element whose text starts with the wanted words (RN web renders divs)
const click = async (want) => js(`(()=>{const want=${JSON.stringify(want)};const all=[...document.querySelectorAll('[role=button],button,a,div,input')].filter(e=>e.offsetParent!==null||e.getClientRects().length);const hit=all.filter(e=>{const t=(e.innerText||e.placeholder||'').trim().replace(/\\s+/g,' ');return t===want||t.startsWith(want)||e.getAttribute('aria-label')===want});if(!hit.length)return false;hit.sort((a,b)=>a.innerText.length-b.innerText.length);let el=hit[0];const btn=el.closest('[role=button],button,[tabindex]');const r=(btn||el).getBoundingClientRect();return [Math.round(r.x+r.width/2),Math.round(r.y+r.height/2)];})()`);
const steps = JSON.parse(process.env.STEPS || "[]");
for (const s of steps) {
  if (s.click) { const at = await click(s.click); console.log("click", s.click, at); if (at) for (const t of ["mousePressed", "mouseReleased"]) await send("Input.dispatchMouseEvent", { type: t, x: at[0], y: at[1], button: "left", clickCount: 1 }); await sleep(s.wait ?? 1500); }
  else if (s.tap) { for (const t of ["mousePressed", "mouseReleased"]) await send("Input.dispatchMouseEvent", { type: t, x: s.tap[0], y: s.tap[1], button: "left", clickCount: 1 }); await sleep(s.wait ?? 1200); }
  else if (s.type != null) { await send("Input.insertText", { text: s.type }); await sleep(s.wait ?? 1500); }
  else if (s.sql) { console.log(execFileSync("psql", ["-d", "churpay_test", "-Atc", s.sql]).toString().trim()); await sleep(s.wait ?? 0); }
  else if (s.eval) { console.log(JSON.stringify(await js(s.eval))); }
  else if (s.wait) await sleep(s.wait);
  if (s.shot) await shot(s.shot);
}
ws.close(); proc.kill("SIGKILL");
