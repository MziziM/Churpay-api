// The working lock, screens: opens every page of the church portal and the owner portal, and the public pages, on the
// live code and on the new code, at a desk width and a phone width. A screen "changed" when its words, its errors, a
// failed request or sideways scrolling differ between the two. Used by scripts/working-lock.mjs.
import { createRequire } from "node:module";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

/** A browser driver if this Mac has one: $PR_ROOT, the copy the VS Code extension ships, or playwright in node_modules. */
export function findBrowser(apiDir) {
  const roots = [];
  if (process.env.PR_ROOT) roots.push([process.env.PR_ROOT, "patchright"]);
  const ext = path.join(os.homedir(), ".vscode", "extensions");
  if (fs.existsSync(ext)) {
    for (const name of fs.readdirSync(ext).filter((n) => n.startsWith("danielsanmedium.dscodegpt-")).sort().reverse()) roots.push([path.join(ext, name, "standalone") + path.sep, "patchright"]);
  }
  roots.push([path.join(apiDir, "package.json"), "playwright"], [path.join(apiDir, "package.json"), "patchright"]);
  for (const [root, name] of roots) {
    try { return createRequire(root)(name).chromium; } catch { /* next */ }
  }
  return null;
}

export const PUBLIC_PAGES = [
  ["give", "/g/{joinCode}"], ["give-bad-code", "/g/ZZZNOPE9"], ["give-bare", "/give"], ["member-web", "/member/"],
  ["check-in", "/check-in.html"], ["forms", "/forms.html"], ["event-register", "/event-register.html"], ["event-ticket", "/event-ticket.html"],
  ["feedback-bad", "/f/zzzbadtoken"], ["order-bad", "/o/ZZZ-NOPE"], ["proposal-bad", "/p/zzzbadtoken"], ["giving-link-bad", "/l/zzzbadtoken"],
  ["stream-check-in", "/stream-checkin.html"], ["admin-sign-in", "/admin/"], ["owner-sign-in", "/super/login/"], ["add-church", "/super/add-church.html"], ["not-found", "/zzznope"],
];

const SNAP = () => {
  const vis = (e) => { const r = e.getBoundingClientRect(); return r.width > 0 && r.height > 0 && getComputedStyle(e).visibility !== "hidden"; };
  const panel = document.querySelector("section.panel.active") || document.querySelector("main") || document.body;
  const text = (panel.innerText || "").replace(/[ \t]+/g, " ").replace(/\n\s*\n+/g, "\n").trim();
  return {
    text,
    bad: [...new Set(text.match(/undefined|NaN|Invalid Date|\[object Object\]|Internal server error/g) || [])],
    // still drawing: a "Loading" line or a grey placeholder block is on screen
    loading: /Loading|One moment/.test(text) || Array.from(panel.querySelectorAll('[class*="skel"]')).some(vis),
    sideways: document.documentElement.scrollWidth > window.innerWidth + 1,
    open: Array.from(document.querySelectorAll(".beta-modal-backdrop, [role=dialog]")).filter(vis).length,
  };
};

async function page(browser, base, width) {
  const ctx = await browser.newContext({ viewport: { width, height: width < 500 ? 844 : 900 }, serviceWorkers: "block" });
  const p = await ctx.newPage();
  const origin = new URL(base).origin;
  p._log = [];
  p._host = new URL(base).host;
  p._busy = 0;
  // nothing leaves this Mac: a page that is hard-wired to the live address gets no answer
  await ctx.route("**/*", (route) => (route.request().url().startsWith(origin) || /^(data|blob|about):/.test(route.request().url()) ? route.continue() : route.abort()));
  p.on("request", (r) => { if (r.url().includes("/api/")) p._busy += 1; });
  const done = (r) => { if (r.url().includes("/api/")) p._busy = Math.max(0, p._busy - 1); };
  p.on("requestfinished", done);
  p.on("requestfailed", done);
  p.on("console", (m) => { if (m.type() === "error" && !/ERR_FAILED|ERR_BLOCKED|net::/.test(m.text())) p._log.push("error: " + m.text().replace(origin, "").slice(0, 200)); });
  p.on("pageerror", (e) => p._log.push("crash: " + String(e.message).slice(0, 200)));
  // a live-updates line stays open for good; it must not count as "still loading"
  p.on("response", (r) => { if (/event-stream/.test(r.headers()["content-type"] || "")) p._busy = Math.max(0, p._busy - 1); });
  p.on("response", (r) => { if (r.url().startsWith(origin) && r.status() >= 400) p._log.push(`${r.request().method()} ${new URL(r.url()).pathname} -> ${r.status()}`); });
  p.on("dialog", (d) => d.dismiss().catch(() => {}));
  return p;
}

/** Waits until the page has asked for nothing for half a second (10 s at most). */
async function settle(p, least = 500) {
  await p.waitForTimeout(least);
  let quiet = 0;
  for (let i = 0; i < 95 && quiet < 5; i++) { await p.waitForTimeout(100); quiet = p._busy === 0 ? quiet + 1 : 0; }
}

async function shot(p) {
  // a part that loads late (a list drawn after the page) gets up to six more seconds before the screen is read
  for (let i = 0; i < 6; i++) {
    const still = await p.evaluate(SNAP).then((x) => x.loading).catch(() => false);
    if (!still) break;
    await p.waitForTimeout(1000);
  }
  // read the screen until two looks 600 ms apart agree (a block that draws late carries no "Loading" line)
  const look = () => p.evaluate(SNAP).catch((err) => ({ text: "", bad: ["page did not answer: " + String(err.message).slice(0, 80)], sideways: false, open: 0 }));
  let s = await look();
  for (let i = 0; i < 6; i++) {
    await p.waitForTimeout(600);
    const next = await look();
    const same = next.text === s.text;
    s = next;
    if (same) break;
  }
  s.text = s.text.split(p._host).join("<here>"); // each copy shows its own address in links
  const log = [...new Set(p._log)].sort();
  p._log.length = 0;
  return { ...s, log };
}

// Each portal's tabs are shared out over SHARDS browser tabs that walk at once (founder 2026-12-08: the lock took seven
// minutes, almost all of it this walk, one screen after another). `only` (a set of screen names) walks just those
// screens: the second and third looks at a screen that differed, instead of the whole walk again.
export const SHARDS = 4;
const mine = (i, shard, shards) => i % shards === shard;

async function walkChurchPortal(browser, base, token, width, out, shard = 0, shards = 1, only = null) {
  const p = await page(browser, base, width);
  await p.goto(base + "/admin/beta-sunset.css");
  await p.evaluate((t) => localStorage.setItem("churpay.admin.token", t), token);
  await p.goto(base + "/admin/portal");
  await settle(p, 2500);
  const mains = await p.$$eval("#nav button[data-tab]", (bs) => bs.map((x) => x.dataset.tab)).catch(() => []);
  if (!mains.length && shard === 0) out.set(`church/-@${width}`, { ...(await shot(p)), bad: ["the portal did not open"] });
  for (const [mi, main] of mains.entries()) {
    if (!mine(mi, shard, shards)) continue;
    if (only && ![...only].some((k) => k.startsWith(`church/${main}/`) || k === `church/${main}@${width}`)) continue;
    p._log.length = 0;
    await p.evaluate((m) => document.querySelector(`#nav button[data-tab="${m}"]`)?.click(), main);
    await settle(p);
    const secs = await p.evaluate(() => Array.from((document.querySelector("section.panel.active") || document).querySelectorAll(".section-tabs button[data-section]")).map((x) => x.dataset.section));
    if (!secs.length) { out.set(`church/${main}@${width}`, await shot(p)); continue; }
    for (const sec of secs) {
      if (only && !only.has(`church/${main}/${sec}@${width}`)) continue;
      p._log.length = 0;
      await p.evaluate((s) => (document.querySelector("section.panel.active") || document).querySelector(`.section-tabs button[data-section="${s}"]`)?.click(), sec);
      await settle(p);
      const s = await shot(p);
      out.set(`church/${main}/${sec}@${width}`, s);
      if (s.open) await p.keyboard.press("Escape").catch(() => {});
    }
  }
  await p.context().close();
}

async function walkOwnerPortal(browser, base, token, width, out, shard = 0, shards = 1, only = null) {
  const p = await page(browser, base, width);
  await p.goto(base + "/super/login/");
  await p.evaluate((t) => localStorage.setItem("churpay.super.token", t), token);
  await p.goto(base + "/super/");
  await settle(p, 2500);
  const tabs = await p.evaluate(() => Array.from(document.querySelectorAll("button[id^=super-main-tab-]")).map((e) => e.id));
  if (!tabs.length && shard === 0) out.set(`owner/-@${width}`, { ...(await shot(p)), bad: ["the owner portal did not open"] });
  for (const [ti, tab] of tabs.entries()) {
    if (!mine(ti, shard, shards)) continue;
    const tabName = tab.replace("super-main-tab-", "");
    if (only && ![...only].some((k) => k.startsWith(`owner/${tabName}/`) || k === `owner/${tabName}@${width}`)) continue;
    p._log.length = 0;
    await p.evaluate((id) => document.getElementById(id)?.click(), tab);
    await settle(p);
    const pills = await p.evaluate(() => Array.from(document.querySelectorAll("button[id^=super-section-]")).filter((e) => e.getBoundingClientRect().width > 0).map((e) => e.id));
    const name = tab.replace("super-main-tab-", "");
    if (!pills.length) { out.set(`owner/${name}@${width}`, await shot(p)); continue; }
    for (const pill of pills) {
      if (only && !only.has(`owner/${name}/${pill.replace("super-section-", "")}@${width}`)) continue;
      p._log.length = 0;
      await p.evaluate((id) => document.getElementById(id)?.click(), pill);
      await settle(p);
      out.set(`owner/${name}/${pill.replace("super-section-", "")}@${width}`, await shot(p));
    }
  }
  await p.context().close();
}

async function walkPublic(browser, base, joinCode, width, out, shard = 0, shards = 1, only = null) {
  const p = await page(browser, base, width);
  for (const [pi, [name, address]] of PUBLIC_PAGES.entries()) {
    if (!mine(pi, shard, shards) || (only && !only.has(`public/${name}@${width}`))) continue;
    p._log.length = 0;
    await p.goto(base + address.replace("{joinCode}", joinCode), { waitUntil: "domcontentloaded" }).catch(() => {});
    await settle(p, 900);
    out.set(`public/${name}@${width}`, await shot(p));
  }
  await p.context().close();
}

/** Every screen of one copy: Map of "church/finance/reports@1440" → { text, bad, sideways, log }. */
export async function walk(chromium, base, { adminToken, ownerToken, joinCode, widths = [1440, 390], only = null, shards = SHARDS }) {
  const browser = await chromium.launch({ headless: true, channel: "chrome" }).catch(() => chromium.launch({ headless: true }));
  const out = new Map();
  const at = (w) => !only || [...only].some((k) => k.endsWith(`@${w}`));
  const has = (prefix) => !only || [...only].some((k) => k.startsWith(prefix));
  try {
    const n = only ? 1 : shards;
    await Promise.all(widths.filter(at).flatMap((w) => Array.from({ length: n }, (_, i) => [
      has("church/") ? walkChurchPortal(browser, base, adminToken, w, out, i, n, only) : null,
      has("owner/") ? walkOwnerPortal(browser, base, ownerToken, w, out, i, n, only) : null,
      has("public/") ? walkPublic(browser, base, joinCode, w, out, i, n, only) : null,
    ]).flat().filter(Boolean)));
  } finally {
    await browser.close().catch(() => {});
  }
  return out;
}

/** Times of day and "x minutes ago" move between two looks at the same screen; they are not a change. */
const steady = (text) => text.replace(/\b\d{1,2}:\d{2}(:\d{2})?\b/g, "<time>").replace(/\b(\d+|a|an|one) (second|minute|hour)s? ago\b/gi, "<ago>").replace(/\bjust now\b/gi, "<ago>");

/** What differs between the same screen on the two copies, in plain words; [] when nothing does. */
export function screenChanges(before, after) {
  if (!before) return ["the screen is new"];
  if (!after) return ["the screen is gone"];
  const out = [];
  const fresh = (a, b) => a.filter((x) => !b.includes(x));
  for (const x of fresh(after.bad, before.bad)) out.push(`now shows "${x}"`);
  for (const x of fresh(after.log, before.log)) out.push(`new failure: ${x}`);
  if (after.sideways && !before.sideways) out.push("now scrolls sideways");
  if (steady(before.text) !== steady(after.text)) {
    const b = steady(before.text).split("\n");
    const a = steady(after.text).split("\n");
    const gone = b.filter((l) => !a.includes(l)).slice(0, 3);
    const came = a.filter((l) => !b.includes(l)).slice(0, 3);
    out.push(`words changed${gone.length ? `; gone: ${gone.map((l) => JSON.stringify(l.slice(0, 70))).join(", ")}` : ""}${came.length ? `; new: ${came.map((l) => JSON.stringify(l.slice(0, 70))).join(", ")}` : ""}${!gone.length && !came.length ? " (same lines, different order)" : ""}`);
  }
  return out;
}
