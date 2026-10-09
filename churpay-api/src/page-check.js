// Nightly check that the portals still render (founder 2026-10-09, batch 4): every portal page is fetched from the
// public address, each script and stylesheet it references is fetched too, and each script must at least parse. A
// failure is recorded like any platform error (Alerts, Today, the owner's email), so a broken deploy is seen at
// 05:30, before the morning check and before any church.
import { recordError } from "./error-tracking.js";

export const PAGES = Object.freeze(["/super/beta.html", "/super/sales-beta.html", "/super/team-beta.html", "/super/login/", "/admin/beta.html", "/admin/login/"]);
// the public website lives on its own host; checked only when the check runs against production
export const SITE_PAGES = Object.freeze(["https://churpay.com/", "https://churpay.com/onboarding"]);

export function assetsIn(html) {
  const out = new Set();
  for (const m of String(html).matchAll(/<script[^>]+src="([^"]+)"/g)) if (m[1].startsWith("/")) out.add(m[1]);
  for (const m of String(html).matchAll(/<link[^>]+rel="stylesheet"[^>]+href="([^"]+)"/g)) if (m[1].startsWith("/")) out.add(m[1]);
  return [...out];
}

export async function runPageCheck({ base = process.env.PUBLIC_BASE_URL || "https://api.churpay.com", fetchImpl = fetch } = {}) {
  const root = String(base).replace(/\/+$/, "");
  const result = { pages: 0, assets: 0, failures: [] };
  const fail = (message, route) => { result.failures.push({ route, message }); recordError({ source: "page-check", tag: "nightly", message, route }); };
  const pages = [...PAGES.map((p) => root + p), ...(/api\.churpay\.com/.test(root) ? SITE_PAGES : [])];
  for (const url of pages) {
    const page = url.startsWith(root) ? url.slice(root.length) : url;
    let html;
    try {
      const res = await fetchImpl(url, { headers: { "User-Agent": "churpay-page-check" } });
      if (!res.ok) { fail(`Page answered ${res.status}`, page); continue; }
      html = await res.text(); result.pages += 1;
      if (html.length < 500 || !/<html/i.test(html)) { fail("Page came back empty", page); continue; }
    } catch (err) { fail(`Page could not be fetched: ${err?.message || err}`, page); continue; }
    for (const asset of assetsIn(html)) {
      try {
        const res = await fetchImpl((url.startsWith(root) ? root : new URL(url).origin) + asset);
        if (!res.ok) { fail(`Asset answered ${res.status}`, asset); continue; }
        const body = await res.text(); result.assets += 1;
        if (/\.js(\?|$)/.test(asset)) { try { new Function(body); } catch (err) { fail(`Script does not parse: ${err?.message || err}`, asset); } }
        if (body.length < 50) fail("Asset came back empty", asset);
      } catch (err) { fail(`Asset could not be fetched: ${err?.message || err}`, asset); }
    }
  }
  return result;
}
