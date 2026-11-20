// Owner portal › Churches › Add a church shows churpay.com/onboarding exactly as the website has it (founder
// 2026-11-11: "add church form should be like on web"). The portal cannot frame churpay.com (X-Frame-Options
// SAMEORIGIN), so this server reads the live sign-up page, keeps its header card, form, styles, drawings and script,
// and serves them at /super/add-church.html for the portal's window. Whatever the website's form says today, the
// portal says too; nothing to copy by hand.
//
// For the owner's copy only: the page's own server is the API, no sales rep or sign-up-together codes, drafts under
// their own key, the owner's sign-in rides along (Onboarding then says "Added by Churpay"), the header says "Add a
// church" with a Close button, and once sent the portal is told so it can close the window.
//
// When churpay.com cannot be read, the last good copy is used; with none yet, the saved copy at
// public/super/add-church.html (churpay-site/scripts/export-portal-signup.py).
import fs from "node:fs/promises";
import path from "node:path";

const SITE = String(process.env.CHURPAY_SITE_ORIGIN || "https://churpay.com").replace(/\/+$/, "");
const FRESH_MS = 5 * 60 * 1000;
let cache = { html: "", at: 0 };

function outerSection(text, start) {
  const tag = /<(\/?)section\b[^>]*>/g;
  tag.lastIndex = start;
  let depth = 0;
  for (let m = tag.exec(text); m; m = tag.exec(text)) {
    depth += m[1] ? -1 : 1;
    if (depth === 0) return text.slice(start, m.index + m[0].length);
  }
  throw new Error("sign-up section not closed");
}

function swap(text, from, to) {
  if (!text.includes(from)) throw new Error(`sign-up page changed: ${from.slice(0, 60)}`);
  return text.split(from).join(to);
}

async function read(url) {
  const res = await fetch(url, { signal: AbortSignal.timeout(8000), headers: { "User-Agent": "Churpay portal" } });
  if (!res.ok) throw new Error(`${url} answered ${res.status}`);
  return res.text();
}

export function mirrorSignupPage(page, cssText) {
  const formStart = page.indexOf('<section class="ob" data-onboarding');
  if (formStart < 0) throw new Error("no sign-up form on the page");
  const form = outerSection(page, formStart);
  const headStart = page.indexOf('<section class="ob-pagehd"');
  let head = headStart >= 0 ? outerSection(page, headStart) : '<section class="ob-pagehd"><div><h1>Add a church</h1></div></section>';
  head = head.replace(/<h1>[\s\S]*?<\/h1>/, "<h1>Add a church</h1>");
  head = head.replace(/<\/section>$/, '<button type="button" class="ob-close" data-ob-close>Close</button></section>');

  const s0 = page.indexOf("<script>(function(){const API = ");
  if (s0 < 0) throw new Error("no sign-up script on the page");
  let script = page.slice(s0 + "<script>".length, page.indexOf("</script>", s0));
  script = script.replace(/const API = "[^"]*";/, 'const API = "";');
  script = script.replace(/const repCode = \(\(\) => \{[\s\S]*?\}\)\(\);/, "const repCode = '';");
  script = script.replace(/const signupRef = \(\(\) => \{[\s\S]*?\}\)\(\);/, "const signupRef = '';");
  if (!script.includes("const repCode = '';") || !script.includes("const signupRef = '';")) throw new Error("sign-up page changed: rep codes");
  // The website confirms the admin email with a code before the form goes on (2026-11-20). The owner adds a church for
  // someone who is not there to read a code, so the owner's copy leaves that step out; the church gets its code by
  // email afterwards, as before. (A website page from before the code step has no such line: nothing to change.)
  script = script.replace("const EMAIL_FIRST = true;", "const EMAIL_FIRST = false;");
  if (script.includes("const EMAIL_FIRST = true;")) throw new Error("sign-up page changed: code step");
  script = swap(
    script,
    "const DRAFT_KEY = 'churpay.onboarding.draft';",
    "const DRAFT_KEY = 'churpay.addchurch.draft';\n    const ownerAuth = () => { try { const t = localStorage.getItem('churpay.super.token'); return t ? { Authorization: 'Bearer ' + t } : {}; } catch (_e) { return {}; } };"
  );
  script = swap(
    script,
    "const res = await fetch(`${API}/api/public/church-onboarding`, { method: 'POST', headers: { 'Content-Type': 'application/json' },",
    "const res = await fetch(`${API}/api/public/church-onboarding`, { method: 'POST', headers: { 'Content-Type': 'application/json', ...ownerAuth() },"
  );
  script = swap(
    script,
    "try { localStorage.removeItem(DRAFT_KEY); } catch (_e) {}",
    "try { localStorage.removeItem(DRAFT_KEY); } catch (_e) {}\n        try { window.parent.postMessage({ type: 'churpay:church-added', id: request.id, email: request.email, church: val('churchName') }, location.origin); } catch (_e) {}"
  );

  const used = new Set();
  for (const m of (head + form).matchAll(/href="#([a-z0-9-]+)"/g)) used.add(m[1]);
  for (const m of script.matchAll(/"art":"([a-z0-9-]+)"/g)) used.add(m[1]);
  const symbols = [...used]
    .map((id) => (page.match(new RegExp(`<symbol id="${id}"[\\s\\S]*?</symbol>`)) || [""])[0])
    .filter(Boolean)
    .join("\n");

  return `<!doctype html>
<!-- churpay.com/onboarding as the owner portal's Add a church (src/portal-signup-mirror.js) -->
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<meta name="robots" content="noindex" />
<title>Add a church · Churpay</title>
<style>
@font-face{font-family:"Figtree";src:url("/assets/fonts/Figtree-Variable.woff2") format("woff2");font-weight:300 800;font-display:swap}
${cssText}
/* the owner's window: the website's page without its nav and footer, edge to edge */
body{margin:0;padding:16px;background:var(--page,#F4F5F3)}
.w{max-width:none;padding:0;margin:0}
.ob-pagehd{margin-top:0}
.ob-rail{top:16px}
.ob-close{margin-left:auto;flex:none;height:40px;padding:0 18px;border-radius:999px;border:1px solid var(--line,#E1E4E1);background:#fff;color:var(--ink,#121514);font:500 15px "Figtree",-apple-system,"Segoe UI",Roboto,Arial,sans-serif;cursor:pointer}
.ob-close:hover{border-color:var(--ink,#121514)}
@media (max-width:640px){body{padding:10px}}
</style>
</head>
<body>
<svg width="0" height="0" style="position:absolute" aria-hidden="true"><defs>
${symbols}
</defs></svg>
<div class="w">
${head}
${form}
</div>
<script>${script}</script>
<script>document.addEventListener('click',function(e){if(e.target.closest('[data-ob-close]')){try{window.parent.postMessage({type:'churpay:add-church-close'},location.origin);}catch(_e){}}});</script>
</body>
</html>
`;
}

async function buildFromSite() {
  const page = await read(`${SITE}/onboarding`);
  const hrefs = [...page.matchAll(/<link rel="stylesheet" href="(\/_astro\/[^"]+\.css)"/g)].map((m) => m[1]);
  const inline = [...page.matchAll(/<style[^>]*>([\s\S]*?)<\/style>/g)].map((m) => m[1]);
  const css = (await Promise.all(hrefs.map((h) => read(SITE + h)))).concat(inline).join("\n");
  return mirrorSignupPage(page, css);
}

export async function addChurchPage(publicDir) {
  if (cache.html && Date.now() - cache.at < FRESH_MS) return cache.html;
  try {
    const html = await buildFromSite();
    cache = { html, at: Date.now() };
    return html;
  } catch (err) {
    console.warn("[add-church] could not read churpay.com/onboarding:", err?.message || err);
    if (cache.html) return cache.html;
    return fs.readFile(path.join(publicDir, "super", "add-church.html"), "utf8");
  }
}
