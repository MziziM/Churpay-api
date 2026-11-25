import test from "node:test";
import assert from "node:assert/strict";
import { readFile, readdir } from "node:fs/promises";

// The portal look and illustrations are locked (founder 2026-10-19: 'check our ui/ux the consistency then lock it so that
// you dont just change it as you please' · 'when illustrator for what we adding is not there please create one than using
// any illustrator and lock that too'). See CHURPAY_UI_UX_LOCK.md.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
const drawn = (svg) => new Set([...svg.matchAll(/<symbol id="(ob-[a-z0-9-]+)"/g)].map((m) => m[1]));

test("every illustration a portal page names is drawn in the set", async () => {
  const have = drawn(await read("../public/admin/illustrations-sunset.svg.html"));
  const files = [
    ...(await readdir(new URL("../public/super/", import.meta.url))).filter((f) => f.endsWith(".js")).map((f) => `../public/super/${f}`),
    ...(await readdir(new URL("../public/admin/", import.meta.url))).filter((f) => /^beta-.*\.js$/.test(f)).map((f) => `../public/admin/${f}`),
  ];
  const missing = [];
  for (const f of files) {
    const src = await read(f);
    for (const m of src.matchAll(/['"](ob-[a-z0-9-]+)['"]/g)) if (!have.has(m[1])) missing.push(`${m[1]} in ${f.split("/").pop()}`);
  }
  assert.deepEqual([...new Set(missing)], [], "draw it in the set (CHURPAY_UI_UX_LOCK.md › Illustrations) rather than name one that is not there");
});

test("the drawings added for the lock are in all three copies of the set, and browsers are told the set changed", async () => {
  const copies = [await read("../public/admin/illustrations-sunset.svg.html"), await read("../../brand/documents/sprite.svg"), await read("../../brand/illustrations/churpay-illustrations.svg")];
  for (const id of ["ob-checklist", "ob-clock", "ob-greeter", "ob-avatar", "ob-ask"]) for (const c of copies) assert.ok(drawn(c).has(id), `${id} in every copy`);
  const sunset = await read("../public/admin/beta-sunset.js");
  assert.doesNotMatch(sunset, /illustrations-sunset\.svg\.html\?v=20261007timeline/, "SPRITE_URL bumped with the new drawings");
});

test("Your list on Pulse is built with the lock's card and rows", async () => {
  const src = await read("../public/super/today.js");
  const block = src.slice(src.indexOf("function renderTodos"), src.indexOf("function loadTodos"));
  assert.match(block, /L\.card\('Your list',sub,\{label:'Add',icon:'plus'/, "Add is the card's corner chip");
  assert.match(block, /L\.list\(card,/);
  assert.doesNotMatch(block, /btn ghost|today-row/, "no hand-made buttons or rows");
  assert.match(block, /illo:it\.doneAt\?'ob-cert':'ob-checklist'/, "a to-do is a checklist, not a gift");
});

test("the lock is written down", async () => {
  const doc = await read("../../CHURPAY_UI_UX_LOCK.md");
  assert.match(doc, /## Locked: Portal look and illustrations \(2026-10-19\)/);
  assert.match(doc, /When no illustration fits, draw a new one in this style/);
});

test("church admin portal: the guide's buttons are page actions (32px pills, both the same) and every button is a pill", async () => {
  const css = await read("../public/admin/beta-sunset.css");
  assert.match(css, /\.beta-guide \.bg-actions \.btn\{height:32px;min-height:32px;[^}]*border-radius:999px/);
  assert.match(css, /\.plans \.pl-more\{[^}]*border-radius:999px/);
});

test("sales-rep portal: its page and card actions are the 32px pills too", async () => {
  const css = await read("../public/super/sales-crm.css");
  assert.match(css, /#slCommission \.sales-crm-quick \.btn,#slHrMe \.fin-actions \.btn,\.panel\[data-panel="account"\] \.card > \.btn\{height:32px;min-height:32px;[^}]*border-radius:999px/);
  assert.match(css, /\.sales-crm-modal \.card\{[^}]*border-radius:16px/, "cards inside a CRM panel stay page-coloured blocks with 16px corners, on purpose");
});

// Apps (founder 2026-10-19: 'check apps too'): the member/pastor app and the kiosk
const appFiles = async () => {
  const out = ["../../App.js"];
  const walk = async (dir) => {
    for (const e of await readdir(new URL(dir, import.meta.url), { withFileTypes: true })) {
      if (e.isDirectory()) await walk(`${dir}${e.name}/`);
      else if (e.name.endsWith(".js")) out.push(`${dir}${e.name}`);
    }
  };
  await walk("../../src/");
  return out;
};

test("apps: every picture a church can choose in the portal is drawn in the app, and every app picture exists", async () => {
  const sunset = await read("../../src/components/ui/sunset.js");
  const map = sunset.slice(sunset.indexOf("const ILLO_BY_ID"), sunset.indexOf("};", sunset.indexOf("const ILLO_BY_ID")));
  const ids = new Map([...map.matchAll(/"((?:ob|il)-[a-z0-9-]+)": "(\w+)"/g)].map((m) => [m[1], m[2]]));
  const exported = new Set([...(await read("../../src/illustrations/index.js")).matchAll(/default as (\w+)/g)].map((m) => m[1]));
  assert.deepEqual([...ids.values()].filter((c) => !exported.has(c)), [], "a mapped picture has no drawing");
  const all = (await read("../public/admin/beta-illo.js")).match(/var ALL = \[([^\]]+)\]/)[1].match(/ob-[a-z0-9-]+/g);
  assert.deepEqual(all.filter((id) => !ids.has(id)), [], "a church's chosen picture would show as ⋯ in the app");
});

test("apps: pop-ups are the app's own centred notice, never the phone's plain alert", async () => {
  const bad = [];
  for (const f of await appFiles()) {
    if (f.endsWith("components/ui/notice.js")) continue; // the notice itself falls back to it before the app has mounted
    if (/\bAlert\.alert\(/.test(await read(f))) bad.push(f.split("/").pop());
  }
  assert.deepEqual(bad, []);
});

test("apps: the lock is written down", async () => {
  const doc = await read("../../CHURPAY_UI_UX_LOCK.md");
  assert.match(doc, /### Apps: member, pastor and kiosk \(checked 2026-10-19\)/);
});

test("apps: a fall is warm and a rise is teal; summary rows scale with the phone like every other line", async () => {
  const pastor = await read("../../src/screens/PastorScreens.js");
  // new look 2026-11-11: the figures' small line keeps it
  assert.match(pastor, /const P_FALL = "#B3261E";/);
  assert.match(pastor, /smallColor=\{item\.em \? \(item\.down \? P_FALL : NL\.C\.tealInk\) : undefined\}/, "PTwo colours a fall warm");
  assert.match(pastor, /smallColor=\{d < 0 \? P_FALL : NL\.C\.tealInk\}/, "attendance fall is warm");
  assert.match(pastor, /color: givingDelta < 0 \? P_FALL : NL\.C\.tealInk/, "Finance giving change");
  const admin = await read("../../src/screens/AdminWorkspaceScreens.js");
  assert.match(admin, /color: change < 0 \? "#B3261E" : NL\.C\.tealInk/, "admin Money change");
  assert.doesNotMatch(admin, /navigate\("AdminChurch", \{ focus: "(team|devices)" \}\)/, "Team & roles and Devices are set in the portal, not on the church profile page");
  const sunset = await read("../../src/components/ui/sunset.js");
  // new look 2026-11-11: summary rows are the artifact's (bold label, value under it), sized with the phone
  assert.match(sunset, /fontSize: nls\(r\.total \? 16 : 15\)/);
  assert.match(sunset, /fontSize: nls\(r\.total \? 15 : 13\.5\)/);
});

test("CRM Found: Waiting and Given to reps each have the CRM's Search field, kept apart", async () => {
  const src = await read("../public/super/sales-crm.js");
  assert.match(src, /foundSearch\(ctx,'Church, contact, area or phone','waiting'\)/);
  assert.match(src, /foundSearch\(ctx,'Church, contact, area or rep','given'\)/);
  assert.match(src, /row\.setAttribute\('data-q',foundQ\(f\)\);[\s\S]*row\.setAttribute\('data-q',foundQ\(f\)\);/);
});

test("apps: a person is their initials in a soft circle (new look 2026-11-11: objects, never drawn people), named everywhere", async () => {
  const sunset = await read("../../src/components/ui/sunset.js");
  const av = sunset.slice(sunset.indexOf("export const Avatar"), sunset.indexOf("/** Round 38px button"));
  assert.match(av, /initials/, "initials, not a drawn person");
  assert.doesNotMatch(av, /<Svg/, "no drawn head");
  for (const f of ["../../App.js", "../../src/screens/PastorScreens.js", "../../src/screens/ChurpayPassScreen.js"]) {
    const src = await read(f);
    for (const m of src.matchAll(/<(?:Sunset)?Avatar\b[^>]*\/>/g)) assert.match(m[0], /name=\{/, `${m[0]} in ${f.split("/").pop()} gets the person's name`);
  }
});

test("CRM: a rep on the leaderboard is a person, the forecast is growth; the gift box is only the bonus", async () => {
  const src = await read("../public/super/sales-crm.js");
  assert.doesNotMatch(src, /r\.rank===1&&r\.paying\?'ob-gift'/);
  assert.doesNotMatch(src, /illoRow\('ob-gift',t\.target\?/);
  assert.doesNotMatch(src, /illoRow\('ob-gift','Nothing lost yet'/);
});

test("every Ask AI window opens with our picture: CHUR AI in the owner and church portals, and the CRM's Ask", async () => {
  assert.match(await read("../public/super/portal-tools.js"), /chur-ai-welcome"><svg class="chur-ai-welcome__illo"[^>]*><use href="#ob-ask">/);
  assert.match(await read("../public/admin/beta.html"), /chur-ai-welcome"><svg class="chur-ai-welcome__illo"[^>]*><use href="#ob-ask">/);
  const crm = await read("../public/super/sales-crm.js");
  assert.match(crm, /make\('div','chur-ai-welcome'\); var hi=illoEl\('ob-ask'\)/, "the CRM's Ask uses the same welcome card");
  assert.match(crm, /var tries=make\('div','chur-ai-prompts'\)/, "and the same suggestion pills");
  assert.match(await read("../public/admin/beta-sunset.css"), /\.chur-ai-welcome\{display:flex;align-items:center;gap:14px\}/);
});

test("Growth › Social and Brand: the pills and their pages line up, the plans open for the owner only", async () => {
  const html = await read("../public/super/beta.html");
  const growth = html.slice(html.indexOf('<section class="panel" data-panel="growth">'), html.indexOf('</section>', html.indexOf('data-page="kid-bands"')));
  const pills = [...growth.matchAll(/<span class="qa-label">([^<]+)<\/span>/g)].map((m) => m[1].toLowerCase().replace(/^kids bands$/, "kid-bands").replace(/\s+/g, "-"));
  const pages = [...growth.matchAll(/class="section-page[^"]*" data-page="([a-z-]+)"/g)].map((m) => m[1]);
  assert.deepEqual(pages, pills, "pills switch pages by position, so the order must match");
  assert.match(html, /<script src="\/super\/growth-social\.js"><\/script>/);
  assert.match(await read("../src/routes.super-company.js"), /router\.get\("\/growth\/social-plan", requireOwner/);
  assert.match(await read("../src/routes.super-company.js"), /router\.get\("\/growth\/brand-brief", requireOwner/, "the brief carries the bank vision: owner only");
  assert.match(await read("../public/super/growth-social.js"), /page\('suGrowthBrand',\{path:'\/growth\/brand-brief'/);
  const { planParts } = await import("../src/plan-fragment.js");
  const b = planParts(await read("../src/data/brand-brief.html"));
  assert.ok(b.content.startsWith('<section class="card beta-guide"'), "the brief starts at its guide card");
  assert.doesNotMatch(b.content, /<script/, "no scripts in the brief");
});

test("plans are portal pages, not a copy of the portal in a pop-up: Launch, Share raise and Social", async () => {
  const company = await read("../public/super/company.js");
  assert.match(company, /LockUI\.planPage\(host,\{path:'\/company\/launch-plan'/);
  assert.match(company, /LockUI\.planPage\(host,\{path:'\/company\/share-raise-plan'/);
  assert.doesNotMatch(company, /LockUI\.viewer\('(Launch 2027|Share raise)'/);
  const social = await read("../public/super/growth-social.js");
  assert.match(social, /LockUI\.planPage\(host,opts\)/);
  assert.match(social, /page\('suGrowthSocial',\{path:'\/growth\/social-plan'/);
  assert.doesNotMatch(social, /LockUI\.viewer\(/);
  const lock = await read("../public/super/lock-ui.js");
  assert.match(lock, /body\.setAttribute\('data-sunset-replaced','1'\)/, "the record-page tidier leaves the plan's cards alone");
  const { planParts } = await import("../src/plan-fragment.js");
  const p = planParts(await read("../src/data/social-plan.html"));
  assert.ok(p.content.startsWith('<section class="card beta-guide"'), "content starts at the guide card");
  assert.doesNotMatch(p.content, /class="rail"|class="nv-top"|<script/, "no copy of the portal's frame and no scripts");
  assert.equal(p.title, "#NeverMiss", "Social shows the #NeverMiss campaign (founder 2026-10-25), not the old 90-day plan");
  assert.match(p.content, /id="launch"/, "the launch video script");
  assert.match(p.content, /id="kit-texts"/, "the church kit texts");
});

test("a word that does something is a button in every portal and app; a word that says how things are stays a word (founder 2026-10-21)", async () => {
  const sunset = await read("../public/admin/beta-sunset.js");
  assert.match(sunset, /var ROW_ACTION_WORD = \/\^\(Activate\|Add\|[^/]*\bPreview\b[^/]*\bRemove\b[^/]*\)\\b\//, "Preview, Remove and the other verbs are row buttons");
  // new look 2026-11-11 ("see how minimal"): the Finance and Church Life overviews lost their Recurring and Care cards
  // (both have pages of their own); every row there still goes somewhere through row()'s button
  // the Forms "Trip workflow" card and its Export button went with the other explanations in Forms (founder 2026-11-20)
  for (const fix of ["'new', 'Open', go('life', 'Events')"]) assert.ok(sunset.includes(fix), `an action word goes somewhere: ${fix}`);
  const css = await read("../public/admin/beta-sunset.css");
  assert.match(css, /\.rowbtn\{gap:4px;padding:0 9px 0 12px;background:var\(--card\);box-shadow:inset 0 0 0 1px var\(--line\);color:var\(--ink\);font-size:11\.5px;font-weight:500\}/);
  assert.match(css, /\.lnk,\.tbl \.lnk,\.sunset-subview \.lnk\{display:inline-flex;align-items:center;gap:5px;height:28px;/);
  const crm = await read("../public/super/sales-crm.css");
  assert.match(crm, /\.sales-crm-text-action\{height:28px;padding:0 11px;border-radius:999px;border:1px solid var\(--line\)/);
  assert.match(await read("../public/admin/beta-reports.js"), /'<em class="rowbtn">' \+ esc\(word\)/);
  const ui = await read("../../src/components/ui/sunset.js");
  const altRow = ui.slice(ui.indexOf("export const AltRow"), ui.indexOf("export const WideButton"));
  assert.match(altRow, /borderRadius: 999, borderWidth: 1, borderColor: NLC\.line/, "the links under a screen are pills");
  assert.doesNotMatch(altRow, />·<\/Text>/, "no dots between words any more");
  const pastor = await read("../../src/screens/PastorScreens.js");
  const pAlt = pastor.slice(pastor.indexOf("const PAlt"), pastor.indexOf("\n);\n", pastor.indexOf("const PAlt")) + 3);
  assert.match(pAlt, /<AltRow actions=/, "the pastor app's links under a screen are the same pills (founder 2026-10-27)");
  assert.doesNotMatch(pAlt, /·/, "no dots between words on the pastor app either");
  const app = await read("../../App.js");
  assert.doesNotMatch(app, /<Text style=\{\{ color: art\.artDark, fontFamily: Brand\.fonts\.bodyMedium, fontSize: ui\(12\) \}\}>\{t\("Change"\)\}<\/Text>/, "Change is a pill");
  // new look 2026-11-11: Home is the church card (no switch there); the Give screen carries "Give to another church"
  // as a pill; the other giving screens still say "Switch church", never "Change" (founder 2026-10-28)
  assert.equal((app.match(/<SmallButton tone="ghost" label=\{t\("Switch church"\)\}/g) || []).length, 2);
  assert.match(app, /<NL\.SmallButton onPress=\{\(\) => switchGivingMode\(navigation, "EXTERNAL"/);
  assert.doesNotMatch(app, /label=\{t\("Change"\)\}/, "giving screens say Switch church");
});

test("Team pay says 'Sales rep' only for a Sales login, never for the owner and never twice (founder 2026-10-21)", async () => {
  const { readFile: rf } = await import("node:fs/promises");
  const js = await rf(new URL("../public/super/team-pay.js", import.meta.url), "utf8");
  const src = js.slice(js.indexOf("function roleLine"), js.indexOf("\n", js.indexOf("function roleLine")));
  const roleLine = new Function(`${src}; return roleLine;`)();
  assert.equal(roleLine("CEO", { repEmail: "ceo@churpay.com", repRole: "OWNER" }), "CEO");
  assert.equal(roleLine("Sales rep", { repEmail: "sine@churpay.com", repRole: "SALES" }), "Sales rep");
  assert.equal(roleLine("Area manager", { repEmail: "x@churpay.com", repRole: "SALES" }), "Area manager · Sales rep");
  assert.doesNotMatch(js, /repEmail\?'Sales rep':''/);
  const routes = await rf(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.equal((routes.match(/as "repRole"/g) || []).length, 2, "the team list and the payslip lines both carry the login type");
});

test("list filters (Transactions' All, Received, On its way…) are 32px pills, never underlined words (founder 2026-10-22)", async () => {
  const sunset = await read("../public/admin/beta-sunset.css");
  const dash = await read("../public/admin/dashboard.css");
  assert.match(sunset, /\.tabs span\{display:inline-flex;align-items:center;gap:6px;height:32px;padding:0 13px;border-radius:999px;border:1px solid var\(--line\)/);
  assert.match(dash, /\.ctab \.t\{display:inline-flex; align-items:center; height:32px; padding:0 13px; border-radius:999px;/);
  for (const [name, css] of [["beta-sunset.css", sunset], ["dashboard.css", dash]]) {
    assert.doesNotMatch(css, /\.(tabs span|ctab \.t)[^{]*\{[^}]*border-bottom:2px solid/, `${name}: an underlined tab is back`);
  }
});

test("a service plan's steps are buttons that take you to their part of the plan (founder 2026-10-22: 'even service plan')", async () => {
  const plans = await read("../public/admin/beta-plans.js");
  assert.match(plans, /'<button type="button" class="plan-step'/);
  for (const k of ["order", "team", "rehearsal", "publish"]) assert.match(plans, new RegExp(`data-plan-card="${k}"`), `${k} card is a jump target`);
  assert.match(plans, /var stepBtn = t\.closest\('\[data-plan-step\]'\)/);
  assert.doesNotMatch(plans, /var stepBar = '<div class="steps"/, "not the underlined progress words any more");
  assert.match(await read("../public/admin/beta-sunset.css"), /\.plan-step\{display:inline-flex;align-items:center;gap:6px;height:32px;/);
});

// Owner clean-up (founder 2026-11-10: 'my portal feels cluttered and things are all over' → 'yes do them all').
test("owner portal: every pill has one home, pills and pages line up, Pulse is the hero and Today only", async () => {
  const html = await read("../public/super/beta.html");
  const panels = {};
  for (const m of html.matchAll(/<section class="panel[^"]*" data-panel="([a-z]+)">([\s\S]*?)\n  <\/section>/g)) {
    const bar = (m[2].match(/<div class="section-tabs"[\s\S]*?\n    <\/div>/) || [""])[0];
    const pills = [...bar.matchAll(/<span class="qa-label">([^<]+)<\/span>/g)].map((x) => x[1]);
    const pages = [...m[2].matchAll(/\n    <div class="section-page[^"]*" data-page="/g)].length;
    panels[m[1]] = pills;
    if (pills.length) assert.equal(pages, pills.length, `${m[1]}: pills switch pages by position`);
  }
  const homes = {
    money: ["Payouts", "Transactions", "Funds", "Card giving"],
    // Books added by the founder 2026-11-18 ("Yes, build it": the accountant's ledger, trial balance and balance sheet)
    finance: ["Overview", "Income", "Costs", "Loans", "Profit and loss", "Plan vs actual", "By office", "Books"],
    board: ["Scorecard", "Cohorts", "Unit economics", "Forecast", "Investor update", "Investor measures", "Investor pack", "Share raise", "Risks and decisions"],
    company: ["Who we are", "Record", "Policies", "Goals", "Owners", "Documents", "Launch", "Strategy", "CP Bank plan", "CP Bank future"],
    growth: ["Analytics", "Website", "App", "Marketplace", "Kit stock", "Projects", "Social", "Brand", "Kids bands"],
  };
  for (const [panel, pills] of Object.entries(homes)) assert.deepEqual(panels[panel], pills, panel);
  assert.ok(panels.crm.includes("Card giving prices"), "Card giving prices stays in the CRM (founder 2026-11-09)");
  assert.ok(!panels.crm.includes("Kit stock"));
  assert.ok(panels.admin.includes("Alerts"), "the rail's bell opens Admin › Alerts");
  const seen = {};
  for (const [panel, pills] of Object.entries(panels)) for (const p of pills) if (!["Overview", "Plan vs actual"].includes(p)) { assert.ok(!seen[p], `${p} is in ${seen[p]} and ${panel}`); seen[p] = panel; }
  const sunset = await read("../public/super/super-sunset.js");
  assert.doesNotMatch(sunset, /overviews: \{[^}]*pulse:/, "Pulse has no cards under Today");
  assert.doesNotMatch(sunset, /overviews: \{[^}]*money:/, "Money opens on Payouts");
  assert.match(sunset, /'finance:finincome': financeIncomeSubview/, "fees and subscription invoices sit in Finance › Income");
  assert.match(html, /panelActive\('finance','board','company'\)/, "finance.js draws Board and Company pills too");
  assert.match(html, /panelActive\('company','board'\)/, "company.js draws Board › Share raise");
  assert.match(await read("../public/super/card-giving.js"), /data-panel="money"\] \.section-tabs button/);
  assert.match(await read("../src/routes.super-today.js"), /\["growth", "Kit stock"\]/);
});
