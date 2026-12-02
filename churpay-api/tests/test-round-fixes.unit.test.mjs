// Fixes from the 27–28 November 2026 test round (founder: "fix the seven"). The numbers are the findings in
// output/test-round-2026-11-28/findings.md. Real requests for each are in tests/working-lock/flows.mjs.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { claimOnce, repeatKey } from "../src/repeat-guard.js";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

/** A stand-in for the repeat_guards table. */
function fakeDb() {
  const rows = new Map();
  return {
    rows,
    async none(sql, params = []) {
      if (/^update repeat_guards/.test(sql)) { const r = rows.get(params[0]); if (r) r.result_id = params[1]; }
      else if (/^delete from repeat_guards where guard_key = \$1 and result_id is null/.test(sql)) { if (rows.get(params[0])?.result_id == null) rows.delete(params[0]); }
    },
    async oneOrNone(sql, params = []) {
      if (/^insert into repeat_guards/.test(sql)) { if (rows.has(params[0])) return null; rows.set(params[0], { result_id: null }); return { guard_key: params[0] }; }
      if (/^select result_id/.test(sql)) return rows.get(params[0]) || null;
      return null;
    },
  };
}

// 22: a broadcast went out twice on a double click
test("the second identical request is a repeat and gets the first one's result", async () => {
  const db = fakeDb();
  const parts = ["church-1", "user-1", "ALL_MEMBERS", "", "Title", "Body", "IN_APP", ""];
  const first = await claimOnce(db, "broadcast", parts);
  const second = await claimOnce(db, "broadcast", parts, { wait: async () => {} });
  assert.equal(first.first, true);
  assert.equal(second.first, false);
  await first.done("11111111-1111-4111-8111-111111111111");
  assert.equal(await second.result(), "11111111-1111-4111-8111-111111111111");
  assert.equal((await claimOnce(db, "broadcast", [...parts.slice(0, 4), "Another title", ...parts.slice(5)])).first, true, "different words are a different send");
  assert.equal((await claimOnce(db, "broadcast", ["church-2", ...parts.slice(1)])).first, true, "another church is a different send");
  assert.notEqual(repeatKey("a", ["ab", "c"]), repeatKey("a", ["a", "bc"]), "parts do not run together");
});

test("a send that failed before saving anything frees the claim, and a missing table never blocks a send", async () => {
  const db = fakeDb();
  const first = await claimOnce(db, "broadcast", ["x"]);
  await first.release();
  assert.equal((await claimOnce(db, "broadcast", ["x"])).first, true);
  const broken = { none: async () => { const e = new Error("no table"); e.code = "42P01"; throw e; }, oneOrNone: async () => null };
  assert.equal((await claimOnce(broken, "broadcast", ["x"])).first, true);
});

test("the broadcast route claims the send, answers a repeat with the first broadcast, and frees the claim on failure", () => {
  const main = read("src/routes.payments.js");
  assert.match(main, /sendClaim = await claimOnce\(db, "broadcast", \[churchId, req\.user\?\.id, segmentKey,/);
  assert.match(main, /if \(!sendClaim\.first\) \{\s+const firstId = await sendClaim\.result\(\);[\s\S]{0,300}if \(existing\) return answerAlreadySent\(existing\);\s+return res\.status\(409\)/);
  assert.match(main, /await sendClaim\.done\(broadcastRow\.id\);/);
  assert.match(main, /if \(sendClaim\?\.first\) await sendClaim\.release\(\);/);
  assert.match(read("migrations/20261128_0900__repeat_guards.sql"), /create table if not exists repeat_guards/);
});

// 21: a member who switched WhatsApp off in the app still got WhatsApp if they once said yes at the visitor desk
test("the member's own WhatsApp switch wins over a yes kept on the church's profile of them", () => {
  const router = read("src/messaging-router.js");
  assert.match(router, /case when mmc\.member_id is not null then mmc\.whatsapp_opt_in else coalesce\(p\.whatsapp_consent, false\) end\) as "whatsappConsent"/);
  assert.doesNotMatch(router, /whatsapp_consent, false\) or coalesce\(mmc\.whatsapp_opt_in/);
  const visiting = read("src/visiting-members.js");
  assert.match(visiting, /coalesce\(\(select whatsapp_opt_in from member_message_consent[^)]*\),\s+\(select whatsapp_consent from church_member_profiles/);
});

// 8: the same typed amount was saved differently depending on the box
test("typed money is read the same way everywhere: the last comma or point is cents, three digits after one is thousands", async () => {
  const { readTypedMoney } = await import("../src/money-input.js");
  const cases = { "1.500,50": 1500.5, "1,500.50": 1500.5, "1 500,50": 1500.5, "1500,5": 1500.5, "1,5": 1.5, "0,5": 0.5, "10,00": 10, "1,500": 1500, "1.500": 1500, "1.500.000": 1500000, "R 2 000": 2000, "12.5": 12.5, "100": 100, "-50,25": -50.25 };
  for (const [typed, amount] of Object.entries(cases)) assert.equal(readTypedMoney(typed), amount, typed);
  for (const bad of ["abc", "", "12abc", "1e3", null, undefined]) assert.ok(Number.isNaN(readTypedMoney(bad)), String(bad));
  assert.equal(readTypedMoney(2.125), 2.13, "a real number is not re-read as text");
  assert.equal(readTypedMoney(12.5), 12.5);
});

test("the portal's reader and the API's reader agree, and no file keeps its own older copy", async () => {
  const { readTypedMoney } = await import("../src/money-input.js");
  const app = read("public/admin/beta-app.js");
  const body = app.slice(app.indexOf("function readMoney(value){"), app.indexOf("window.betaReadMoney = readMoney;"));
  const portal = new Function(`${body}; return readMoney;`)();
  for (const typed of ["1.500,50", "1,500.50", "1 500,50", "1,5", "1,500", "1.500", "50,000", "0,5", "R1 250", "99", "7.5", "1.500.000"]) {
    assert.equal(Math.round(portal(typed) * 100) / 100, readTypedMoney(typed), typed);
  }
  for (const file of ["src/routes.purchase.js", "src/routes.pass-it-on.js", "src/routes.finance-close.js"]) {
    const text = read(file);
    assert.match(text, /import \{ readTypedMoney \} from "\.\/money-input\.js";/, file);
    assert.doesNotMatch(text, /includes\(","\) && !\w+\.includes\("\."\)/, `${file} keeps an older reader`);
    assert.match(text, /String\(v \?\? ""\)\.trim\(\) === "" \? 0 : readTypedMoney\(v\)/, `${file}: an empty box is still 0`);
  }
  assert.match(read("public/admin/beta-ledger.js"), /window\.betaReadMoney \? window\.betaReadMoney\(v\)/);
  assert.match(read("public/admin/beta-purchase.js"), /window\.betaReadMoney \? window\.betaReadMoney\(form\.monthlyLimit\.value\)/);
});

// 11–14: downloads that silently left things out
test("downloads hold everything: every person, every gift up to 50,000, and up to 5,000 givers on the 18A list", () => {
  const app = read("public/admin/beta-app.js");
  const people = app.slice(app.indexOf("exportMembers:function(payload){"), app.indexOf("importMembersPreview:function(payload){"));
  assert.match(people, /function nextPage\(offset\)\{[\s\S]*member-profiles' \+ buildQuery\(\{ limit:PAGE, offset:offset \}\)[\s\S]*if\(rows\.length === PAGE && offset \+ PAGE < 200000\) return nextPage\(offset \+ PAGE\);/);
  assert.doesNotMatch(people, /arrayOf\(live\.profiles\)/, "the file is not built from the first page on screen");
  assert.match(app, /transactions\/export' \+ buildQuery\(\{ limit:50000 \}\)/);
  const main = read("src/routes.payments.js");
  const tx = main.slice(main.indexOf('  "/admin/dashboard/transactions/export",\n  requireStaff,'));
  assert.match(tx.slice(0, 700), /Number\(req\.query\.limit \|\| 50000\), 1\), 50000\)/);
  const st = main.slice(main.indexOf('router.get("/admin/statements/export"'));
  assert.match(st.slice(0, 600), /Number\(req\.query\.limit \|\| 50000\), 1\), 50000\)/);
  assert.match(main, /order by d\.total_amount desc, d\.donor_name asc\s+limit 5000 --/);
});

// 5, 6, 7: sign-ins that saw too much inside their own church
test("gifts with the giver's name and the money summaries are for the admin, finance and the pastor", () => {
  const main = read("src/routes.payments.js");
  assert.match(main, /const canViewChurchWideTransactions = CHURCH_MONEY_ROLES\.has\(role\);/);
  assert.doesNotMatch(main, /const canViewChurchWideTransactions = isChurchStaffRole\(role\);/);
  assert.match(main, /"\/pastor\/finance\/overview",\s+requireChurchLifeStaff,\s+requireChurchGrowthActive,\s+requireChurchMoneyRole,/);
  for (const route of ["/admin/finance/in-out", "/admin/finance/branches"]) {
    assert.ok(main.includes(`router.get("${route}", requireStaff, requireAdminPortalTabsAny("dashboard", "transactions", "statements"), requireChurchMoneyRole,`), route);
  }
});

test("households are for the admin, the pastor, the secretary and finance, and never a tablet sign-in", () => {
  const main = read("src/routes.payments.js");
  assert.match(main, /const CHURCH_HOUSEHOLD_ROLES = new Set\(\["admin", "super", "pastor", "secretary", "finance"\]\);/);
  assert.match(main, /if \(!isKioskAccount\(req\.user\) && CHURCH_HOUSEHOLD_ROLES\.has\(normalizeChurchStaffRole\(req\.user\?\.role\)\)\) return next\(\);/);
  const routes = main.match(/router\.(get|post|patch|delete)\("\/admin\/households[^"]*",[^\n]*/g) || [];
  assert.equal(routes.length, 10);
  for (const line of routes) assert.match(line, /requireStaff, requireAdminPortalTabsAny\("people", "dashboard"\), requireChurchHouseholdRole,/, line.slice(0, 70));
});

// 3: give page in dark mode: "Continue to pay" was white on near-white and typed details near-white on white
test("on the give page the button's words and the detail boxes follow dark mode", () => {
  const css = read("public/assets/brand/give-sunset.css");
  assert.match(css, /\.btn,#payBtn,\.project-mode \.btn\{background:var\(--cp-action\)!important;color:var\(--cp-on-action,#fff\)!important;/);
  assert.match(css, /\.field input,\.field select\{background:var\(--cp-surface,#fff\)!important;/);
  assert.match(css, /--cp-action:#E8ECEF;--cp-on-action:#111827/, "dark mode: a pale button with dark words");
  assert.doesNotMatch(css.slice(css.indexOf("@media not (prefers-color-scheme:dark)")).split("}")[0], /--cp-on-action/, "by day the words stay white");
});

// 4: an expired or wrong giving link kept "Loading", R 0.00 and a working pay button on screen
test("a giving link that cannot take a gift says so and takes the pay form away", () => {
  const page = read("public/giving-link.html");
  assert.match(page, /function pageUnavailable\(message\) \{[\s\S]*document\.querySelector\("\.amount-panel"\), document\.getElementById\("payForm"\)\];[\s\S]*gone\[i\]\.hidden = true;[\s\S]*payBtn\.disabled = true;/);
  assert.match(page, /\[hidden\] \{ display: none !important; \}/);
  for (const words of ["Invalid link. Token is missing.", "This giving link is not available.", "This giving link is not active."]) assert.ok(page.includes(`pageUnavailable("${words}")`), words);
  assert.match(page, /init\(\)\.catch\(function \(err\) \{\s+pageUnavailable\(/);
  assert.match(page, /if \(\/\^\(localhost\|127\\\.0\\\.0\\\.1\|\\\[::1\\\]\)\$\/\.test\(location\.hostname\)\) return "";/, "a copy on this computer never calls the live system");
});

// 2: the button named "Close" locked the church's books in one click
test("closing the books asks first, with the day in the question", () => {
  const js = read("public/admin/beta-close.js");
  assert.match(js, /window\.betaConfirm\('Nothing dated on or before ' \+ day\(until\) \+ ' can be changed after this\. The books can be opened again here\.', \{ title: 'Close the books up to ' \+ day\(until\) \+ '\?', confirmText: 'Close the books' \}\)/);
  assert.match(js, /ask\.then\(function \(yes\) \{ if \(yes\) save\(\{ lockedUntil: until, note: note \}, lockBtn,/);
});

// Founder 2026-11-28: "regarding give on web we cant say email is optional while paystack requires it"
test("the web give page and the giving-link page ask for the email; neither calls it optional", () => {
  const give = read("public/give.html");
  assert.match(give, /<span>Email \(required\)<\/span>\s+<input id="payerEmail" type="email" autocomplete="email" required \/>/);
  assert.doesNotMatch(give, /Email \(optional\)/);
  assert.match(give, /showError\("Full name, phone number and email are required\."\);/);
  const link = read("public/giving-link.html");
  assert.match(link, /<span>Email<\/span>\s+<input id="payerEmail" type="email" autocomplete="email" placeholder="your@email\.com" required \/>/);
  assert.doesNotMatch(link, /Email optional/);
});

// 2026-12-01: Expo answered 503 for under a minute; three tries inside 45 seconds gave one push up for good
test("a notification is tried five times over about half an hour before it is given up", async () => {
  const { outboxRetryDelayMs } = await import("../src/outbox-retry.js");
  assert.deepEqual([1, 2, 3, 4, 5, 9].map((n) => outboxRetryDelayMs(60000, n) / 60000), [1, 3, 9, 18, 18, 18]);
  assert.equal(outboxRetryDelayMs(60000, 0), 60000);
  const jobs = read("src/notification-jobs.js");
  assert.match(jobs, /parseIntEnv\("NOTIFICATION_OUTBOX_MAX_RETRIES", 5\)/);
  assert.match(jobs, /parseIntEnv\("NOTIFICATION_OUTBOX_RETRY_BASE_MS", 60000\)/);
  assert.match(jobs, /const delayMs = outboxRetryDelayMs\(retryBaseMs, attemptCount\);/);
});

// Founder 2026-12-01, looking at the Pastor's month email: "the colors are old"
test("the Pastor's month email uses the new look's colours, not the old coral", () => {
  const src = read("src/pastor-month.js");
  assert.doesNotMatch(src, /background:#E07A5F|color:#A84B34/i);
  assert.match(src, /<div style="background:#09A895;border-radius:6px;height:12px;width:\$\{w\}%">/);
  assert.match(src, /<div style="font-size:11px;color:#5B6360;margin-top:4px">\$\{esc\(sub\)\}<\/div>/);
});

// Founder 2026-12-01, on the owner's Notifications window: "align close button"
test("a wide owner window's header keeps to the same edges as the content under it", () => {
  const css = read("public/assets/newlook/forms.css");
  assert.match(css, /body \.beta-modal\.beta-form-modal\.sales-crm-wide > \.beta-form-modal__head\{padding-left:20px!important;padding-right:20px!important\}/);
  assert.match(css, /\.sales-crm-wide \.sales-crm-modal-body\{[^}]*padding:16px 20px 20px!important/);
});

// Founder 2026-12-01: "fix the favicon of portals to be the same size as of website"
test("every page uses the website's own tab icon files", () => {
  const same = (a, b) => assert.ok(fs.readFileSync(new URL(`../${a}`, import.meta.url)).equals(fs.readFileSync(new URL(`../${b}`, import.meta.url))), `${a} is the website's file`);
  same("public/assets/brand/favicon-32.png", "../churpay-site/public/favicon-32.png");
  same("public/favicon.png", "../churpay-site/public/favicon.png");
  same("public/apple-touch-icon.png", "../churpay-site/public/apple-touch-icon.png");
  for (const page of ["public/admin/beta.html", "public/admin/index.html", "public/super/beta.html", "public/super/login/index.html", "public/give.html", "public/member/index.html"]) {
    const html = read(page);
    assert.match(html, /<link rel="icon" href="\/assets\/brand\/favicon-32\.png\?v=4" sizes="32x32" type="image\/png" \/>/, page);
    assert.doesNotMatch(html, /favicon\.ico\?v=20260915icon2/, page);
  }
});

// 2026-12-01: the first try put the icon at /favicon-32.png. The live web server only passes on the root files it
// lists by name, so the file answered "not found" on live although it worked on the test copy.
test("an icon a page names sits where the live web server passes it on", () => {
  const nginx = read("deploy/nginx.churpay-api.conf");
  const named = new Set(Array.from(nginx.matchAll(/location = (\/[^\s{]+)/g), (m) => m[1]));
  for (const page of ["public/admin/beta.html", "public/super/beta.html", "public/give.html", "public/member/index.html", "public/not-found.html"]) {
    for (const m of read(page).matchAll(/<link[^>]+rel="(?:icon|apple-touch-icon)"[^>]*href="([^"?]+)/g)) {
      assert.ok(/^\/(assets|admin|super|brand)\//.test(m[1]) || named.has(m[1]), `${page}: ${m[1]} is not passed on by the live web server`);
    }
  }
});

// Founder 2026-12-01: "x for closing is not aligned portal"
test("the church portal's Notifications header keeps to the list's edges, and a button put away stays away", () => {
  const css = read("public/admin/beta-sunset.css");
  assert.match(css, /body \.beta-modal\.beta-form-modal\.notif-modal > \.beta-form-modal__head\{padding-left:20px!important;padding-right:20px!important\}/);
  assert.match(css, /\.notif-modal \.notif-body\{padding:18px 20px 22px!important/);
  assert.match(css, /\.notif-tools \[hidden\]\{display:none!important\}/);
  assert.match(read("public/admin/beta.html"), /<button id="notificationDigestBack" class="btn ghost" type="button" hidden>All notifications<\/button><button id="notificationDigestPage" class="btn ghost" type="button" hidden><\/button>/);
});

// Founder 2026-12-01, on the password reset email: "open churpay gives us error 404 do we need for every email as it
// confuses people". A code email has nothing to open: the person types the code where they already are.
test("the two code emails carry no button, and no email button points at the bare API address", () => {
  const auth = read("src/routes.auth.js");
  const reset = auth.slice(auth.indexOf('subject: "Reset your Churpay password"'), auth.indexOf('subject: "Reset your Churpay password"') + 900);
  assert.doesNotMatch(reset, /actionLabel|actionUrl/);
  const twoFactor = read("src/login-two-factor.js");
  const signIn = twoFactor.slice(twoFactor.indexOf('headline: "Sign-In Security Check"'), twoFactor.indexOf('headline: "Sign-In Security Check"') + 700);
  assert.doesNotMatch(signIn, /actionLabel|actionUrl/);
  for (const file of fs.readdirSync(new URL("../src/", import.meta.url)).filter((f) => f.endsWith(".js"))) {
    assert.doesNotMatch(read(`src/${file}`), /actionUrl:\s*normalizePublicApiBase\(\),/, `${file}: a button to an address with no page`);
  }
});

// Founder 2026-12-02: "on emails i think we should remove open button all of them as it is misleading". A button
// that only says "Open Churpay" sends people to the website's front page (or, once, to a page with nothing on it).
test("no email carries a plain Open Churpay button", () => {
  for (const file of fs.readdirSync(new URL("../src/", import.meta.url)).filter((f) => f.endsWith(".js"))) {
    assert.doesNotMatch(read(`src/${file}`), /actionLabel:\s*"Open Chur[Pp]ay"/, `${file} still has an Open Churpay button`);
    assert.doesNotMatch(read(`src/${file}`), /(buttonLabel|label):[^\n]*"Open Chur[Pp]ay"/, `${file} still has an Open Churpay button or link`);
  }
});

// Founder 2026-12-02: "what stayed is now linked to correct links?" Each address below was opened signed in on the
// test copy and landed on the page named; before, the payout, subscription, onboarding, alerts, CRM and church links
// all opened the portal's Home or Pulse, and the receipts' buttons opened a "Church not found" giving page.
test("every email button opens the page it is about", () => {
  const want = {
    "src/payout-notification-email.js": ['portalUrl("/admin/portal#giving/payouts")', 'portalUrl("/admin/portal#admin/integrations")', 'portalUrl("/super/portal#money/payouts")'],
    "src/notification-jobs.js": ["/super/portal#churches/onboarding"],
    "src/routes.onboarding-document-asks.js": ["/super/portal#churches/onboarding"],
    "src/routes.public-feedback.js": ["/super/portal#crm/ratings"],
    "src/subscription-failure-email.js": ["/super/portal#church-${", '"/admin/portal#admin/subscription"'],
    "src/church-subscriptions.js": ["/admin/portal#admin/subscription"],
    "src/subscription-email.js": ["/admin/portal#admin/subscription"],
    "src/sales-digest-jobs.js": ["/super/portal#crm/pipeline", "/super/portal#crm/activity"],
    "src/sales-team-activity.js": ["/super/portal#crm/activity"],
  };
  for (const [file, parts] of Object.entries(want)) for (const part of parts) assert.ok(read(file).includes(part), `${file}: ${part}`);
  for (const file of fs.readdirSync(new URL("../src/", import.meta.url)).filter((f) => f.endsWith(".js"))) {
    const text = read(`src/${file}`);
    assert.doesNotMatch(text, /actionUrl:[^\n]*(\/admin\/#|\/super\/#|\/admin\/setup\?|\/super\/churches\/|\/super\/onboarding|\/give`)/, `${file}: an address that opens the wrong page`);
    assert.doesNotMatch(text, /actionLabel:\s*"(View|Visit) ChurPay"/, `${file}: a button that only opens the website`);
  }
});

test("the owner portal opens the tab and pill, or the church, an email's address names", () => {
  const page = read("public/super/beta.html");
  assert.match(page, /var church=\/\^#church-\(\[0-9a-f-\]\{36\}\)\$\/i\.exec\(hash\);\s+if\(church\)\{ window\.setTimeout\(function\(\)\{ openChurchDetail\(church\[1\]\); \}, 700\); return; \}/);
  assert.match(page, /var tab=document\.querySelector\('#nav button\[data-tab="'\+m\[1\]\+'"\]'\);/);
  assert.match(page, /return slug\(b\.innerText\)===m\[2\];/);
});
