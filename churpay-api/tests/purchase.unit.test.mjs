// Purchase, step 1 (founder 2026-10-27: e-procurement named "Purchase"; quotes from R2 000; Church+ and a R199 Growth
// add-on; ministry leaders ask). Rules, the router's guards and the portal wiring.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { approvalSteps, quotesNeeded, nextStep, rolesForStep, splitWarning, purchaseSettings, formatRef, PURCHASE_ADDON } from "../src/purchase-rules.js";

test("who says yes and how many quotes, by amount", () => {
  assert.deepEqual(approvalSteps(1500), ["TREASURER"]);
  assert.deepEqual(approvalSteps(9999), ["TREASURER"]);
  assert.deepEqual(approvalSteps(18500), ["TREASURER", "PASTOR"]);
  assert.deepEqual(approvalSteps(26000), ["TREASURER", "PASTOR", "COUNCIL"]);
  assert.equal(quotesNeeded(1999.99), 1);
  assert.equal(quotesNeeded(2000), 3);
  assert.equal(nextStep(18500, ["TREASURER"]), "PASTOR");
  assert.equal(nextStep(18500, ["TREASURER", "PASTOR"]), null);
  const own = purchaseSettings({ quote_from: 5000, pastor_from: 15000, council_from: 50000 });
  assert.equal(quotesNeeded(4000, own), 1);
  assert.deepEqual(approvalSteps(18500, own), ["TREASURER", "PASTOR"]);
});

test("the pastor step falls to an admin only when the church has no pastor login", () => {
  assert.deepEqual(rolesForStep("PASTOR"), ["pastor"]);
  assert.deepEqual(rolesForStep("PASTOR", { churchHasPastor: false }), ["pastor", "admin"]);
  assert.ok(rolesForStep("TREASURER").includes("finance"));
});

test("an order split to stay under a limit is flagged", () => {
  assert.equal(splitWarning(9000, []), "");
  assert.match(splitWarning(9000, [{ amount: 6000 }]), /1 other ask to this supplier in the last 30 days brings the total to R15 000, which needs the treasurer and the pastor to approve\./);
  assert.match(splitWarning(1500, [{ amount: 1000 }]), /three quotes/);
  assert.equal(splitWarning(500, [{ amount: 400 }]), "");
});

test("numbers and the add-on price", () => {
  assert.equal(formatRef("PO", 2026, 14), "PO-2026-0014");
  assert.equal(PURCHASE_ADDON.monthlyCents, 19900);
  assert.equal(PURCHASE_ADDON.annualCents, 199000);
});

test("the router guards: plan, second person, declaration, reasons", async () => {
  const src = await readFile(new URL("../src/routes.purchase.js", import.meta.url), "utf8");
  assert.match(src, /if \(tier === "CHURCH_PLUS" \|\| tier === "ENTERPRISE"\) return \{ state: "INCLUDED", tier \};/);
  assert.match(src, /return \{ \.\.\.addonState\(addon\), tier, openInvoice: invoice \|\| null, card \};/);
  assert.match(src, /Someone else must confirm a bank account you typed in\./);
  assert.match(src, /You asked for this, so someone else must approve it\./);
  assert.match(src, /Confirm you are not related to the supplier and gain nothing from this\./);
  assert.match(src, /Say why you chose a quote that is not the cheapest\./);
  assert.match(src, /needs \$\{needed\} quotes/);
  const payments = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  assert.match(payments, /router\.use\(createPurchaseRouter\(\{ db, requireStaff \}\)\);/);
});

test("the portal shows Money › Purchase to askers and approvers, and the owner can switch the add-on on", async () => {
  const app = await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");
  assert.match(app, /purchase:\{ title:'Purchase'/);
  assert.match(app, /if\(panelName === 'giving' && sectionKey === 'purchase'\) return betaPurchaseVisible\(\);/);
  const html = await readFile(new URL("../public/admin/beta.html", import.meta.url), "utf8");
  assert.match(html, /data-section="purchase"/);
  assert.match(html, /\/admin\/beta-purchase\.js/);
  const sunset = await readFile(new URL("../public/admin/beta-sunset.js", import.meta.url), "utf8");
  assert.match(sunset, /\['purchase', 'Purchase', \[\]\]/);
  const page = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(page, /Keep Purchase · R199 a month/);
  assert.doesNotMatch(page, /backdrop[^\n]*addEventListener\('click', *closeModal\)/, "forms never close on a tap outside");
  const owner = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(owner, /id="suDetailPurchaseAddon"/);
  const superRoutes = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(superRoutes, /router\.post\("\/churches\/:churchId\/addons\/purchase", requireSuperOwner/);
});

test("step 2: an invoice more than 5% off the order stops for the treasurer", async () => {
  const { invoiceDiffers } = await import("../src/purchase-rules.js");
  assert.equal(invoiceDiffers(18500, 18500), false);
  assert.equal(invoiceDiffers(18500, 19425), false, "exactly 5% is fine");
  assert.equal(invoiceDiffers(18500, 19500), true);
  assert.equal(invoiceDiffers(18500, 17000), true);
});

test("step 2: paying needs the delivery, a matching invoice and a confirmed bank account, and becomes an approved expense matched to the bank line", async () => {
  const src = await readFile(new URL("../src/routes.purchase.js", import.meta.url), "utf8");
  assert.match(src, /if \(!o\.received_all\) throw fail\(409, "Confirm it arrived first\."/);
  assert.match(src, /The treasurer must accept the difference first\./);
  assert.match(src, /Confirm the supplier's bank account first/);
  assert.match(src, /values \(\$1,\$2,\$3,null,\$4,\$5,\$6,\$7,'PURCHASE',\$8,\$9,'APPROVED',now\(\),\$10,\$11,\$11,\$12\) returning id/);
  assert.match(src, /is already on \$\{same\.po_number\}/, "the same invoice number twice is refused");
  assert.match(src, /if \(lines\.length !== 1\) continue;/, "a bank line is matched only when there is exactly one");
  assert.match(src, /if \(rivals\.n\) continue;/);
  const payments = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  assert.match(payments, /const purchaseMatched = await matchPurchaseBankLines\(db, churchId\)/);
  const page = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(page, /Bank account changed after the order/);
  assert.match(page, /data-pu-pay/);
});

test("step 3: a supplier sends a quote or the invoice from a link, no account, under /o/ (nginx already passes it)", async () => {
  const src = await readFile(new URL("../src/routes.purchase.js", import.meta.url), "utf8");
  assert.match(src, /return `\$\{PUBLIC_BASE\(\)\}\/o\/s\/\$\{row\.token\}`;/);
  assert.match(src, /r\.post\("\/public\/purchase-link\/:token"/);
  assert.match(src, /l\.kind === "QUOTE" \? l\.request_status === "QUOTING"/, "a quote link closes when the ask goes for approval");
  assert.match(src, /if \(!file\) throw fail\(422, "Attach the invoice as a PDF or a photo\."\);/);
  assert.match(src, /actionLabel: invoiceUrl \? "Send your invoice" : ""/, "the order email carries the invoice link");
  const index = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(index, /app\.get\("\/o\/s\/:token"/);
  const page = await readFile(new URL("../public/supplier.html", import.meta.url), "utf8");
  assert.match(page, /\/api\/public\/purchase-link\//);
  const portal = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(portal, /data-pu-link="QUOTE" data-email="1">Email the link</);
});

test("step 3: the apps — leaders ask, the pastor gives their yes, and a leader sees only their own asks", async () => {
  const screen = await readFile(new URL("../../src/screens/PurchaseScreen.js", import.meta.url), "utf8");
  assert.match(screen, /askToBuy\(/);
  assert.match(screen, /decidePurchase\(x\.id, \{ decision, notRelated, note \}\)/);
  assert.match(screen, /<OptToggle title=\{t\("I am not related to this supplier"\)\}/);
  const app = await readFile(new URL("../../App.js", import.meta.url), "utf8");
  assert.match(app, /<Stack\.Screen name="Purchase" component=\{PurchaseScreen\} \/>/);
  assert.match(app, /if \(key === "purchase"\) return PURCHASE_ASK_ROLES\.has/);
  const pastor = await readFile(new URL("../../src/screens/PastorScreens.js", import.meta.url), "utf8");
  assert.match(pastor, /<PPurchaseWaiting navigation=\{navigation\} \/>/);
  assert.match(pastor, /<PRow icon="ob-checklist" title=\{t\("Purchase"\)\}/);
  const src = await readFile(new URL("../src/routes.purchase.js", import.meta.url), "utf8");
  assert.match(src, /requests\.filter\(\(x\) => seesAll \|\| x\.requestedBy === req\.user\.id\)/);
  assert.match(src, /suppliers: seesAll \? suppliers : \[\]/);
});

test("the add-on: one free month the church starts itself, then kept on an invoice with grace, owner-given stays on", async () => {
  const { addonState } = await import("../src/purchase-billing.js").catch(() => ({}));
  const src = await readFile(new URL("../src/purchase-billing.js", import.meta.url), "utf8");
  const fn = new Function(`${src.slice(src.indexOf("export function addonState"), src.indexOf("/**\n * Daily:")).replace("export function", "function")}; return addonState;`)();
  const now = new Date("2026-11-10T10:00:00Z");
  assert.equal(fn(null, now).state, "ADDON_AVAILABLE");
  assert.equal(fn({ status: "TRIAL", trial_started_at: "2026-10-27", trial_ends_at: "2026-11-27" }, now).state, "TRIAL");
  assert.equal(fn({ status: "TRIAL", trial_started_at: "2026-10-01", trial_ends_at: "2026-11-01" }, now).state, "TRIAL_ENDED");
  assert.equal(fn({ status: "ACTIVE", grace_until: "2026-12-11", trial_started_at: "2026-10-01" }, now).state, "ADDON", "kept: open while the first invoice is within its grace");
  assert.equal(fn({ status: "ACTIVE", grace_until: "2026-11-01", trial_started_at: "2026-10-01" }, now).state, "LAPSED");
  assert.equal(fn({ status: "ACTIVE", paid_until: "2026-12-01" }, now).state, "ADDON");
  assert.equal(fn({ status: "ACTIVE", owner_granted: true }, now).state, "ADDON");
  assert.match(src, /where church_addons\.trial_started_at is null and church_addons\.status <> 'ACTIVE'/, "one free month per church");
  const inv = await readFile(new URL("../src/subscription-invoices.js", import.meta.url), "utf8");
  assert.match(inv, /if \(claimed\.kind === "ADDON"\) \{/);
  assert.match(inv, /'ADDON'\) returning \*`/);
  const fin = await readFile(new URL("../src/routes.super-finance.js", import.meta.url), "utf8");
  assert.match(fin, /coalesce\(i\.kind, 'PLAN'\) in \('PLAN', 'ADDON'\)/, "add-on income counts with subscriptions");
  const page = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(page, /Start the free month/);
  assert.match(page, /Keep Purchase · R199 a month/);
  void addonState;
});

test("the add-on by card: Paystack checkout to Churpay's own account, the webhook pays the invoice, renewals charge the kept card", async () => {
  const src = await readFile(new URL("../src/purchase-billing.js", import.meta.url), "utf8");
  assert.match(src, /export const ADDON_CARD_REFERENCE_PREFIX = "CPADD-";/);
  assert.match(src, /channels: \["card"\],/);
  assert.match(src, /callback_url: `\$\{portalBase\(\)\}\/admin\/portal\?addonpay=\$\{encodeURIComponent\(reference\)\}`,/, "no #hash for Paystack to append into");
  assert.match(src, /paid_method='CARD'/);
  assert.match(src, /if \(authorization\?\.authorization_code && authorization\.reusable !== false\)/, "only a reusable card is kept");
  assert.match(src, /"\/transaction\/charge_authorization"/);
  assert.match(src, /emailInvoice: !card\?\.card_authorization/, "a card renewal does not email an EFT invoice first");
  const gateway = await readFile(new URL("../src/payments/paystack-gateway.js", import.meta.url), "utf8");
  assert.match(gateway, /if \(reference\.startsWith\(ADDON_CARD_REFERENCE_PREFIX\)\) \{/);
  const jobs = await readFile(new URL("../src/subscription-jobs.js", import.meta.url), "utf8");
  assert.match(jobs, /m\.runPurchaseAddonJobs\(\{ paystack: g\.paystackApi \}\)/);
  const page = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(page, /Keep Purchase · R199 a month by card/);
  assert.match(page, /\/api\/admin\/purchase\/pay-card\/verify/);
});

test("the AGM report: what was bought, from whom, against which line, and where the rules were bent", async () => {
  const src = await readFile(new URL("../src/routes.purchase.js", import.meta.url), "utf8");
  assert.match(src, /route\("get", "\/admin\/purchase\/report"/);
  assert.match(src, /The report is for the church office and the pastor\./);
  for (const k of ["fewerQuotes", "notCheapest", "emergency", "council", "split", "differences", "notOnStatement", "bankChanges"]) assert.ok(src.includes(`${k}:`), k);
  const page = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(page, /\['report', 'AGM report', null\]/);
  assert.match(page, /Print for the AGM/);
  assert.match(page, /Download the purchases \(CSV\)/);
});

test("a church stops the add-on itself: works to the end of the paid time, nothing more invoiced or charged, the card removed", async () => {
  const src = await readFile(new URL("../src/purchase-billing.js", import.meta.url), "utf8");
  const fn = new Function(`${src.slice(src.indexOf("export function addonState"), src.indexOf("/**\n * Daily:")).replace("export function", "function")}; return addonState;`)();
  const now = new Date("2026-11-10T10:00:00Z");
  assert.equal(fn({ status: "ACTIVE", paid_until: "2026-11-20", stopped_at: "2026-11-05" }, now).state, "ADDON", "stopped but paid up: still on");
  assert.equal(fn({ status: "ACTIVE", paid_until: "2026-11-01", stopped_at: "2026-10-25" }, now).state, "STOPPED");
  assert.equal(fn({ status: "ACTIVE", grace_until: "2026-12-01", stopped_at: "2026-11-05" }, now).state, "STOPPED", "a stop ends the grace of an unpaid invoice");
  assert.match(src, /void_reason='Purchase stopped by the church'/);
  assert.match(src, /card_authorization=null, card_email=null/);
  assert.match(src, /and a\.stopped_at is null and a\.paid_until is not null/, "renewals skip a stopped add-on");
  assert.match(src, /stopped_at=null, stopped_by=null, stop_reason=null/, "keeping it again clears the stop");
  const routes = await readFile(new URL("../src/routes.purchase.js", import.meta.url), "utf8");
  assert.match(routes, /route\("post", "\/admin\/purchase\/stop"/);
  const page = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(page, /data-pu-stop/);
  assert.match(page, /Press again: it works until /);
});
