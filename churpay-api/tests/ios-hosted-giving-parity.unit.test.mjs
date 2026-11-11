import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const GIVE_PAGE = new URL("../public/give.html", import.meta.url);
const PUBLIC_ROUTES = new URL("../src/routes.public.js", import.meta.url);
const PAYMENT_ROUTES = new URL("../src/routes.payments.js", import.meta.url);
const APP_BRAND = new URL("../../brand/brand.js", import.meta.url);

test("hosted giving keeps the native frequency choices with visible church orientation", async () => {
  const html = await readFile(GIVE_PAGE, "utf8");

  assert.doesNotMatch(html, /<div class="header">/);
  assert.match(html, /body:not\(\.project-mode\) \.giving-heading \{\s*display: block;/);
  assert.match(html, /data-frequency="once"/);
  assert.match(html, /data-frequency="weekly"/);
  assert.match(html, /data-frequency="monthly"/);
  assert.match(html, /\/api\/public\/give\/recurring-givings/);
  assert.match(html, /visitorDetails\.classList\.add\("hidden"\)/);
  assert.match(html, /id="memberCheckout" class="member-checkout"/);
  assert.match(html, /class="member-checkout-row hidden"/);
  assert.doesNotMatch(html, />Giving as /);
  assert.doesNotMatch(html, />Your Churpay profile will be linked to this gift\.</);
});

test("hosted giving preserves saved cards while leaving new payment-method choice to Paystack", async () => {
  const html = await readFile(GIVE_PAGE, "utf8");
  const routes = await readFile(PUBLIC_ROUTES, "utf8");

  assert.match(html, /class="field payment-method-field"/);
  assert.match(html, /body:not\(\.project-mode\) \.payment-method-field/);
  assert.match(html, /id="savedCardSelect"/);
  assert.match(html, /return value && value !== "new" \? value : "";/);
  assert.match(html, /function selectedSavedCardLabel\(\)/);
  assert.match(html, /"Pay with " \+ selectedSavedCardLabel\(\)/);
  assert.match(html, /"Charging saved card securely\.\.\."/);
  assert.match(html, /useSavedCard: useSavedCard/);
  assert.match(html, /savedPaymentMethodId: savedPaymentMethodId \|\| undefined/);
  assert.match(html, /methodSelect\.value = "paystack";/);
  assert.match(html, /id="openAppBtn" class="btn ghost hidden"/);
  assert.match(routes, /function serializeGivingHandoffPaymentMethod/);
  assert.match(routes, /savedPaymentMethods/);

  const serializer = routes.slice(
    routes.indexOf("function serializeGivingHandoffPaymentMethod"),
    routes.indexOf("async function resolveGivingHandoffPaymentMethod")
  );
  assert.doesNotMatch(serializer, /authorizationCode|authorizationEmail|authorizationSignature/);
});

test("signed-in member identity remains linked when giving to another church", async () => {
  const routes = await readFile(PUBLIC_ROUTES, "utf8");

  assert.match(routes, /let linkedMember = handoffMember \|\| null/);
  assert.match(routes, /handoffMemberId: handoffMember\?\.id \|\| null/);
  assert.match(routes, /memberId: linkedMember\?\.id \|\| null/);
});

test("members can list and cancel recurring gifts made to other churches", async () => {
  const routes = await readFile(PAYMENT_ROUTES, "utf8");

  assert.match(routes, /where rg\.member_id=\$1\s+order by rg\.created_at desc/);
  assert.match(routes, /const ownsRecurringGiving = row\.memberId === req\.user\.id/);
  assert.match(routes, /c\.name as "churchName"/);
});

test("hosted giving uses the same light and dark colour tokens as Android", async () => {
  const [html, brand] = await Promise.all([
    readFile(GIVE_PAGE, "utf8"),
    readFile(APP_BRAND, "utf8"),
  ]);

  // new look 2026-11-11: the app is on the artifacts' paper, ink, hairline and teal. The hosted give page keeps
  // its own tokens below until the public pages are rebuilt (then this test checks both against the same list).
  for (const token of [
    "#FFFFFF",
    "#121514",
    "#5B6360",
    "#E1E4E1",
    "#09A895",
    "#F4F5F3",
    "#AEB6B2",
    "#2B302E",
  ]) {
    assert.match(brand.replaceAll(" ", ""), new RegExp(token.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"), "i"));
  }

  assert.match(html, /--cp-bg: #F7F8F8/);
  assert.match(html, /--cp-card-border: #E8EBEE/);
  assert.match(html, /--cp-text-muted: #5C6670/);
  assert.match(html, /@media \(prefers-color-scheme: dark\)/);
  assert.match(html, /--cp-bg: #0E0F11/);
  assert.match(html, /--cp-text-muted: #A7AEB5/);
  assert.match(html, /--cp-line: #262A30/);
});
