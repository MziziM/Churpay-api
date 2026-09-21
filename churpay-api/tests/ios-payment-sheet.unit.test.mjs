import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const APP = new URL("../../App.js", import.meta.url);
const SHEET = new URL("../../src/paymentSheet.js", import.meta.url);

test("iPhone gives from the app's own Give screen; only the Paystack page opens, as a Safari sheet", async () => {
  const [app, sheet] = await Promise.all([readFile(APP, "utf8"), readFile(SHEET, "utf8")]);
  assert.match(app, /component=\{GiveScreen\}/);
  assert.doesNotMatch(app, /Platform\.OS === "ios" \? IosGivingLinkScreen : GiveScreen/);
  assert.match(app, /if \(usesPaymentSheet\) \{[\s\S]{0,400}navigation\.navigate\("Pending", \{ intent \}\);[\s\S]{0,200}openPaymentSheet\(checkoutUrl/);
  // Apple guideline 3.2.2 (iv): money is collected in Safari, not in an in-app web view, on iPhone
  assert.match(sheet, /export const usesPaymentSheet = Platform\.OS === "ios"/);
  assert.match(sheet, /WebBrowser\.openBrowserAsync\(url, \{/);
  assert.match(sheet, /PAGE_SHEET/);
  assert.doesNotMatch(sheet, /WebView/);
});

test("the sheet closes itself when Paystack sends the giver back, and reports how it ended", async () => {
  const sheet = await readFile(SHEET, "utf8");
  assert.match(sheet, /Linking\.addEventListener\("url"/);
  assert.match(sheet, /WebBrowser\.dismissBrowser\(\)/);
  assert.match(sheet, /outcome = \/\\\/cancel\\b\/i\.test\(incoming\) \? "cancel" : "return"/);
  assert.match(sheet, /subscription\.remove\(\)/);
});

test("recurring set-up and tickets do not use the sign-in style session on iPhone", async () => {
  const app = await readFile(APP, "utf8");
  assert.match(app, /if \(usesPaymentSheet\) return \{ type: await openPaymentSheet\(startUrl\) \};/);
});

test("the Safari sheet is the default on iPhone; the server can fall back to the Safari app without a new build", async () => {
  const [sheet, routes] = await Promise.all([readFile(SHEET, "utf8"), readFile(new URL("../src/routes.public.js", import.meta.url), "utf8")]);
  assert.match(sheet, /let checkoutPresentation = "sheet";/);
  assert.match(sheet, /settings\?\.iosCheckout === "safari" \? "safari" : "sheet"/);
  assert.match(sheet, /if \(checkoutPresentation === "safari"\) \{\s+await Linking\.openURL\(url\);\s+return "opened";/);
  assert.match(routes, /IOS_CHECKOUT_PRESENTATION \|\| ""\)\.trim\(\)\.toLowerCase\(\) === "safari" \? "safari" : "sheet"/);
  assert.match(routes, /max-age=60/);
});

test("the thank-you page sends app gifts back to the app, and the status screen shows the amount from the server copy", async () => {
  const [app, routes] = await Promise.all([readFile(APP, "utf8"), readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8")]);
  // member gifts from the app are saved as source DIRECT_APP with no channel
  assert.match(routes, /fromApp: String\(row\.channel \|\| ""\)\.toLowerCase\(\) === "app" \|\| String\(row\.source \|\| ""\)\.toUpperCase\(\) === "DIRECT_APP"/);
  assert.match(app, /intentContext\?\.amount_gross \|\| intentContext\?\.amountGross/);
});
