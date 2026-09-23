import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// iPhone checkout in the Safari app (the fallback, IOS_CHECKOUT_PRESENTATION=safari) used to end on the thank-you page
// opening churpaydemo://, which makes iOS ask "Open this page in Churpay?". The button now carries a churpay.com
// universal link — a different host from the page — which opens the app on a tap with no question (founder 2026-09-23).
const root = new URL("../../", import.meta.url);
const read = (p) => readFile(new URL(p, root), "utf8");

test("the thank-you page swaps in the universal link on an iPhone, only in Safari mode, and opens nothing by itself", async () => {
  const routes = await read("churpay-api/src/routes.payments.js");
  assert.match(routes, /function iosPaystackAppLink\(kind, pi, mp\) \{\n  if \(String\(process\.env\.IOS_CHECKOUT_PRESENTATION \|\| ""\)\.trim\(\)\.toLowerCase\(\) !== "safari"\) return "";/);
  assert.match(routes, /APP_UNIVERSAL_RETURN_BASE \|\| "https:\/\/churpay\.com\/app\/paystack"/);
  assert.match(routes, /iosAppLink: iosPaystackAppLink\("return", pi, mp\)/);
  assert.match(routes, /iosAppLink: iosPaystackAppLink\("cancel", pi, mp\)/);
  // on iOS with a universal link: set the button and stop, before the timed churpaydemo:// redirect
  assert.match(routes, /if\(ios&&iosApp\)\{var b=document\.getElementById\("back-to-app"\);if\(b\)b\.href=iosApp;return;\}\n    if\(appUrl\)\{setTimeout/);
  // the in-app sheet (the approved default) still closes on churpaydemo://, untouched
  assert.match(routes, /if\(appUrl\)\{setTimeout\(function\(\)\{window\.location\.replace\(appUrl\);\},1200\);\}/);
});

test("churpay.com claims only the return path for the app, as JSON", async () => {
  const aasa = JSON.parse(await read("churpay-site/public/.well-known/apple-app-site-association"));
  const detail = aasa.applinks.details[0];
  assert.equal(detail.appID, "BH4AT32T9W.com.churgroup.churpaydemo");
  assert.deepEqual(detail.paths, ["/app/paystack/*"]); // /app itself (the store page) stays a web page
  const nginx = await read("churpay-site/deploy/nginx-churpay.conf");
  assert.match(nginx, /location = \/\.well-known\/apple-app-site-association \{\n    default_type application\/json;/);
  const entitlements = await read("ios/churpaydemo/churpaydemo.entitlements");
  assert.match(entitlements, /<string>applinks:churpay\.com<\/string>/); // already in the store build
});

test("without the app, churpay.com/app/paystack/* offers the app link and the stores; the app routes the link to Pending", async () => {
  const page = await read("churpay-site/src/pages/app/paystack/[kind].astro");
  assert.match(page, /\{ params: \{ kind: 'return' \} \}, \{ params: \{ kind: 'cancel' \} \}/);
  assert.match(page, /href=\{`churpaydemo:\/\/paystack\/\$\{kind\}`\}/);
  assert.match(page, /<AppLinks/);
  assert.match(page, /<Base noindex/);
  const app = await read("App.js");
  // https://churpay.com/app/paystack/return?pi=… has "/paystack/" in its path: the payment callback branch takes it
  assert.match(app, /path\.includes\("\/paystack\/"\) \|\|/);
  assert.match(app, /const isCancel = path\.endsWith\("\/cancel"\) \|\| path === "\/cancel";/);
});
