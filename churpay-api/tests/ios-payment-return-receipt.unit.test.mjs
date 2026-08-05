import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const PAYMENT_ROUTES = new URL("../src/routes.payments.js", import.meta.url);
const PUBLIC_ROUTES = new URL("../src/routes.public.js", import.meta.url);
const APP_LINKS = new URL("../public/.well-known/apple-app-site-association", import.meta.url);
const MEMBER_APP = new URL("../../App.js", import.meta.url);

test("iOS Paystack returns are registered as Churpay universal links", async () => {
  const appLinks = JSON.parse(await readFile(APP_LINKS, "utf8"));
  const paths = appLinks?.applinks?.details?.[0]?.paths || [];

  assert.ok(paths.includes("/api/paystack/return*"));
  assert.ok(paths.includes("/api/paystack/cancel*"));
});

test("Paystack completion never forces the member to the website", async () => {
  const routes = await readFile(PAYMENT_ROUTES, "utf8");
  const bridge = routes.slice(
    routes.indexOf("function renderPayfastBridgePage"),
    routes.indexOf("function renderPayfastCheckoutPage")
  );

  assert.match(bridge, />Open Churpay</);
  assert.match(bridge, /window\.location\.replace\(appUrl\)/);
  assert.doesNotMatch(bridge, /Continue in browser/);
  assert.doesNotMatch(bridge, /fallbackUrl\) window\.location\.href/);
});

test("public checkout returns through Paystack and the app opens the receipt flow", async () => {
  const [publicRoutes, app] = await Promise.all([
    readFile(PUBLIC_ROUTES, "utf8"),
    readFile(MEMBER_APP, "utf8"),
  ]);

  assert.match(publicRoutes, /returnUrl = `\$\{baseUrl\}\/api\/\$\{providerKey\}\/return`/);
  assert.match(app, /navigationRef\.current\.navigate\("Pending"/);
  assert.match(app, /navigation\.replace\("Success"/);
});
