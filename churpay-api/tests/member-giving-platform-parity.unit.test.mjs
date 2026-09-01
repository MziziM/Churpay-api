import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const MEMBER_APP = new URL("../../App.js", import.meta.url);

test("iOS and Android use the same native giving flow", async () => {
  const app = await readFile(MEMBER_APP, "utf8");

  assert.match(app, /const USE_HOSTED_GIVING_IN_APP = false;/);
  assert.match(app, /const useExternalDonationCheckout = USE_HOSTED_GIVING_IN_APP;/);
  assert.match(app, /name="Give"\s+component=\{GiveScreen\}/);
  assert.doesNotMatch(app, /component=\{Platform\.OS === "ios" \? IosGivingLinkScreen : GiveScreen\}/);
  assert.doesNotMatch(app, /const IOS_EXTERNAL_DONATION_MODE = Platform\.OS === "ios";/);
  assert.doesNotMatch(
    app,
    /const frequencyOptions = Platform\.OS === "ios"\s*\?\s*\[\{ key: "once"/
  );
});

test("native giving exposes the same frequency choices on both platforms", async () => {
  const app = await readFile(MEMBER_APP, "utf8");
  const giveScreen = app.slice(
    app.indexOf("function GiveScreen"),
    app.indexOf("function ExternalGivingScreen")
  );

  assert.match(giveScreen, /\{ key: "once", label: "Once" \}/);
  assert.match(giveScreen, /\{ key: "weekly", label: "Weekly" \}/);
  assert.match(giveScreen, /\{ key: "monthly", label: "Monthly" \}/);
});
