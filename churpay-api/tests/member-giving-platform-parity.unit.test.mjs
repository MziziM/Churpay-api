import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// The app translates its words (t()/tk() from src/lib/i18n). Read it with the wrappers peeled off, so these checks
// still pin the English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const MEMBER_APP = new URL("../../App.js", import.meta.url);

test("iPhone and Android both give from the app's own Give screen", async () => {
  // iPhone used to get a link-out screen; since 2026-09-21 only Paystack's page opens outside the app (src/paymentSheet.js)
  const app = untranslated(await readFile(MEMBER_APP, "utf8"));
  assert.match(app, /name="Give"[\s\S]{0,200}component=\{GiveScreen\}|component=\{GiveScreen\}/);
  assert.doesNotMatch(app, /Platform\.OS === "ios" \? IosGivingLinkScreen : GiveScreen/);
  assert.match(app, /function GiveScreen/);
});

test("native giving exposes the same frequency choices on both platforms", async () => {
  const app = untranslated(await readFile(MEMBER_APP, "utf8"));
  const giveScreen = app.slice(
    app.indexOf("function GiveScreen"),
    app.indexOf("function ExternalGivingScreen")
  );

  assert.match(giveScreen, /\{ key: "once", label: "Once" \}/);
  assert.match(giveScreen, /\{ key: "weekly", label: "Weekly" \}/);
  assert.match(giveScreen, /\{ key: "monthly", label: "Monthly" \}/);
});
