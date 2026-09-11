import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const MEMBER_APP = new URL("../../App.js", import.meta.url);

test("iOS uses hosted giving and Android retains native giving", async () => {
  const app = await readFile(MEMBER_APP, "utf8");
  assert.match(app, /component=\{Platform\.OS === "ios" \? IosGivingLinkScreen : GiveScreen\}/);
  assert.match(app, /function IosGivingLinkScreen/);
  assert.match(app, /function GiveScreen/);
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
