import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const GIVE_PAGE = new URL("../public/give.html", import.meta.url);
const IOS_APP = new URL("../../App.js", import.meta.url);

test("iOS restores a persisted member session before requesting a giving handoff", async () => {
  const app = await readFile(IOS_APP, "utf8");

  assert.match(app, /let sessionToken = getToken\(\)/);
  assert.match(app, /sessionToken = await loadSessionToken\(\{ authenticateBiometric: true \}\)/);
  assert.match(app, /Authorization: `Bearer \$\{sessionToken\}`/);
});

test("hosted giving page consumes and forwards the iOS member handoff token", async () => {
  const html = await readFile(GIVE_PAGE, "utf8");

  assert.match(html, /pageSearch\.get\("s"\)/);
  assert.match(html, /\/api\/public\/give\/handoff-context\?token=/);
  assert.match(html, /payerNameInput\.value = name/);
  assert.match(html, /payerPhoneInput\.value = phone/);
  assert.match(html, /payerEmailInput\.value = email/);
  assert.match(html, /handoffToken: !anonymous && memberHandoffActive \? memberHandoffToken : undefined/);
});

test("hosted giving page preserves member handoff across internal giving navigation", async () => {
  const html = await readFile(GIVE_PAGE, "utf8");
  assert.match(html, /if \(memberHandoffToken\) search\.set\("s", memberHandoffToken\)/);
});

test("explicit anonymous giving clears all member identity fields", async () => {
  const html = await readFile(GIVE_PAGE, "utf8");
  assert.match(html, /payerEmailInput\.disabled = anonymous \|\| memberHandoffActive/);
  assert.match(html, /payerEmailInput\.value = ""/);
});
