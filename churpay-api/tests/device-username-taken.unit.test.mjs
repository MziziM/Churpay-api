// founder 2026-11-20: "it says the username already used and i dont see it and we dont have devices lists". A device
// username is shared by every church, so the one in the way belongs to a church this admin cannot see.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { deviceUsernameIdeas, normalizeDeviceUsername } from "../src/device-credentials.js";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

test("ideas start with the church's own join code and are all valid usernames", () => {
  const ideas = deviceUsernameIdeas("Usher1", "TGCCOC-00001");
  assert.deepEqual(ideas.slice(0, 3), ["tgccoc.usher1", "usher1.tgccoc", "usher1-2"]);
  for (const idea of ideas) assert.equal(normalizeDeviceUsername(idea), idea);
});

test("a name that already carries the join code is only numbered", () => {
  assert.equal(deviceUsernameIdeas("tgccoc.card", "TGCCOC-00001")[0], "tgccoc.card-2");
});

test("nothing is offered for a name that is not a username", () => {
  assert.deepEqual(deviceUsernameIdeas("1x", "GFC-00001"), []);
});

test("the refusal says why and offers a free one", () => {
  const src = read("src/routes.payments.js");
  assert.match(src, /is already used at another church or by a person\. Usernames are shared by every church on Churpay\./);
  assert.match(src, /code: "DEVICE_USERNAME_TAKEN"/);
  assert.match(src, /ideas\.find\(\(idea\) => !taken\.some/);
});

test("the Access page calls them devices, card machines included", () => {
  assert.match(read("public/admin/beta-sunset.js"), /card\('', 'Devices', 'Tablets and card machines'/);
  const app = read("public/admin/beta-app.js");
  assert.match(app, /appendPageSubhead\(card, 'Device logins'/);
  assert.doesNotMatch(app, /Kiosk and children logins/);
});
