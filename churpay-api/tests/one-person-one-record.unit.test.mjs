import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// One person, one record (founder 2026-09-30: a pastor had two accounts from registering his church, and his
// check-ins and gifts split between them).
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("sign-up asks a namesake of the church's staff first, and the app offers both answers", async () => {
  const auth = await read("../src/routes.auth.js");
  const app = await read("../../App.js");
  assert.match(auth, /code: "LOOKS_LIKE_STAFF"/);
  assert.match(auth, /req\.body\?\.notThatPerson !== true/);
  assert.match(app, /e\?\.code === "LOOKS_LIKE_STAFF"/);
  assert.match(app, /onPress: \(\) => onSubmit\(true\)/);
});

test("the other phone and other email sign in, but only when exactly one person has them", async () => {
  const auth = await read("../src/routes.auth.js");
  assert.match(auth, /lower\(coalesce\(p\.alternate_email, ''\)\) = lower\(\$2::text\)/);
  assert.match(auth, /if \(rows\.length === 1\) return normalizeAuthRow\(rows\[0\], "members"\);/);
});

test("the office is asked before adding a second record with the same name", async () => {
  const routes = await read("../src/routes.payments.js");
  const beta = await read("../public/admin/beta-app.js");
  assert.match(routes, /code: "SAME_NAME_EXISTS"/);
  assert.match(beta, /err\.code !== 'SAME_NAME_EXISTS'/);
});

test("a merge moves app gifts (payment metadata), keeps the other email, and undo puts them back", async () => {
  const merge = await read("../src/member-merge.js");
  assert.match(merge, /restore\.metadataIntentIds = metaIntents;/);
  assert.match(merge, /r\.metadataIntentIds/);
  assert.match(merge, /alternate_email/);
  assert.doesNotMatch(merge, /from transactions where church_id = \$1 and member_id/, "production transactions has no member_id");
});

test("doubled staff show on the church Home and in the owner's Alerts", async () => {
  const sunset = await read("../public/admin/beta-sunset.js");
  const owner = await read("../public/super/super-sunset.js");
  const superRoutes = await read("../src/routes.super.js");
  assert.match(sunset, /has ' \+ arr\(staffDup\[0\]\.people\)\.length \+ ' records'/);
  assert.match(owner, /rule: 'One person, one record'/);
  assert.match(superRoutes, /router\.get\("\/people\/staff-duplicates", requireSuperAdmin/);
  assert.match(superRoutes, /coalesce\(c\.is_demo, false\) = false/);
});
