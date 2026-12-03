// Founder 2026-11-20: "are tiers capped to members that they're have to upgrade" -> "what do you think?" -> "yes build it".
// The plan's member limit is a prompt, not a wall.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { memberLimitDecision, memberLimitGraceEndsAt, buildMemberCapacityLimitError, MEMBER_LIMIT_GRACE_DAYS, MEMBER_LIMIT_WARN_AT } from "../src/platform-member-limits.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");
const now = new Date("2026-11-20T08:00:00Z");
const daysAgo = (n) => new Date(now.getTime() - n * 864e5);

test("under 80% nothing happens; at 80% the church is told once", () => {
  assert.equal(MEMBER_LIMIT_WARN_AT, 0.8);
  assert.deepEqual(memberLimitDecision({ count: 50, max: 99, now }), { stage: "OK", startGrace: false, clearGrace: false, warn: false, block: false });
  // 80% of 99 is 79.2, so the 80th member is the one
  assert.equal(memberLimitDecision({ count: 78, max: 99, now }).warn, false);
  assert.deepEqual(memberLimitDecision({ count: 79, max: 99, now }), { stage: "NEAR", startGrace: false, clearGrace: false, warn: true, block: false });
  assert.equal(memberLimitDecision({ count: 85, max: 99, warnedAt: daysAgo(3), now }).warn, false);
});

test("outgrowing the plan starts 30 days and refuses nobody", () => {
  assert.equal(MEMBER_LIMIT_GRACE_DAYS, 30);
  assert.deepEqual(memberLimitDecision({ count: 99, max: 99, refuse: true, now }), { stage: "OUTGROWN", startGrace: true, clearGrace: false, warn: false, block: false });
  assert.equal(memberLimitDecision({ count: 104, max: 99, reachedAt: daysAgo(29), refuse: true, now }).block, false);
  assert.equal(memberLimitGraceEndsAt("2026-11-20T08:00:00Z").toISOString(), "2026-12-20T08:00:00.000Z");
});

test("after the 30 days only the office adding a member or importing is refused; a visitor and the door never are", () => {
  assert.equal(memberLimitDecision({ count: 104, max: 99, reachedAt: daysAgo(31), refuse: true, now }).block, true);
  assert.equal(memberLimitDecision({ count: 104, max: 99, reachedAt: daysAgo(31), refuse: false, now }).block, false);
  assert.equal(memberLimitDecision({ count: 104, max: 99, reachedAt: daysAgo(400), now }).block, false); // the default never refuses
});

test("back under the limit, or on a plan with no limit, the 30 days are cleared", () => {
  assert.equal(memberLimitDecision({ count: 90, max: 99, reachedAt: daysAgo(40), warnedAt: daysAgo(60), refuse: true, now }).clearGrace, true);
  assert.deepEqual(memberLimitDecision({ count: 900, max: null, reachedAt: daysAgo(40), refuse: true, now }), { stage: "NONE", startGrace: false, clearGrace: true, warn: false, block: false });
});

test("only members count: visitors and removed people do not, and neither do tablets or the church's logins", () => {
  const src = read("src/platform-member-limits.js");
  const count = src.slice(src.indexOf("export async function countChurchMembersForCapacity"), src.indexOf("export async function readChurchMemberCapacity"));
  assert.match(count, /coalesce\(m\.account_type, 'PERSONAL'\) not in \('DEVICE', 'OFFICE'\)/);
  assert.match(count, /and m\.deleted_at is null/);
  assert.match(count, /and not \$\{VISITOR_SQL\}/);
  // children are not members (founder 2026-11-20: "no children are members right?")
  assert.match(count, /and not \$\{CHILD_SQL\}/);
  assert.match(src, /k\.child_member_pk = m\.id and k\.church_id = m\.church_id and k\.active is not false/);
  assert.match(src, /hm\.role = 'CHILD' and hm\.status = 'CONFIRMED'/);
  // marked as deceased or left the church: not counted (founder 2026-12-03, "Yes, stop counting")
  assert.match(count, /and \$\{notDepartedSql\("m"\)\}/);
});

test("what a refused office reads says visitors and check-ins are not affected", () => {
  const e = buildMemberCapacityLimitError({ tierLabel: "Starter", count: 104, limit: { min: 0, max: 99, label: "0-99 members", upgradeTo: "Growth" } });
  assert.equal(e.error, "Starter is for up to 99 members and this church has 104. Move to Growth to add more members. Visitors and check-ins are not affected.");
  assert.equal(e.statusCode, 402);
});

test("who may be refused: the office's Add member and the member import, nothing else", () => {
  const api = read("src/routes.payments.js");
  assert.match(api, /await assertChurchCanAddMember\(t, churchId, \{ refuse: refuseAtLimit === true \}\);/);
  // the import of members; the same import run for visitors never refuses, because visitors do not count (2026-11-24)
  assert.equal((api.match(/refuseAtLimit: true,/g) || []).length, 0);
  assert.equal((api.match(/refuseAtLimit: !asVisitors,/g) || []).length, 1);
  assert.match(api, /refuseAtLimit: !registerAsVisitor && String\(req\.user\?\.account_type \|\| req\.user\?\.accountType \|\| "PERSONAL"\)\.toUpperCase\(\) !== "DEVICE"/);
  // sign-up in the app, joining by code and approving a church never pass refuse
  assert.doesNotMatch(read("src/routes.auth.js"), /assertChurchCanAddMember\([^)]*refuse/);
  assert.doesNotMatch(read("src/routes.super.js"), /assertChurchCanAddMember\([^)]*refuse/);
});

test("the church and the sales side are each told once, and the portal shows the notice with its button", () => {
  const src = read("src/platform-member-limits.js");
  assert.match(src, /where id = \$1 and member_limit_reached_at is null returning member_limit_reached_at as at/);
  assert.match(src, /where id = \$1 and member_limit_warned_at is null returning id/);
  const notices = read("src/member-limit-notices.js");
  assert.match(notices, /title: `You have outgrown \$\{tierLabel\}`/);
  assert.match(notices, /title: `\$\{churchName\} has outgrown \$\{tierLabel\}`/);
  assert.match(notices, /'UPGRADE'/);
  const portal = read("public/admin/beta-app.js");
  assert.match(portal, /'You have outgrown '\+\(capacity\.tierLabel\|\|'your plan'\)/);
  assert.match(portal, /up\.setAttribute\('data-go-panel','admin'\); up\.setAttribute\('data-go-section','Subscription'\)/);
  assert.match(read("migrations/20261120_1900__member_limit_grace.sql"), /member_limit_reached_at timestamptz/);
});
