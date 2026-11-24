// Founder 2026-11-24: "can faith tabernacle migrate their visitors" → "Yes, build it". A visitor list put through
// the member import came in as members; there was no way to bring people in as visitors.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const src = (p) => readFile(new URL(`../${p}`, import.meta.url), "utf8");

test("the visitor import saves new people as visitors, skips anyone already here, and is on People, Visitors", async () => {
  const api = await src("src/routes.payments.js");
  // someone already in Churpay is never changed: the mode is forced to SKIP in both routes
  assert.equal((api.match(/const duplicateMode = asVisitors \? "SKIP" : normalizeMemberImportDuplicateMode\(req\.body\?\.duplicateMode\);/g) || []).length, 2);
  assert.equal((api.match(/if \(asVisitors\) markImportRowsAsVisitors\(preparedRows\);/g) || []).length, 2);
  assert.match(api, /refuseAtLimit: !asVisitors,/, "visitors do not count towards the plan");
  assert.match(api, /profileType: "VISITOR", ministryTags: tags\.some/);
  const app = await src("public/admin/beta-app.js");
  assert.match(app, /actions:\['addVisitor','editMemberProfile','exportMembers','importVisitorsPreview','importVisitorsExecute'\]/);
  assert.equal((app.match(/body\.importAs = 'VISITOR';/g) || []).length, 2);
  // the member import is untouched: it still sends no importAs
  const members = app.slice(app.indexOf("      importMembersExecute:function(payload){"), app.indexOf("      exportPayrollTaxCsv:function(payload){"));
  assert.doesNotMatch(members, /importAs/);
});
