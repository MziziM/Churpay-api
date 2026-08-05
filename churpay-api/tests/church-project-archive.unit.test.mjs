import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const adminRoutesSource = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const publicRoutesSource = await readFile(new URL("../src/routes.public.js", import.meta.url), "utf8");
const adminAppSource = await readFile(new URL("../public/admin/app.js", import.meta.url), "utf8");
const smokeSource = await readFile(new URL("../scripts/smoke-projects-read.mjs", import.meta.url), "utf8");

test("church admins can archive only an approved project owned by their church", () => {
  assert.match(adminRoutesSource, /router\.patch\("\/admin\/projects\/:id", requireStaff, requireAdmin/);
  assert.match(adminRoutesSource, /select id, status from church_projects where id=\$1 and church_id=\$2/);
  assert.match(adminRoutesSource, /if \(action !== "ARCHIVE"\)/);
  assert.match(adminRoutesSource, /if \(currentStatus !== "APPROVED"\)/);
  assert.match(adminRoutesSource, /set status = 'ARCHIVED', updated_at = now\(\)/);
});

test("approved projects expose a confirmed archive action in the church portal", () => {
  assert.match(adminAppSource, /archiveButton\.dataset\.action = "archive-project"/);
  assert.match(adminAppSource, /title: "Archive project\?"/);
  assert.match(adminAppSource, /await archiveProject\(project\.id\)/);
  assert.match(adminAppSource, /toast\("Project archived\.", "success"\)/);
});

test("archived projects cannot receive public project gifts, while the standalone shop remains independent", () => {
  assert.match(publicRoutesSource, /and upper\(coalesce\(status, 'DRAFT'\)\) = 'APPROVED'/);
  assert.match(publicRoutesSource, /"\/fundraising-shop\/items"/);
  const shopRoute = publicRoutesSource.match(/router\.get\(\["\/fundraising-shop\/items"[\s\S]*?\n\}\);/);
  assert.ok(shopRoute);
  assert.doesNotMatch(shopRoute[0], /church_projects|p\.status/);
});

test("the project write-cycle smoke test archives through the church admin API", () => {
  assert.match(smokeSource, /name: "church admin archive approved project"/);
  assert.match(smokeSource, /path: `\/api\/admin\/projects\/\$\{encodeURIComponent\(projectId\)\}`/);
  assert.match(smokeSource, /token: ADMIN_TOKEN/);
});
