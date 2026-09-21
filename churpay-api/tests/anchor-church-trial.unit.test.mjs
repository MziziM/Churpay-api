import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

import { resolveChurchTrialEndAt } from "../src/subscription-trial-policy.js";

const SUPER_ROUTES = new URL("../src/routes.super.js", import.meta.url);
const SUPER_APP = new URL("../public/super/app.js", import.meta.url);
const SUPER_BETA = new URL("../public/super/beta.html", import.meta.url);

test("Anchor church trials use six calendar months and clamp month-end dates", () => {
  const startedAt = new Date("2026-08-31T10:15:00.000Z");
  const endsAt = resolveChurchTrialEndAt({ startedAt, trialMonths: 6 });

  assert.equal(endsAt.toISOString(), "2027-02-28T10:15:00.000Z");
});

test("standard trials retain day-based behavior", () => {
  const startedAt = new Date("2026-09-01T00:00:00.000Z");
  const endsAt = resolveChurchTrialEndAt({ startedAt, trialDays: 30 });

  assert.equal(endsAt.toISOString(), "2026-10-01T00:00:00.000Z");
});

test("Super approval exposes and protects the Anchor trial entitlement", async () => {
  const [routes, app, beta] = await Promise.all([
    readFile(SUPER_ROUTES, "utf8"),
    readFile(SUPER_APP, "utf8"),
    readFile(SUPER_BETA, "utf8"),
  ]);

  assert.match(routes, /grantAnchorChurchTrial/);
  assert.match(routes, /normalizeSuperRole\(req\.superAdmin\?\.superRole\) !== "OWNER"/);
  assert.match(routes, /function resolveFreeTrialMonths/);
  assert.match(routes, /trialMonths: freeTrialMonths,/);
  assert.match(app, /grantAnchorChurchTrial/);
  assert.match(app, /Approve \+ grant 6 months/);
  assert.match(app, /Grant 6-month Anchor trial/);
  assert.match(app, /requestBody: \{ grantAnchorChurchTrial: true \}/);
  assert.match(beta, /id="suDetailAnchorTrial"/);
  assert.match(beta, /grantAnchorChurchTrial:true,freeTrialMonths:/);
  assert.match(beta, /Anchor church · 3 months free/);
  assert.match(beta, /Anchor church · 6 months free/);
});
