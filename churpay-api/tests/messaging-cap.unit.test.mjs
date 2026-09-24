import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { MESSAGING_TIER_ALLOWANCES, resolveAllowance } from "../src/messaging-pricing.js";
import { isEssentialMessage } from "../src/messaging-pricing.js";

// Founder 2026-09-24: WhatsApp/SMS are capped by the church's plan (no free overage), Enterprise is not sold.
test("the plan sets the cap; an owner-set messaging tier or override can only raise it", () => {
  assert.equal(resolveAllowance({ platform_fee_tier: "STARTER" }), 200);
  assert.equal(resolveAllowance({ platform_fee_tier: "GROWTH" }), 2000);
  assert.equal(resolveAllowance({ platform_fee_tier: "CHURCH_PLUS" }), 7000);
  assert.equal(resolveAllowance({ platform_fee_tier: "CHURCH_PLUS", messaging_tier: "STARTER" }), 7000);
  assert.equal(resolveAllowance({ platform_fee_tier: "STARTER", messaging_tier: "GROWTH" }), 2000);
  assert.equal(resolveAllowance({ platform_fee_tier: "STARTER", messaging_allowance_override: 50 }), 50);
  assert.equal(MESSAGING_TIER_ALLOWANCES.ENTERPRISE, MESSAGING_TIER_ALLOWANCES.CHURCH_PLUS, "no unlimited tier");
});

test("receipts, tickets and child-safety messages still go at the cap", () => {
  for (const key of ["giving_receipt", "event_ticket", "checkin_confirm", "PICKUP_COLLECTED_NOTICE"]) assert.equal(isEssentialMessage(key), true, key);
  for (const key of ["service_reminder", "visitor_welcome_app", "GENERIC_NOTIFICATION", "", null]) assert.equal(isEssentialMessage(key), false, String(key));
});

test("every paid send path checks the cap and counts what it sends", async () => {
  const router = await readFile(new URL("../src/messaging-router.js", import.meta.url), "utf8");
  const notifications = await readFile(new URL("../src/notifications.js", import.meta.url), "utf8");
  const jobs = await readFile(new URL("../src/notification-jobs.js", import.meta.url), "utf8");
  const visiting = await readFile(new URL("../src/visiting-members.js", import.meta.url), "utf8");
  assert.match(router, /const externalAllowed = await mayUseMessagingCredits\(churchId, templateKey\);/);
  assert.match(router, /if \(!\(await mayUseMessagingCredits\(churchId, templateKey\)\)\) \{[\s\S]{0,300}reason: "ALLOWANCE_REACHED"/);
  assert.doesNotMatch(router, /cost R0\.45 each/);
  assert.match(notifications, /mayUseMessagingCredits\(churchId, whatsappContext\.templateKey, conn\)/);
  assert.match(jobs, /await recordMessagingUsage\(\{\s*churchId: row\?\.churchId/);
  assert.match(visiting, /mayUseMessagingCredits\(person\.church_id, ASK_TEMPLATE_KEY\)/);
  assert.match(visiting, /recordMessagingUsage\(\{ churchId: person\.church_id, channel: "SMS" \}\)/);
});
