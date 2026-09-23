import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Founder 2026-09-23: "demo church has no church life?" — Church Life is a Growth feature and the demo church has no
// subscription, so every rep demo showed it locked.
const src = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("the demo church reads as Church Life active through the one loader every lock uses", () => {
  const loader = src.slice(src.indexOf("async function loadChurchOperationsSubscription"), src.indexOf("function parseDateOnlyOrNull"));
  assert.match(loader, /if \(computeSubscriptionAccess\(subscription\)\.hasAccess\) return subscription;/); // real access untouched
  assert.match(loader, /if \(!\(await churchIsDemoForAccess\(churchId\)\)\) return subscription;/); // only is_demo
  assert.match(loader, /return \{ \.\.\.subscription, status: "ACTIVE", hasAccess: true, demoAccess: true \};/);
  assert.doesNotMatch(loader, /insert|update /i, "nothing is written: billing never sees the demo church as paying");
});

test("the portal, the staff routes and the Growth lock all go through that loader", () => {
  assert.match(src, /const churchOperations = await loadChurchOperationsSubscription\(churchId\);\n  const operationsEnabled = normalizedRole === "super" \? true : !!churchOperations\?\.hasAccess;/);
  const guard = src.slice(src.indexOf("async function requireChurchOperationsAccess"), src.indexOf("async function requireChurchOperationsAccess") + 900);
  assert.match(guard, /const subscription = await loadChurchOperationsSubscription\(churchId\);/);
  assert.doesNotMatch(src, /await loadChurchSubscription\(churchId\)\);?\n\s*if \(!hasChurchOperationsAccess/);
});
