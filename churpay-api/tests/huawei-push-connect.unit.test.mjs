// Found 2026-12-01: every push to a Huawei phone failed with "fetch failed". Huawei's push servers take about 550 ms
// to connect from Johannesburg and Node gives each address 250 ms. src/outbound-connect.js gives two seconds.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import net from "node:net";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

test("the API gives a far-away server two seconds per address, and never lowers a longer wait", async () => {
  const before = net.getDefaultAutoSelectFamilyAttemptTimeout();
  const { allowSlowConnections, CONNECT_ATTEMPT_MS } = await import("../src/outbound-connect.js");
  assert.equal(CONNECT_ATTEMPT_MS, 2000);
  assert.ok(net.getDefaultAutoSelectFamilyAttemptTimeout() >= 2000, `was ${before} ms, the Huawei push servers need about 550`);
  net.setDefaultAutoSelectFamilyAttemptTimeout(5000);
  assert.equal(allowSlowConnections(), 5000, "a longer wait set elsewhere is kept");
  net.setDefaultAutoSelectFamilyAttemptTimeout(2000);
});

test("the Huawei push code loads the setting before it connects", () => {
  const hms = read("src/push-hms.js");
  assert.match(hms, /import "\.\/outbound-connect\.js";/);
  assert.ok(hms.indexOf('import "./outbound-connect.js"') < hms.indexOf("async function accessToken"));
});
