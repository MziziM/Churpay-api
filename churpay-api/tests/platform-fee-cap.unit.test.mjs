// Member fee per gift (founder 2026-10-22): R25 cap on every plan, no R2.50 on gifts under R50.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { PLATFORM_FEE_TIERS, platformFeeFor, platformFeeFixedFor } from "../src/platform-fees.js";

// Starter is the only plan where members pay a fee (founder 2026-10-27); Growth, Church+ and Large church: nothing.
const growth = PLATFORM_FEE_TIERS.STARTER;

test("small gifts pay only the percentage", () => {
  assert.equal(platformFeeFor(10, growth), 0.15);
  assert.equal(platformFeeFor(49.99, growth), 0.75);
  assert.equal(platformFeeFixedFor(49.99, growth), 0);
});

test("from R50 the R2.50 applies as before", () => {
  assert.equal(platformFeeFor(50, growth), 3.25);
  assert.equal(platformFeeFor(500, PLATFORM_FEE_TIERS.STARTER), 10);
});

test("never more than R25 a gift on Starter", () => {
  assert.equal(platformFeeFor(10000, growth), 25);
  assert.match(growth.display, /at most R25$/);
  assert.equal(platformFeeFor(1500, growth), 25);
  assert.equal(platformFeeFor(1400, growth), 23.5);
});

test("members pay nothing on Growth, Church+ and Large church (founder 2026-10-27)", () => {
  for (const code of ["GROWTH", "CHURCH_PLUS", "ENTERPRISE"]) {
    const tier = PLATFORM_FEE_TIERS[code];
    for (const amount of [10, 50, 500, 10000]) assert.equal(platformFeeFor(amount, tier), 0, `${code} ${amount}`);
    assert.equal(tier.display, "No fee for members");
  }
});

test("nothing for nothing", () => {
  assert.equal(platformFeeFor(0, growth), 0);
  assert.equal(platformFeeFor("abc", growth), 0);
});

test("every place that charges the giving fee uses the one rule", async () => {
  for (const file of ["../src/routes.public.js", "../src/routes.payments.js", "../src/recurring-giving-jobs.js", "../src/payments/apply-payment-event.js"]) {
    const src = await readFile(new URL(file, import.meta.url), "utf8");
    assert.match(src, /platformFeeFor\(/, file);
    assert.doesNotMatch(src, /\.fixed \+ [\w.()| ]+\* *\w+\.pct/, `${file} still adds fixed + pct by hand`);
  }
});

test("the web give page and giving links work the fee out the same way", async () => {
  for (const file of ["../public/give.html", "../public/giving-link.html"]) {
    const src = await readFile(new URL(file, import.meta.url), "utf8");
    assert.match(src, /function platformFeeFor\(a\) \{ return a > 0 \? Math\.min\(\(a < 50 \? 0 : pricingCfg\.fixed\) \+ a \* pricingCfg\.pct, 25\) : 0; \}/, file);
    assert.doesNotMatch(src, /pricingCfg\.fixed \+ \(?\w+ \* pricingCfg\.pct/, file);
  }
});

test("the web give page does not claim PayShap or EFT for giving (founder 2026-10-11 and 2026-10-22)", async () => {
  const js = await readFile(new URL("../public/assets/brand/give-sunset.js", import.meta.url), "utf8");
  assert.doesNotMatch(js, /sun-alt">[^<]*(PayShap|EFT)/);
  assert.match(js, /sun-alt">Card · receipt emailed</);
});
