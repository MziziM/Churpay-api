// "Cover the card fee" (founder 2026-10-27): the member may add Paystack's fee so the church receives the whole gift.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { cardFeeCoverFor, paystackCardFeeFor, wantsCardFeeCover } from "../src/card-fee-cover.js";
import { PLATFORM_FEE_TIERS, platformFeeFor } from "../src/platform-fees.js";

test("Paystack's fee matches the real R500 payout (2,9% + R1, VAT, rounded up)", () => {
  assert.equal(paystackCardFeeFor(508.75), 18.13);
  assert.equal(paystackCardFeeFor(500), 17.83);
});

test("with the cover the church receives the whole gift, never less", () => {
  for (const gift of [5, 9.5, 20, 50, 99.99, 500, 1234.56, 5000]) {
    const cover = cardFeeCoverFor(gift);
    const paid = gift + cover;
    assert.ok(paid - paystackCardFeeFor(paid) >= gift - 1e-9, `gift ${gift}`);
    assert.ok(paid - paystackCardFeeFor(paid) - gift < 0.05, `not more than a few cents over for ${gift}`);
  }
  assert.equal(cardFeeCoverFor(500), 18.45);
});

test("on Starter the Churpay fee is paid on top and the cover still leaves the church the gift", () => {
  const tier = PLATFORM_FEE_TIERS.STARTER;
  const fee = (a) => platformFeeFor(a, tier);
  const gift = 500, cover = cardFeeCoverFor(gift, fee);
  const total = gift + cover, paid = total + fee(total);
  assert.ok(Math.round((paid - fee(total) - paystackCardFeeFor(paid)) * 100) >= gift * 100);
});

test("off unless the member ticks it", () => {
  for (const v of [undefined, null, "", "0", "false", false, "no"]) assert.equal(wantsCardFeeCover(v), false);
  for (const v of [true, "1", "true", "on", "yes"]) assert.equal(wantsCardFeeCover(v), true);
});

test("the app and web gift routes add the cover to the gift and record it", async () => {
  for (const f of ["routes.payments.js", "routes.public.js"]) {
    const src = await readFile(new URL(`../src/${f}`, import.meta.url), "utf8");
    assert.match(src, /buildFeeBreakdown\(cardFeeCover \? (amt|amount) \+ cardFeeCover : (amt|amount)/, f);
    assert.match(src, /coverCardFee: cardFeeCover, intendedAmount:/, f);
  }
});
