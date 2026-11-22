// Founder 2026-11-22: "we have three errors today": Paystack answered 504 for a minute and the sign-up form had no
// banks. The list is kept, and used when Paystack does not answer.
import test from "node:test";
import assert from "node:assert/strict";
import { keptBanks, tidyPaystackError } from "../src/paystack-banks-cache.js";

const good = [{ id: 1, name: "Capitec Bank", code: "470010", country: "South Africa" }];

test("the bank list is asked of Paystack once, then kept, and used when Paystack does not answer", async () => {
  let calls = 0;
  const ok = async () => { calls += 1; return good; };
  const down = async () => { calls += 1; const e = new Error("<!DOCTYPE html><html><head><title>paystack.co | 504: Gateway time-out</title></head></html>"); e.statusCode = 504; throw e; };
  const t0 = Date.UTC(2026, 10, 22, 3, 0, 0);
  const first = await keptBanks({ key: "za-97", fetchBanks: ok, now: t0 });
  assert.equal(first[0].name, "Capitec Bank");
  await keptBanks({ key: "za-97", fetchBanks: down, now: t0 + 60e3 });
  assert.equal(calls, 1, "within 12 hours Paystack is not asked again");
  // 13 hours on Paystack is down: the kept list still serves the form
  const later = await keptBanks({ key: "za-97", fetchBanks: down, now: t0 + 13 * 3600e3 });
  assert.equal(later[0].code, "470010");
  assert.equal(calls, 2);
});

test("a server that has never had the list fails with a short message, not a page of HTML", async () => {
  const down = async () => { const e = new Error("<!DOCTYPE html><html><head><title>paystack.co | 504: Gateway time-out</title></head></html>"); e.statusCode = 504; throw e; };
  await assert.rejects(() => keptBanks({ key: "za-96", fetchBanks: down }), (err) => {
    assert.equal(err.message, "Paystack did not answer (paystack.co | 504: Gateway time-out).");
    assert.equal(err.statusCode, 504);
    return true;
  });
  const plain = new Error("Invalid key");
  assert.equal(tidyPaystackError(plain), plain);
});
