import test from "node:test";
import assert from "node:assert/strict";
import { currentTicketPrice, resolveTicketChoice } from "../src/event-ticket-pricing.js";

// A stand-in for the database: answers the two queries resolveTicketChoice makes.
function fakeDb({ types = [], promo = null, promoUses = 0 } = {}) {
  return {
    any: async () => types,
    oneOrNone: async () => promo,
    one: async () => ({ n: promoUses }),
  };
}
const adult = { id: "11111111-1111-1111-1111-111111111111", eventId: "e", name: "Adult", price: "450", earlyPrice: "380", earlyUntil: "2099-01-01T00:00:00Z", capacity: 100, sort: 0, active: true, sold: 0 };

test("early-bird price applies until its date, then the full price", () => {
  assert.deepEqual(currentTicketPrice(adult, new Date("2026-10-14")), { price: 380, early: true });
  assert.deepEqual(currentTicketPrice(adult, new Date("2099-02-01")), { price: 450, early: false });
});

test("a percentage code comes off the early-bird price", async () => {
  const promo = { id: "p", code: "youth10", kind: "PERCENT", value: "10", maxUses: 2, validUntil: null, ticketTypeId: null, active: true };
  const choice = await resolveTicketChoice(fakeDb({ types: [adult], promo, promoUses: 1 }), { event: { id: "e", price: 380 }, promoCode: "YOUTH10" });
  assert.equal(choice.basePrice, 380);
  assert.equal(choice.discount, 38);
  assert.equal(choice.unitPrice, 342);
  assert.equal(choice.promo.code, "YOUTH10");
});

test("a used-up or free-making code is refused", async () => {
  const promo = { id: "p", code: "X", kind: "AMOUNT", value: "500", maxUses: null, validUntil: null, ticketTypeId: null, active: true };
  await assert.rejects(resolveTicketChoice(fakeDb({ types: [adult], promo }), { event: { id: "e" }, promoCode: "X" }), { code: "PROMO_TOO_BIG" });
  const used = { ...promo, value: "10", maxUses: 1 };
  await assert.rejects(resolveTicketChoice(fakeDb({ types: [adult], promo: used, promoUses: 1 }), { event: { id: "e" }, promoCode: "X" }), { code: "PROMO_USED_UP" });
});

test("a sold-out type is refused and an event without types keeps its own price", async () => {
  const full = { ...adult, capacity: 2, sold: 2 };
  await assert.rejects(resolveTicketChoice(fakeDb({ types: [full] }), { event: { id: "e" } }), { code: "TICKET_TYPE_SOLD_OUT" });
  const plain = await resolveTicketChoice(fakeDb(), { event: { id: "e", price: 150 } });
  assert.equal(plain.unitPrice, 150);
  assert.equal(plain.type, null);
});
