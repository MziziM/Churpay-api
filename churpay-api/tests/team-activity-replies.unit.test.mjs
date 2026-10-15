import test from "node:test";
import assert from "node:assert/strict";
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { entryText, repDayLine } = await import("../src/sales-team-activity.js");

test("a WhatsApp line shows their reply, else what was sent", () => {
  const chat = [{ from: "REP", text: "Here is the link" }, { from: "CHURCH", text: "Thanks, Thursday" }];
  assert.equal(entryText({ chat }), "Thanks, Thursday");
  assert.equal(entryText({ chat: [chat[0]] }), "Here is the link");
  assert.equal(entryText({ note: "Called back", chat }), "Called back");
});

test("a rep's day counts replies", () => {
  assert.match(repDayLine({ calls: 0, reached: 0, whatsapp: 2, visits: 0, demos: 0, emails: 1, replies: 2, leadsAdded: 0, won: 0, churches: 2 }), /2 WhatsApp · 1 email · 2 replies/);
});
