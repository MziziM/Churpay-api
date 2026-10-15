import test from "node:test";
import assert from "node:assert/strict";
import { instalmentFor, addMonths, splitPayment, duePayments, loanSummary } from "../src/finance-loans.js";

test("the monthly repayment clears the loan over its term", () => {
  // R45 000 at 12% over 24 months: R2 118,31 a month (rounded up to the cent)
  assert.equal(instalmentFor({ principalCents: 4500000, rateBp: 1200, termMonths: 24 }), 211831);
  assert.equal(instalmentFor({ principalCents: 1200000, rateBp: 0, termMonths: 12 }), 100000);
  assert.equal(instalmentFor({ principalCents: 1200000, rateBp: 0, termMonths: null }), null);
});

test("months keep their day, and the 31st becomes the month's last day", () => {
  assert.equal(addMonths("2026-10-25", 1), "2026-11-25");
  assert.equal(addMonths("2026-01-31", 1), "2026-02-28");
  assert.equal(addMonths("2026-11-15", 3), "2027-02-15");
});

test("a repayment pays this month's interest first, the rest pays the loan down", () => {
  assert.deepEqual(splitPayment(4500000, 1200, 211832), { interestCents: 45000, capitalCents: 166832, extraCents: 0 });
  assert.deepEqual(splitPayment(10000, 1200, 50000), { interestCents: 100, capitalCents: 10000, extraCents: 39900 }); // more than is owed
});

test("a debit order records each due repayment once, and stops when the loan is paid", () => {
  const loan = { id: "l", status: "ACTIVE", autoPay: true, principalCents: 300000, rateBp: 0, termMonths: 3, instalmentCents: 100000, receivedOn: "2026-07-01", firstPaymentOn: "2026-08-01" };
  const due = duePayments(loan, [], "2026-10-15");
  assert.deepEqual(due.map((p) => [p.dueOn, p.capitalCents]), [["2026-08-01", 100000], ["2026-09-01", 100000], ["2026-10-01", 100000]]);
  assert.equal(duePayments(loan, due, "2026-12-31").length, 0);
  const s = loanSummary(loan, due, "2026-10-15");
  assert.equal(s.balanceCents, 0);
  assert.equal(s.nextDueOn, null);
});

test("the summary says what is owed, the next repayment and when it ends", () => {
  const loan = { id: "l", status: "ACTIVE", autoPay: false, principalCents: 4500000, rateBp: 1200, termMonths: 24, instalmentCents: 211832, receivedOn: "2026-10-01", firstPaymentOn: "2026-11-01" };
  const s = loanSummary(loan, [], "2026-10-15");
  assert.equal(s.balanceCents, 4500000);
  assert.equal(s.nextDueOn, "2026-11-01");
  assert.equal(s.nextAmountCents, 211832);
  assert.equal(s.payoffOn, "2028-10-01");
});
