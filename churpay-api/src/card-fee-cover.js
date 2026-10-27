// "Cover the card fee" (founder 2026-10-27): a member may choose to add Paystack's card fee to the gift, so the
// church receives the whole amount they meant to give. Off unless the member ticks it. The cover becomes part of the
// gift (receipt, 18A and reports show what was given); metadata keeps the amount they meant and the cover.
//
// Paystack South Africa: 2,9% + R1 on the amount paid, plus 15% VAT on that fee, each rounded up to the cent; the R1
// is not charged on payments under R10 (checked against real payouts, churpay-site/src/data/plans.json).
export const PAYSTACK_CARD_FEE = Object.freeze({ pct: 0.029, fixed: 1, fixedFrom: 10, vat: 0.15 });

const up = (n) => Math.ceil(n * 100 - 1e-6) / 100;
const cents = (n) => Math.round(Number(n) * 100) / 100;

export function paystackCardFeeFor(paid) {
  const value = Number(paid);
  if (!Number.isFinite(value) || value <= 0) return 0;
  const base = up(value * PAYSTACK_CARD_FEE.pct + (value >= PAYSTACK_CARD_FEE.fixedFrom ? PAYSTACK_CARD_FEE.fixed : 0));
  return cents(base + up(base * PAYSTACK_CARD_FEE.vat));
}

/**
 * The smallest amount to add to a gift so that, after Paystack's fee on everything the member pays, the church
 * receives at least the gift. platformFee(gift) is the Churpay fee for a gift of that size (0 on Growth and Church+).
 */
export function cardFeeCoverFor(amount, platformFee = () => 0) {
  const gift = cents(amount);
  if (!(gift > 0)) return 0;
  let cover = paystackCardFeeFor(gift + Number(platformFee(gift) || 0));
  for (let i = 0; i < 50; i += 1) {
    const total = gift + cover;
    const need = paystackCardFeeFor(total + Number(platformFee(total) || 0));
    if (cover >= need) return cents(cover);
    cover = cents(need);
  }
  return cents(cover);
}

export function wantsCardFeeCover(value) {
  return value === true || ["1", "true", "yes", "on"].includes(String(value || "").trim().toLowerCase());
}
