// Paystack's own record of each gift (founder 2026-10-09, batch 3). We book our platform fee when a gift is paid, but
// never checked it against what Paystack actually split to Churpay. Nightly, the last few days' successful Paystack
// transactions are fetched and matched to ours by Paystack's transaction id: Paystack's fee and Churpay's share are
// stored on the transaction, and a gift where the share differs from what we booked counts as a mismatch, shown on
// Today and in Finance. Read-only against Paystack; nothing is charged or moved.
import { db } from "./db.js";
import { paystackRequest } from "./paystack-church.js";

const PAGE = 200;

export function parseSplit(v) { if (typeof v === "string") { try { return JSON.parse(v); } catch { return null; } } return v || null; }
export function shareMismatch(bookedFeeRand, ourShareCents) {
  if (ourShareCents == null || bookedFeeRand == null) return false;
  return Math.abs(Math.round(Number(bookedFeeRand) * 100) - Number(ourShareCents)) > 1; // a cent of rounding is not a leak
}

export async function runPaystackFeeCheck({ days = 3, now = new Date(), maxPages = 20 } = {}) {
  const result = { fetched: 0, matched: 0, mismatched: 0, pages: 0, failed: 0, error: null };
  const from = new Date(now.getTime() - days * 864e5).toISOString();
  try {
    for (let page = 1; page <= maxPages; page += 1) {
      const res = await paystackRequest(`/transaction?perPage=${PAGE}&page=${page}&status=success&from=${encodeURIComponent(from)}&to=${encodeURIComponent(now.toISOString())}`);
      const list = Array.isArray(res?.data) ? res.data : [];
      result.pages += 1; result.fetched += list.length;
      for (const t of list) {
        // Paystack's list gives fees_split as a JSON string ("{\"paystack\":969,\"integration\":\"563\",...}")
        const split = parseSplit(t?.fees_split);
        const share = split?.integration;
        const ourShare = share == null || share === "" ? null : Math.round(Number(share));
        const fee = t?.fees == null ? null : Math.round(Number(t.fees));
        const row = await db.oneOrNone(
          `update transactions set paystack_fee_cents = $2, paystack_our_share_cents = $3, paystack_checked_at = now()
           where provider = 'paystack' and (provider_payment_id = $1 or payment_intent_id in (select id from payment_intents where provider_payment_id = $1 or provider_intent_ref = $4))
           returning platform_fee_amount as "bookedFee"`, [String(t.id), fee, ourShare, String(t.reference || "")]).catch(() => null);
        if (!row) continue;
        result.matched += 1;
        if (shareMismatch(row.bookedFee, ourShare)) result.mismatched += 1;
      }
      if (list.length < PAGE) break;
    }
  } catch (err) {
    result.failed += 1; result.error = err?.message || String(err);
    console.error("[paystack-check] failed", result.error);
  }
  return result;
}

// what Today and Finance show: the last 30 days
export async function paystackCheckSummary(client = db) {
  return client.one(
    `select count(*)::int as gifts, count(paystack_checked_at)::int as checked,
            count(*) filter (where paystack_our_share_cents is not null and abs(round(coalesce(platform_fee_amount, 0) * 100) - paystack_our_share_cents) > 1)::int as mismatched,
            coalesce(sum(round(coalesce(platform_fee_amount, 0) * 100) - paystack_our_share_cents) filter (where paystack_our_share_cents is not null and abs(round(coalesce(platform_fee_amount, 0) * 100) - paystack_our_share_cents) > 1), 0)::bigint as "shortCents",
            max(paystack_checked_at) as "lastCheckedAt"
     from transactions t where t.provider = 'paystack' and t.created_at > now() - interval '30 days'
       and t.church_id not in (select id from churches where coalesce(is_demo, false) = true)`).catch(() => ({ gifts: 0, checked: 0, mismatched: 0, shortCents: 0, lastCheckedAt: null }));
}
