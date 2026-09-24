import { db } from "../db.js";
import { processPaystackTransferEvent } from "../payouts.js";

function normalize(value) {
  return String(value || "").trim();
}

function paystackSecretKey() {
  return normalize(process.env.PAYSTACK_SECRET_KEY);
}

function paystackApiBase() {
  return normalize(process.env.PAYSTACK_API_BASE_URL) || "https://api.paystack.co";
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function centsToRand(value) {
  const cents = Number(value);
  if (!Number.isFinite(cents)) return null;
  return Number((cents / 100).toFixed(2));
}

function normalizeSettlementStatus(settlement = {}) {
  const raw = normalize(settlement.status).toLowerCase();
  if (raw) return raw;
  if (settlement.paid_at || settlement.paidAt || settlement.settled_at || settlement.settledAt) return "success";
  return "pending";
}

function settlementEventName(settlement = {}) {
  const status = normalizeSettlementStatus(settlement);
  if (status === "success" || status === "successful" || status === "paid") return "transfer.success";
  if (status === "failed") return "transfer.failed";
  if (status === "reversed") return "transfer.reversed";
  return "transfer.pending";
}

function settlementSubaccountCode(settlement = {}) {
  return normalize(
    settlement?.subaccount?.subaccount_code ||
      settlement?.source?.subaccount?.subaccount_code ||
      settlement?.subaccount_code
  );
}

function settlementSortKey(settlement = {}) {
  return Date.parse(settlement.settlement_date || settlement.settlementDate || settlement.createdAt || settlement.created_at || 0) || 0;
}

async function paystackGet(path) {
  const secretKey = paystackSecretKey();
  if (!secretKey) throw new Error("PAYSTACK_SECRET_KEY is not configured");
  const response = await fetch(`${paystackApiBase()}${path}`, {
    method: "GET",
    headers: {
      Authorization: `Bearer ${secretKey}`,
      Accept: "application/json",
    },
  });
  const json = await response.json().catch(() => ({}));
  if (!response.ok) {
    throw new Error(json?.message || `Paystack request failed with ${response.status}`);
  }
  return json;
}

function normalizeSettlementPayload(settlement = {}, subaccountCode = "") {
  const subaccount = settlement.subaccount && typeof settlement.subaccount === "object" ? settlement.subaccount : {};
  const amountCents = settlement.total_amount ?? settlement.effective_amount ?? settlement.amount;
  const netToChurchAmount = centsToRand(settlement.effective_amount ?? settlement.total_amount ?? settlement.amount);
  const settlementId = settlement.id || settlement.settlement_id || settlement.settlementId;
  const eventName = settlementEventName(settlement);
  return {
    event: eventName,
    data: {
      ...settlement,
      id: settlementId || settlement.transfer_id || settlement.transferId,
      transfer_code:
        settlement.transfer_code ||
        settlement.transferCode ||
        settlement.reference ||
        (settlementId ? `SETTLEMENT_${settlementId}` : null),
      amount: amountCents,
      net_to_church_amount: netToChurchAmount,
      currency: settlement.currency || "ZAR",
      status: normalizeSettlementStatus(settlement),
      created_at: settlement.created_at || settlement.createdAt,
      settled_at:
        eventName === "transfer.success"
          ? settlement.settled_at ||
            settlement.settledAt ||
            settlement.paid_at ||
            settlement.paidAt ||
            settlement.updatedAt ||
            settlement.updated_at
          : null,
      settlement_date: settlement.settlement_date || settlement.settlementDate || settlement.settled_at || settlement.settledAt,
      recipient: settlement.recipient || {
        details: {
          bank_name: settlement.bank_name || settlement.bankName || subaccount.settlement_bank,
          account_number: settlement.account_number || settlement.accountNumber || subaccount.account_number,
          account_name: settlement.account_name || settlement.accountName || subaccount.business_name,
        },
      },
      source: {
        ...(settlement.source && typeof settlement.source === "object" ? settlement.source : {}),
        subaccount: {
          ...(settlement.source?.subaccount && typeof settlement.source.subaccount === "object"
            ? settlement.source.subaccount
            : {}),
          ...subaccount,
          subaccount_code: subaccount.subaccount_code || settlement.subaccount_code || subaccountCode,
        },
      },
    },
  };
}

export async function runPayoutPoller() {
  const churches = await db.any(
    `
    select id, name, paystack_subaccount_code
    from churches
    where coalesce(paystack_connected, false) = true
      and nullif(btrim(paystack_subaccount_code), '') is not null
    order by name asc
    `
  );
  // branches that bank separately have their own settlement account (branches stage 3)
  const branchAccounts = await db.any(
    `
    select ch.id, ch.name || ' · ' || c.name as name, c.paystack_subaccount_code
    from church_campuses c
    join churches ch on ch.id = c.church_id
    where c.paystack_connected and nullif(btrim(c.paystack_subaccount_code), '') is not null
    `
  ).catch((err) => { if (err?.code === "42703") return []; throw err; });
  churches.push(...branchAccounts);

  let checkedPayouts = 0;
  let driftCount = 0;
  const details = [];
  let platformSettlements = [];

  try {
    const result = await paystackGet("/settlement?perPage=50");
    platformSettlements = Array.isArray(result?.data) ? result.data : [];
  } catch (err) {
    await db.none(
      `
      insert into payout_reconciliation_logs (
        checked_payouts, drift_count, drift_amount_zar, details_json, severity
      ) values (0,$1,0,$2::jsonb,'WARN')
      `,
      [
        churches.length,
        JSON.stringify({
          kind: "PAYOUT_POLLER",
          churchesChecked: churches.length,
          errors: [{ error: err?.message || String(err) }],
        }),
      ]
    );
    return { checkedChurches: churches.length, checkedPayouts: 0, driftCount: churches.length };
  }

  for (const church of churches) {
    const code = normalize(church.paystack_subaccount_code);
    if (!code) continue;
    try {
      const settlements = platformSettlements
        .filter((settlement) => settlementSubaccountCode(settlement) === code)
        .sort((a, b) => settlementSortKey(a) - settlementSortKey(b));
      checkedPayouts += settlements.length;
      for (const settlement of settlements) {
        const payload = normalizeSettlementPayload(settlement, code);
        await processPaystackTransferEvent({ payload, eventName: payload.event, source: "POLLER" });
      }
    } catch (err) {
      driftCount += 1;
      details.push({ churchId: church.id, churchName: church.name, error: err?.message || String(err) });
    }
    await sleep(100);
  }

  await db.none(
    `
    insert into payout_reconciliation_logs (
      checked_payouts, drift_count, drift_amount_zar, details_json, severity
    ) values ($1,$2,0,$3::jsonb,$4)
    `,
    [
      checkedPayouts,
      driftCount,
      JSON.stringify({ kind: "PAYOUT_POLLER", churchesChecked: churches.length, errors: details }),
      driftCount ? "WARN" : "OK",
    ]
  );

  return { checkedChurches: churches.length, checkedPayouts, driftCount };
}
