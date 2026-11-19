import { db } from "./db.js";
import {
  sendPayoutFailedEmail,
  sendPayoutInitiatedEmail,
  sendPayoutSuccessEmail,
} from "./payout-notification-email.js";

function normalize(value) {
  return String(value || "").trim();
}

function toMoney(value) {
  const rounded = Math.round(Number(value || 0) * 100) / 100;
  return Number.isFinite(rounded) ? Number(rounded.toFixed(2)) : 0;
}

function toOptionalMoney(value) {
  if (value === null || typeof value === "undefined" || String(value).trim() === "") return null;
  const rounded = Math.round(Number(value) * 100) / 100;
  return Number.isFinite(rounded) ? Number(rounded.toFixed(2)) : null;
}

function parseTimestamp(value) {
  const raw = normalize(value);
  if (!raw) return null;
  const ms = Date.parse(raw);
  return Number.isFinite(ms) ? new Date(ms).toISOString() : null;
}

function parseDate(value) {
  const ts = parseTimestamp(value);
  return ts ? ts.slice(0, 10) : null;
}

function bankAccountLast4(value) {
  const digits = normalize(value).replace(/\D/g, "");
  return digits ? digits.slice(-4) : null;
}

export function addBusinessDays(input = new Date(), days = 2) {
  const date = new Date(input);
  let remaining = Math.max(0, Number(days) || 0);
  while (remaining > 0) {
    date.setDate(date.getDate() + 1);
    const day = date.getDay();
    if (day !== 0 && day !== 6) remaining -= 1;
  }
  return date.toISOString().slice(0, 10);
}

export function mapPaystackPayoutStatus({ eventName = "", status = "" } = {}) {
  const event = normalize(eventName).toLowerCase();
  const raw = normalize(status).toLowerCase();
  if (raw === "pending" || raw === "processing" || raw === "otp" || raw === "queued") return "PENDING";
  if (raw === "success" || raw === "successful" || raw === "paid") return "SUCCESS";
  if (raw === "failed") return "FAILED";
  if (raw === "reversed") return "REVERSED";
  if (event === "transfer.success") return "SUCCESS";
  if (event === "transfer.failed") return "FAILED";
  if (event === "transfer.reversed") return "REVERSED";
  if (event === "transfer.pending") return "PENDING";
  return "UNKNOWN";
}

export function extractPaystackPayout(data = {}, { eventName = "", source = "WEBHOOK", rawPayload = null } = {}) {
  const recipient = data?.recipient && typeof data.recipient === "object" ? data.recipient : {};
  const details = recipient?.details && typeof recipient.details === "object" ? recipient.details : {};
  const sourceData = data?.source && typeof data.source === "object" ? data.source : {};
  const subaccount = sourceData?.subaccount && typeof sourceData.subaccount === "object" ? sourceData.subaccount : {};
  const amountZar = Number.isFinite(Number(data.amount)) ? toMoney(Number(data.amount) / 100) : toMoney(data.amount_zar || data.amountZar);
  const status = mapPaystackPayoutStatus({ eventName, status: data.status });
  const settledAt = status === "SUCCESS" ? parseTimestamp(data.settled_at || data.settledAt) || new Date().toISOString() : parseTimestamp(data.settled_at || data.settledAt);

  return {
    paystackTransferId: normalize(data.id || data.transfer_id || data.transferId) || null,
    paystackTransferCode: normalize(data.transfer_code || data.transferCode || data.reference) || null,
    subaccountCode: normalize(subaccount.subaccount_code || subaccount.subaccountCode || data.subaccount || data.subaccount_code) || null,
    amountZar,
    platformFeeAmount: toMoney(data.platform_fee_amount || data.platformFeeAmount),
    netToChurchAmount: toOptionalMoney(data.net_to_church_amount ?? data.netToChurchAmount),
    currency: normalize(data.currency || "ZAR").toUpperCase() || "ZAR",
    status,
    failureReason: normalize(data.failure_reason || data.failureReason || data.reason || data.gateway_response) || null,
    bankName: normalize(details.bank_name || details.bankName || data.bank_name || data.bankName) || null,
    bankAccountLast4: bankAccountLast4(details.account_number || details.accountNumber || data.account_number || data.accountNumber),
    recipientName: normalize(details.account_name || details.accountName || recipient.name || data.recipient_name || data.recipientName) || null,
    settlementDate: parseDate(data.settlement_date || data.settlementDate || data.settled_at || data.settledAt),
    initiatedAt: parseTimestamp(data.created_at || data.createdAt || data.initiated_at || data.initiatedAt),
    settledAt,
    paystackEventJson: rawPayload || data,
    source,
  };
}

export async function resolveChurchByPaystackSubaccountCode(subaccountCode) {
  const code = normalize(subaccountCode);
  if (!code) return null;
  const church = await db.oneOrNone(
    `
    select id, name, payout_email_recipients, null::uuid as "campusId"
    from churches
    where paystack_subaccount_code = $1
    limit 1
    `,
    [code]
  );
  if (church) return church;
  // a branch that banks separately (branches stage 3): the payout belongs to its church, marked with the branch
  return db.oneOrNone(
    `
    select ch.id, ch.name, ch.payout_email_recipients, c.id as "campusId"
    from church_campuses c
    join churches ch on ch.id = c.church_id
    where c.paystack_subaccount_code = $1
    limit 1
    `,
    [code]
  ).catch((err) => { if (err?.code === "42703") return null; throw err; });
}

export async function logPayoutReconciliation({
  churchId = null,
  checkedPayouts = 0,
  driftCount = 0,
  driftAmountZar = 0,
  details = null,
  severity = "OK",
} = {}) {
  return db.none(
    `
    insert into payout_reconciliation_logs (
      church_id, checked_payouts, drift_count, drift_amount_zar, details_json, severity
    ) values ($1,$2,$3,$4,$5::jsonb,$6)
    `,
    [
      churchId || null,
      Number(checkedPayouts) || 0,
      Number(driftCount) || 0,
      toMoney(driftAmountZar),
      details ? JSON.stringify(details) : null,
      severity,
    ]
  );
}

export async function upsertChurchPayout({ churchId, payout, source = "WEBHOOK", campusId = null } = {}) {
  if (!churchId) throw new Error("churchId is required for payout upsert");
  const values = [
    churchId,
    payout.paystackTransferId,
    payout.paystackTransferCode,
    payout.amountZar,
    payout.platformFeeAmount,
    payout.netToChurchAmount,
    payout.currency,
    payout.status,
    payout.failureReason,
    payout.bankName,
    payout.bankAccountLast4,
    payout.recipientName,
    payout.settlementDate,
    payout.initiatedAt,
    payout.settledAt,
    JSON.stringify(payout.paystackEventJson || {}),
    source,
    campusId || null,
  ];
  const conflictTarget = payout.paystackTransferId
    ? "(paystack_transfer_id) where paystack_transfer_id is not null"
    : payout.paystackTransferCode
    ? "(paystack_transfer_code) where paystack_transfer_code is not null"
    : null;
  const insertSql = `
    insert into church_payouts (
      church_id, paystack_transfer_id, paystack_transfer_code, amount_zar,
      platform_fee_amount, net_to_church_amount, currency, status,
      failure_reason, bank_name, bank_account_last4, recipient_name,
      settlement_date, initiated_at, settled_at, paystack_event_json, source, campus_id
    ) values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::jsonb,$17,$18)
  `;
  if (!conflictTarget) {
    return db.one(`${insertSql} returning *`, values);
  }
  return db.one(
    `
    ${insertSql}
    on conflict ${conflictTarget} do update set
      church_id = excluded.church_id,
      paystack_transfer_code = coalesce(excluded.paystack_transfer_code, church_payouts.paystack_transfer_code),
      amount_zar = excluded.amount_zar,
      platform_fee_amount = excluded.platform_fee_amount,
      net_to_church_amount = coalesce(excluded.net_to_church_amount, church_payouts.net_to_church_amount),
      currency = excluded.currency,
      -- a failed payout that was paid again stays REPLACED when Paystack repeats the old failure
      status = case when church_payouts.status = 'REPLACED' and excluded.status in ('FAILED','REVERSED') then 'REPLACED' else excluded.status end,
      failure_reason = excluded.failure_reason,
      bank_name = excluded.bank_name,
      bank_account_last4 = excluded.bank_account_last4,
      recipient_name = excluded.recipient_name,
      settlement_date = coalesce(excluded.settlement_date, church_payouts.settlement_date),
      initiated_at = coalesce(excluded.initiated_at, church_payouts.initiated_at),
      settled_at = case
        when excluded.status = 'SUCCESS' then coalesce(excluded.settled_at, church_payouts.settled_at)
        else null
      end,
      paystack_event_json = excluded.paystack_event_json,
      source = excluded.source,
      campus_id = coalesce(excluded.campus_id, church_payouts.campus_id),
      updated_at = now()
    returning *
    `,
    values
  );
}

async function findExistingPayout(payout = {}) {
  if (payout.paystackTransferId) {
    return db.oneOrNone("select id, status from church_payouts where paystack_transfer_id=$1 limit 1", [
      payout.paystackTransferId,
    ]);
  }
  if (payout.paystackTransferCode) {
    return db.oneOrNone("select id, status from church_payouts where paystack_transfer_code=$1 limit 1", [
      payout.paystackTransferCode,
    ]);
  }
  return null;
}

function payoutTransactionCutoff({ settledAt = null, settlementDate = null, initiatedAt = null } = {}) {
  const settled = parseTimestamp(settledAt);
  if (settled) return settled;
  const settlement = parseDate(settlementDate);
  if (settlement) return `${settlement}T23:59:59.999Z`;
  const initiated = parseTimestamp(initiatedAt);
  if (initiated) return initiated;
  return null;
}

export async function attachTransactionsToPayout({
  churchId,
  payoutId,
  payoutAmountZar,
  payoutCutoffAt = null,
  logDrift = true,
  subaccountCode = null,
  churchSubaccountCode = null,
} = {}) {
  if (!churchId || !payoutId) return { linkedCount: 0, linkedTotal: 0, drift: toMoney(payoutAmountZar) };
  const payoutAmount = toMoney(payoutAmountZar);
  const cutoffAt = parseTimestamp(payoutCutoffAt);
  return db.tx(async (t) => {
    const existingLink = await t.one(
      `
      select
        count(*)::int as linked_count,
        coalesce(sum(amount_share_zar),0)::numeric(14,2) as linked_total
      from church_payout_transactions
      where payout_id = $1
      `,
      [payoutId]
    );
    let linkedTotal = toMoney(existingLink.linked_total);
    let linkedCount = Number(existingLink.linked_count || 0);
    const remainingAmount = toMoney(payoutAmount - linkedTotal);
    if (remainingAmount <= 0.01) {
      return { linkedCount, linkedTotal, drift: toMoney(payoutAmount - linkedTotal) };
    }

    const params = [churchId];
    const cutoffSql = cutoffAt ? "and coalesce(pi.created_at, tx.created_at) <= $2::timestamptz" : "";
    if (cutoffAt) params.push(cutoffAt);
    // only gifts that settled to this payout's account: a branch account's own gifts, or the church's (gifts from
    // before accounts were recorded count as the church's)
    let accountSql = "";
    if (subaccountCode) {
      params.push(subaccountCode);
      accountSql = churchSubaccountCode && subaccountCode === churchSubaccountCode
        ? `and coalesce(pi.metadata->>'settlementSubaccount', $${params.length}) = $${params.length}`
        : `and pi.metadata->>'settlementSubaccount' = $${params.length}`;
    }
    const rows = await t.any(
      `
      select
        tx.id,
        coalesce(tx.church_net_amount, tx.amount, 0)::numeric(14,2) as net_amount
      from transactions tx
      left join payment_intents pi on pi.id = tx.payment_intent_id
      left join church_payout_transactions cpt on cpt.transaction_id = tx.id
      where tx.church_id = $1
        and cpt.id is null
        and lower(coalesce(tx.provider, pi.provider, '')) = 'paystack'
        and upper(coalesce(pi.status, '')) in ('CONFIRMED','SETTLED','PROCESSED','PAID')
        ${cutoffSql}
        ${accountSql}
      order by tx.created_at asc
      `,
      params
    );
    const exactMatch = rows.find((row) => Math.abs(toMoney(row.net_amount) - remainingAmount) <= 0.01);
    if (exactMatch) {
      const amount = toMoney(exactMatch.net_amount);
      await t.none(
        `
        insert into church_payout_transactions (payout_id, transaction_id, amount_share_zar)
        values ($1,$2,$3)
        on conflict (payout_id, transaction_id) do nothing
        `,
        [payoutId, exactMatch.id, amount]
      );
      linkedTotal = toMoney(linkedTotal + amount);
      linkedCount += 1;
      return { linkedCount, linkedTotal, drift: toMoney(payoutAmount - linkedTotal) };
    }
    for (const row of rows) {
      const amount = toMoney(row.net_amount);
      if (amount <= 0) continue;
      if (linkedTotal + amount > payoutAmount + 0.01) continue;
      await t.none(
        `
        insert into church_payout_transactions (payout_id, transaction_id, amount_share_zar)
        values ($1,$2,$3)
        on conflict (payout_id, transaction_id) do nothing
        `,
        [payoutId, row.id, amount]
      );
      linkedTotal = toMoney(linkedTotal + amount);
      linkedCount += 1;
    }
    const drift = toMoney(payoutAmount - linkedTotal);
    if (logDrift && Math.abs(drift) > 1) {
      await t.none(
        `
        insert into payout_reconciliation_logs (
          church_id, checked_payouts, drift_count, drift_amount_zar, details_json, severity
        ) values ($1,1,1,$2,$3::jsonb,'WARN')
        `,
        [
          churchId,
          Math.abs(drift),
          JSON.stringify({ kind: "PAYOUT_LINK_DRIFT", payoutId, payoutAmount, linkedTotal, linkedCount }),
        ]
      );
    }
    return { linkedCount, linkedTotal, drift };
  });
}

async function updatePayoutNetFromLinkedTransactions(payoutId) {
  if (!payoutId) return null;
  return db.oneOrNone(
    `
    update church_payouts p
    set net_to_church_amount = linked.linked_total,
        updated_at = now()
    from (
      select
        cpt.payout_id,
        coalesce(sum(coalesce(cpt.amount_share_zar, tx.church_net_amount, tx.amount, 0)),0)::numeric(14,2) as linked_total,
        count(*)::int as linked_count
      from church_payout_transactions cpt
      join transactions tx on tx.id = cpt.transaction_id
      where cpt.payout_id = $1
      group by cpt.payout_id
    ) linked
    where p.id = linked.payout_id
      and p.net_to_church_amount is null
      and linked.linked_count > 0
      and linked.linked_total > 0
    returning p.*
    `,
    [payoutId]
  );
}

// Paystack pays a failed settlement again as a NEW settlement of the same amount. The newest failed payout of that
// amount in the 45 days before this paid one is marked REPLACED, so it stops reading as money that did not arrive.
export async function markReplacedPayout(paid = {}, t = db) {
  if (!paid?.id || normalize(paid.status).toUpperCase() !== "SUCCESS" || !(Number(paid.net_to_church_amount) > 0)) return null;
  return t.oneOrNone(
    `
    update church_payouts f
    set status = 'REPLACED', replaced_by_payout_id = $1, updated_at = now()
    where f.id = (
      select x.id from church_payouts x
      where x.church_id = $2 and x.id <> $1 and x.status in ('FAILED','REVERSED')
        and x.campus_id is not distinct from $3
        and x.net_to_church_amount = $4
        and x.created_at < $5 and x.created_at >= $5::timestamptz - interval '45 days'
      order by x.created_at desc limit 1
    )
    and not exists (select 1 from church_payouts r where r.replaced_by_payout_id = $1)
    returning f.id
    `,
    [paid.id, paid.church_id, paid.campus_id || null, paid.net_to_church_amount, paid.created_at]
  );
}

async function detachTransactionsFromPayout(payoutId) {
  if (!payoutId) return 0;
  const result = await db.result("delete from church_payout_transactions where payout_id=$1", [payoutId]);
  return Number(result?.rowCount || 0);
}

export async function processPaystackTransferEvent({ payload = {}, eventName = "", source = "WEBHOOK" } = {}) {
  const data = payload?.data && typeof payload.data === "object" ? payload.data : payload;
  const payout = extractPaystackPayout(data, { eventName, source, rawPayload: payload });
  const church = await resolveChurchByPaystackSubaccountCode(payout.subaccountCode);
  if (!church?.id) {
    await logPayoutReconciliation({
      checkedPayouts: 1,
      driftCount: 1,
      details: {
        kind: "PAYSTACK_TRANSFER_CHURCH_NOT_FOUND",
        eventName,
        subaccountCode: payout.subaccountCode,
        transferId: payout.paystackTransferId,
        transferCode: payout.paystackTransferCode,
      },
      severity: "WARN",
    });
    return {
      provider: "paystack",
      kind: "IGNORED_WEBHOOK",
      reason: "paystack_transfer_church_not_found",
      providerEventId: ["paystack", eventName, payout.paystackTransferId || payout.paystackTransferCode].filter(Boolean).join(":"),
      metadata: { payout },
    };
  }

  const existing = await findExistingPayout(payout);
  let row = await upsertChurchPayout({ churchId: church.id, payout, source, campusId: church.campusId || null });
  const churchSubaccountCode = church.campusId
    ? null
    : payout.subaccountCode || null;
  const accountMatch = { subaccountCode: payout.subaccountCode || null, churchSubaccountCode: church.campusId ? null : churchSubaccountCode };
  const shouldNotify = !existing || normalize(existing.status).toUpperCase() !== normalize(row.status).toUpperCase();
  let linkResult = null;
  if (payout.status === "SUCCESS") {
    linkResult = await attachTransactionsToPayout({
      churchId: church.id,
      payoutId: row.id,
      payoutAmountZar: payout.netToChurchAmount ?? payout.amountZar,
      payoutCutoffAt: payoutTransactionCutoff(payout),
      ...accountMatch,
    });
    if (payout.netToChurchAmount === null) {
      row = (await updatePayoutNetFromLinkedTransactions(row.id)) || row;
    }
    await markReplacedPayout(row).catch((err) => console.error("[payouts] replaced payout link failed", err?.message || err));
    if (shouldNotify) await sendPayoutSuccessEmail({ church, payout: row });
  } else if (payout.status === "FAILED" || payout.status === "REVERSED") {
    await detachTransactionsFromPayout(row.id);
    if (shouldNotify) await sendPayoutFailedEmail({ church, payout: row });
  } else if (payout.status === "PENDING") {
    linkResult = await attachTransactionsToPayout({
      churchId: church.id,
      payoutId: row.id,
      payoutAmountZar: payout.netToChurchAmount ?? payout.amountZar,
      payoutCutoffAt: payoutTransactionCutoff(payout),
      logDrift: false,
      ...accountMatch,
    });
    if (payout.netToChurchAmount === null) {
      row = (await updatePayoutNetFromLinkedTransactions(row.id)) || row;
    }
    if (shouldNotify) await sendPayoutInitiatedEmail({ church, payout: row });
  }

  return {
    provider: "paystack",
    kind: "IGNORED_WEBHOOK",
    reason: "paystack_transfer_processed",
    providerEventId: ["paystack", eventName, payout.paystackTransferId || payout.paystackTransferCode].filter(Boolean).join(":"),
    churchId: church.id,
    metadata: { payoutId: row.id, payout, linkResult },
  };
}
