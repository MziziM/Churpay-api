import { db } from "../db.js";
import { sendSuperPayoutDigest } from "../payout-notification-email.js";

function money(value) {
  const rounded = Math.round(Number(value || 0) * 100) / 100;
  return Number.isFinite(rounded) ? Number(rounded.toFixed(2)) : 0;
}

function todaySast() {
  return new Intl.DateTimeFormat("en-CA", {
    timeZone: "Africa/Johannesburg",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).format(new Date());
}

export async function loadPayoutAnomalies() {
  const overdue = await db.any(
    `
    select p.id, p.church_id as "churchId", c.name as "churchName", p.status,
      p.amount_zar as "amountZar", p.net_to_church_amount as "netToChurchAmount",
      p.settlement_date as "settlementDate", p.created_at as "createdAt",
      p.paystack_transfer_code as "paystackTransferCode"
    from church_payouts p
    join churches c on c.id = p.church_id
    where p.status = 'PENDING'
      and p.created_at < now() - interval '3 days'
    order by p.created_at asc
    limit 50
    `
  );

  const failed = await db.any(
    `
    select p.id, p.church_id as "churchId", c.name as "churchName", p.status,
      p.amount_zar as "amountZar", p.net_to_church_amount as "netToChurchAmount",
      p.failure_reason as "failureReason", p.created_at as "createdAt",
      p.paystack_transfer_code as "paystackTransferCode"
    from church_payouts p
    join churches c on c.id = p.church_id
    where p.status in ('FAILED','REVERSED')
      and p.created_at >= now() - interval '7 days'
    order by p.created_at desc
    limit 50
    `
  );

  const drift = await db.any(
    `
    select p.id, p.church_id as "churchId", c.name as "churchName", p.status,
      p.net_to_church_amount as "netToChurchAmount",
      coalesce(sum(cpt.amount_share_zar),0)::numeric(14,2) as "linkedAmount",
      abs(p.net_to_church_amount - coalesce(sum(cpt.amount_share_zar),0))::numeric(14,2) as "driftAmountZar",
      p.paystack_transfer_code as "paystackTransferCode"
    from church_payouts p
    join churches c on c.id = p.church_id
    left join church_payout_transactions cpt on cpt.payout_id = p.id
    where p.status = 'SUCCESS'
      and p.settled_at is not null
      and p.created_at >= now() - interval '30 days'
      and p.net_to_church_amount is not null
    group by p.id, c.name
    having abs(p.net_to_church_amount - coalesce(sum(cpt.amount_share_zar),0)) > 1
    order by "driftAmountZar" desc
    limit 50
    `
  );

  return { overdue, failed, drift };
}

export async function runSuperPayoutDigestJob() {
  const today = todaySast();
  const summary = await db.one(
    `
    with payout_money as (
      select
        p.id,
        p.status,
        coalesce(p.settlement_date, p.created_at::date) as payout_day,
        coalesce(
          nullif(p.net_to_church_amount, 0),
          nullif(p.amount_zar, 0),
          nullif(sum(cpt.amount_share_zar), 0),
          0
        )::numeric(14,2) as display_amount
      from church_payouts p
      left join church_payout_transactions cpt on cpt.payout_id = p.id
      group by p.id
    )
    select
      count(*) filter (where status = 'SUCCESS' and payout_day = $1::date)::int as "settledCount",
      coalesce(sum(display_amount) filter (where status = 'SUCCESS' and payout_day = $1::date),0)::numeric(14,2) as "settledTotal",
      count(*) filter (where status = 'PENDING')::int as "pendingCount",
      coalesce(sum(display_amount) filter (where status = 'PENDING'),0)::numeric(14,2) as "pendingTotal"
    from payout_money
    `,
    [today]
  );
  const anomalies = await loadPayoutAnomalies();
  return sendSuperPayoutDigest({ summary, anomalies });
}

export async function runPayoutReconciliation() {
  const warnings = await db.any(
    `
    select p.id, p.church_id as "churchId", c.name as "churchName",
      p.net_to_church_amount as "expectedAmount",
      coalesce(sum(cpt.amount_share_zar),0)::numeric(14,2) as "linkedAmount",
      abs(p.net_to_church_amount - coalesce(sum(cpt.amount_share_zar),0))::numeric(14,2) as "driftAmount"
    from church_payouts p
    join churches c on c.id = p.church_id
    left join church_payout_transactions cpt on cpt.payout_id = p.id
    where p.status = 'SUCCESS'
      and p.settled_at is not null
      and p.created_at >= now() - interval '30 days'
      and p.net_to_church_amount is not null
    group by p.id, c.name
    having abs(p.net_to_church_amount - coalesce(sum(cpt.amount_share_zar),0)) > 1
    order by "driftAmount" desc
    `
  );

  for (const row of warnings) {
    await db.none(
      `
      insert into payout_reconciliation_logs (
        church_id, checked_payouts, drift_count, drift_amount_zar, details_json, severity
      ) values ($1,1,1,$2,$3::jsonb,'WARN')
      `,
      [
        row.churchId,
        money(row.driftAmount),
        JSON.stringify({
          kind: "PAYOUT_LINKED_TRANSACTION_DRIFT",
          payoutId: row.id,
          churchName: row.churchName,
          expectedAmount: money(row.expectedAmount),
          linkedAmount: money(row.linkedAmount),
        }),
      ]
    );
  }

  const alerts = await db.any(
    `
    with church_tx as (
      select c.id as church_id, c.name,
        coalesce(sum(coalesce(t.church_net_amount, t.amount, 0)),0)::numeric(14,2) as tx_total
      from churches c
      left join transactions t on t.church_id = c.id
      left join payment_intents pi on pi.id = t.payment_intent_id
      where coalesce(c.paystack_connected, false) = true
        and nullif(btrim(c.paystack_subaccount_code), '') is not null
        and t.created_at::date between (current_date - interval '7 days')::date and (current_date - interval '2 days')::date
        and upper(coalesce(pi.status, '')) in ('CONFIRMED','SETTLED','PAID')
      group by c.id, c.name
    ),
    church_payout as (
      select church_id,
        coalesce(sum(net_to_church_amount),0)::numeric(14,2) as payout_total,
        count(*) filter (where net_to_church_amount is null)::int as unknown_payout_count
      from church_payouts
      where status = 'SUCCESS'
        and coalesce(settlement_date, created_at::date)
          between (current_date - interval '7 days')::date and (current_date - interval '2 days')::date
      group by church_id
    )
    select ct.church_id as "churchId", ct.name as "churchName",
      ct.tx_total as "transactionTotal",
      coalesce(cp.payout_total,0)::numeric(14,2) as "payoutTotal",
      abs(ct.tx_total - coalesce(cp.payout_total,0))::numeric(14,2) as "driftAmount"
    from church_tx ct
    left join church_payout cp on cp.church_id = ct.church_id
    where coalesce(cp.unknown_payout_count, 0) = 0
      and abs(ct.tx_total - coalesce(cp.payout_total,0)) > 5
    order by "driftAmount" desc
    `
  );

  for (const row of alerts) {
    await db.none(
      `
      insert into payout_reconciliation_logs (
        church_id, checked_payouts, drift_count, drift_amount_zar, details_json, severity
      ) values ($1,1,1,$2,$3::jsonb,'ALERT')
      `,
      [
        row.churchId,
        money(row.driftAmount),
        JSON.stringify({
          kind: "PAYOUT_WINDOW_DRIFT",
          churchName: row.churchName,
          transactionTotal: money(row.transactionTotal),
          payoutTotal: money(row.payoutTotal),
          window: "7_to_2_days_ago",
        }),
      ]
    );
  }

  if (alerts.length) {
    await sendSuperPayoutDigest({
      summary: {
        settledCount: 0,
        settledTotal: 0,
        pendingCount: 0,
        pendingTotal: 0,
      },
      anomalies: { overdue: [], failed: [], drift: alerts },
    });
  }

  if (!warnings.length && !alerts.length) {
    await db.none(
      `
      insert into payout_reconciliation_logs (
        checked_payouts, drift_count, drift_amount_zar, details_json, severity
      ) values (0,0,0,$1::jsonb,'OK')
      `,
      [JSON.stringify({ kind: "PAYOUT_RECONCILIATION", message: "No payout drift detected." })]
    );
  }

  return {
    checkedPayouts: warnings.length + alerts.length,
    driftCount: warnings.length + alerts.length,
    alertCount: alerts.length,
    warnCount: warnings.length,
  };
}
