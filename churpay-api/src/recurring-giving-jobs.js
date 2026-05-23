import crypto from "node:crypto";
import { db } from "./db.js";
import { PaymentGatewayFactory } from "./payments/index.js";
import { applyPaymentEvent } from "./payments/apply-payment-event.js";
import { resolveChurchPlatformFeeConfig } from "./platform-fees.js";

const DEFAULT_SUPERADMIN_CUT_PCT = 1;

function normalize(value) {
  return String(value || "").trim();
}

function toCurrencyNumber(value) {
  const rounded = Math.round(Number(value) * 100) / 100;
  return Number.isFinite(rounded) ? Number(rounded.toFixed(2)) : 0;
}

function readFeeConfig() {
  const superPct = Number(process.env.SUPERADMIN_CUT_PCT ?? DEFAULT_SUPERADMIN_CUT_PCT);
  return {
    superPct: Number.isFinite(superPct) ? superPct : DEFAULT_SUPERADMIN_CUT_PCT,
  };
}

function makeRecurringPaymentReference() {
  return "SUB-" + crypto.randomBytes(8).toString("hex").toUpperCase();
}

async function listDuePaystackRecurringGivings(limit) {
  return db.manyOrNone(
    `
    select
      rg.*,
      m.full_name as "memberName",
      m.phone as "memberPhone",
      m.email as "memberEmail",
      f.name as "fundName",
      c.name as "churchName"
    from recurring_givings rg
    join members m on m.id = rg.member_id
    join funds f on f.id = rg.fund_id
    join churches c on c.id = rg.church_id
    where coalesce(rg.provider, '') = 'paystack'
      and rg.status = 'ACTIVE'
      and rg.paystack_authorization_code is not null
      and rg.paystack_authorization_code <> ''
      and coalesce(rg.paystack_authorization_email, m.email, '') <> ''
      and coalesce(rg.next_billing_date, rg.billing_date) <= current_date
      and (coalesce(rg.cycles, 0) = 0 or coalesce(rg.cycles_completed, 0) < coalesce(rg.cycles, 0))
    order by coalesce(rg.next_billing_date, rg.billing_date) asc, rg.created_at asc
    limit $1
    `,
    [Math.min(Math.max(Number(limit || 25), 1), 100)]
  );
}

export async function runPaystackRecurringGivingJobs({ limit = 25 } = {}) {
  const enabled = ["1", "true", "yes", "on"].includes(String(process.env.PAYSTACK_RECURRING_JOBS_ENABLED ?? "true").toLowerCase());
  if (!enabled) return { skipped: true, reason: "disabled" };

  const rows = await listDuePaystackRecurringGivings(limit);
  let processed = 0;
  let charged = 0;
  let failed = 0;
  const gateway = PaymentGatewayFactory.getByProvider("paystack", { strict: true });
  const feeCfg = readFeeConfig();

  for (const row of rows) {
    processed += 1;
    const cycleNo = Math.max(1, Number(row.cycles_completed || 0) + 1);
    const donationAmount = toCurrencyNumber(row.donation_amount || 0);
    const churchFeeCfg = await resolveChurchPlatformFeeConfig(db, row.church_id);
    const platformFeeAmount = toCurrencyNumber(churchFeeCfg.fixed + donationAmount * churchFeeCfg.pct);
    const grossAmount = toCurrencyNumber(donationAmount + platformFeeAmount);
    const superadminCutAmount = toCurrencyNumber(platformFeeAmount * feeCfg.superPct);
    const reference = makeRecurringPaymentReference();
    const itemName = normalize(`${row.churchName || "Church"} - ${row.fundName || "Recurring giving"} #${cycleNo}`).slice(0, 100);

    let intent = null;
    try {
      intent = await db.one(
        `
        insert into payment_intents (
          church_id, fund_id, amount, currency, status,
          member_name, member_phone, payer_name, payer_phone, payer_email, payer_type,
          channel, provider, provider_payment_id, m_payment_id, item_name,
          platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
          source, recurring_giving_id, recurring_cycle_no, service_date, notes, provider_intent_ref, metadata,
          created_at, updated_at
        ) values (
          $1,$2,$3,$4,'PENDING',
          $5,$6,$5,$6,$7,'member',
          'recurring_job','paystack',null,$8,$9,
          $10,$11,$12,$13,$14,$15,
          'RECURRING',$16,$17,current_date,$18,$8,$19::jsonb,
          now(),now()
        )
        returning *
        `,
        [
          row.church_id,
          row.fund_id,
          donationAmount,
          normalize(row.currency || "ZAR").toUpperCase() || "ZAR",
          row.memberName || "",
          row.memberPhone || "",
          row.paystack_authorization_email || row.memberEmail || null,
          reference,
          itemName,
          platformFeeAmount,
          churchFeeCfg.pct,
          churchFeeCfg.fixed,
          grossAmount,
          superadminCutAmount,
          feeCfg.superPct,
          row.id,
          cycleNo,
          row.notes || null,
          JSON.stringify({ source: "RECURRING", recurringGivingId: row.id, cycleNo }),
        ]
      );

      const result = await gateway.chargeAuthorization({
        churchId: row.church_id,
        intent,
        amount: grossAmount,
        currency: normalize(row.currency || "ZAR").toUpperCase() || "ZAR",
        source: "RECURRING",
        platformFeeAmount,
        authorizationCode: row.paystack_authorization_code,
        payerEmail: row.paystack_authorization_email || row.memberEmail,
        metadata: {
          paymentIntentId: intent.id,
          recurringGivingId: row.id,
          cycleNo,
          fundId: row.fund_id,
          churchId: row.church_id,
        },
        providerIntentRef: reference,
      });
      await applyPaymentEvent(result.event);
      charged += 1;
    } catch (err) {
      failed += 1;
      await db.none(
        `
        update recurring_givings
        set
          status = case when coalesce(cycles_completed, 0) = 0 then 'FAILED' else status end,
          last_error = $2,
          next_billing_date = current_date + interval '1 day',
          updated_at = now()
        where id = $1
        `,
        [row.id, normalize(err?.message || err).slice(0, 1000)]
      );
      if (intent?.id) {
        await db.none("update payment_intents set status='FAILED', updated_at=now() where id=$1", [intent.id]);
      }
    }
  }

  return { processed, charged, failed };
}
