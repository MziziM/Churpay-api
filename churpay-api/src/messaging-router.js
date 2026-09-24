import { db } from "./db.js";
import { createNotification } from "./notifications.js";
import { sendEmail } from "./email-delivery.js";
import {
  calcOverage,
  providerCostForMessage,
  resolveAllowance,
  unitsFromCounters,
} from "./messaging-pricing.js";
import { sendViaBulkSms } from "./messaging-bulksms.js";
import { sendViaSmsPortal } from "./messaging-smsportal.js";
import { sendViaTwilio } from "./messaging-twilio.js";
import { mayUseMessagingCredits } from "./messaging-cap.js";

const CHANNELS = new Set(["WHATSAPP", "SMS", "IN_APP"]);
const THRESHOLD_COPY = Object.freeze({
  80: "Heads up — your church has used 80% of this month's WhatsApp and SMS messages.",
  100: "Your church has used this month's WhatsApp and SMS messages. They pause until the 1st; members still get app notifications, and giving receipts, tickets, check-in and pickup messages still go. Upgrade your plan for more.",
  125: "Receipts, tickets and child check-in messages went past this month's limit. Consider upgrading your plan.",
});

function cleanChannel(value) {
  const channel = String(value || "").trim().toUpperCase();
  return CHANNELS.has(channel) ? channel : null;
}

function cleanPhone(value) {
  let phone = String(value || "").trim().replace(/\s+/g, "").replace(/[()-]/g, "");
  if (phone.toLowerCase().startsWith("whatsapp:")) phone = phone.slice("whatsapp:".length);
  if (phone.startsWith("+")) return phone;
  if (/^0\d{9}$/.test(phone)) return `+27${phone.slice(1)}`;
  if (/^27\d{9}$/.test(phone)) return `+${phone}`;
  return phone || null;
}

function firstName(fullName) {
  return String(fullName || "").trim().split(/\s+/)[0] || "Friend";
}

function periodMonthSql() {
  return "date_trunc('month', now() at time zone 'Africa/Johannesburg')::date";
}

/** Which SMS gateway is configured: smsportal, bulksms or twilio. */
export function smsProviderName() {
  const name = String(process.env.SMS_PROVIDER || "twilio").trim().toLowerCase();
  return name === "smsportal" || name === "bulksms" ? name : "twilio";
}

/** One templated SMS through the configured gateway (used by dispatch and by the admin test send). */
export async function sendProviderSms({ to, templateKey, vars }) {
  const provider = smsProviderName();
  if (provider === "smsportal") return sendViaSmsPortal({ to, template: templateKey, vars });
  if (provider === "bulksms") return sendViaBulkSms({ to, template: templateKey, vars });
  return sendViaTwilio({ channel: "SMS", to, template: templateKey, vars });
}

async function sendExternalMessage({ channel, to, templateKey, vars }) {
  if (channel === "SMS") return sendProviderSms({ to, templateKey, vars });
  return sendViaTwilio({ channel, to, template: templateKey, vars });
}

async function loadMember(churchId, memberPk) {
  return db.oneOrNone(
    `
    select
      m.id as "memberPk",
      m.member_id as "memberId",
      m.full_name as "fullName",
      m.phone,
      m.email,
      coalesce(p.whatsapp_number, m.phone) as "whatsappNumber",
      (coalesce(p.whatsapp_consent, false) or coalesce(mmc.whatsapp_opt_in, false)) as "whatsappConsent",
      exists (
        select 1 from push_tokens pt
        where pt.member_id = m.id and pt.revoked_at is null
      ) as "hasPushToken"
    from members m
    left join member_message_consent mmc
      on mmc.member_id = m.id
     and mmc.church_id = m.church_id
    left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
    where m.id=$1 and m.church_id=$2
    limit 1
    `,
    [memberPk, churchId]
  );
}

async function loadChurch(churchId) {
  return db.oneOrNone(
    `
    select
      id,
      name,
      platform_fee_tier,
      messaging_tier,
      messaging_allowance_override
    from churches
    where id=$1
    limit 1
    `,
    [churchId]
  );
}

async function recordLog({
  churchId,
  broadcastId = null,
  memberPk = null,
  channel,
  templateKey = null,
  conversationType = null,
  toPhone = null,
  status,
  providerMessageId = null,
  providerError = null,
  billableUnits = 1,
  costZar = null,
}) {
  return db.oneOrNone(
    `
    insert into church_message_log (
      church_id,
      broadcast_id,
      member_pk,
      channel,
      template_key,
      conversation_type,
      to_phone,
      status,
      provider_message_id,
      provider_error,
      billable_units,
      cost_zar,
      sent_at
    )
    values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,now())
    returning id
    `,
    [
      churchId,
      broadcastId,
      memberPk,
      channel,
      templateKey,
      conversationType,
      toPhone,
      status,
      providerMessageId,
      providerError,
      billableUnits,
      costZar,
    ]
  );
}

async function recordBroadcastRecipient({ churchId, broadcastId, memberPk, memberId, notificationId = null, status, error = null }) {
  if (!broadcastId) return null;
  return db.oneOrNone(
    `
    insert into church_broadcast_recipients (
      broadcast_id, church_id, member_pk, member_id, notification_id, status, error, created_at
    )
    values ($1,$2,$3,$4,$5,$6,$7,now())
    on conflict (broadcast_id, member_pk) do update set
      member_id = coalesce(excluded.member_id, church_broadcast_recipients.member_id),
      notification_id = coalesce(excluded.notification_id, church_broadcast_recipients.notification_id),
      status = excluded.status,
      error = excluded.error
    returning id
    `,
    [broadcastId, churchId, memberPk, memberId || null, notificationId, status, error]
  );
}

/** Count one WhatsApp/SMS/in-app message against the church's month (also used by the notification outbox). */
export async function recordMessagingUsage({ churchId, channel, conversationType = null }) {
  if (!churchId || !cleanChannel(channel)) return null;
  return incrementUsage({ churchId, channel: cleanChannel(channel), conversationType });
}

async function incrementUsage({ churchId, channel, conversationType }) {
  const church = await loadChurch(churchId);
  const allowance = resolveAllowance(church || {});
  const utilityInc = channel === "WHATSAPP" && conversationType !== "MARKETING" ? 1 : 0;
  const marketingInc = channel === "WHATSAPP" && conversationType === "MARKETING" ? 1 : 0;
  const smsInc = channel === "SMS" ? 1 : 0;
  const inAppInc = channel === "IN_APP" ? 1 : 0;

  const row = await db.one(
    `
    insert into church_message_usage (
      church_id,
      period_month,
      whatsapp_utility_count,
      whatsapp_marketing_count,
      sms_count,
      in_app_count,
      allowance_units,
      updated_at
    )
    values ($1, ${periodMonthSql()}, $2, $3, $4, $5, $6, now())
    on conflict (church_id, period_month) do update set
      whatsapp_utility_count = church_message_usage.whatsapp_utility_count + excluded.whatsapp_utility_count,
      whatsapp_marketing_count = church_message_usage.whatsapp_marketing_count + excluded.whatsapp_marketing_count,
      sms_count = church_message_usage.sms_count + excluded.sms_count,
      in_app_count = church_message_usage.in_app_count + excluded.in_app_count,
      allowance_units = excluded.allowance_units,
      updated_at = now()
    returning
      period_month as "periodMonth",
      whatsapp_utility_count as "whatsappUtility",
      whatsapp_marketing_count as "whatsappMarketing",
      sms_count as sms,
      in_app_count as "inApp"
    `,
    [churchId, utilityInc, marketingInc, smsInc, inAppInc, allowance == null ? 0 : allowance]
  );
  const units = unitsFromCounters(row);
  const overage = calcOverage(units, allowance);
  await db.none(
    `
    update church_message_usage
    set total_billable_units=$3,
        overage_units=$4,
        overage_amount_zar=$5,
        updated_at=now()
    where church_id=$1 and period_month=$2
    `,
    [churchId, row.periodMonth, units, overage.overageUnits, overage.overageAmount]
  );
  await checkAndAlertThreshold(churchId, row.periodMonth);
  return { periodMonth: row.periodMonth, units, allowance, ...overage };
}

async function notifyAdminsThreshold({ churchId, threshold, message }) {
  const admins = await db.manyOrNone(
    `
    select id, full_name as "fullName", email
    from members
    where church_id=$1
      and lower(coalesce(role,'')) = 'admin'
    order by created_at asc
    limit 25
    `,
    [churchId]
  );
  await Promise.allSettled(
    admins.map((admin) =>
      createNotification({
        churchId,
        memberId: admin.id,
        type: "MESSAGING_ALLOWANCE",
        title: `Messaging allowance ${threshold}%`,
        body: message,
        data: { threshold },
        sendPush: true,
      })
    )
  );
  await Promise.allSettled(
    admins
      .filter((admin) => String(admin.email || "").trim())
      .map((admin) =>
        sendEmail({
          to: admin.email,
          subject: `ChurPay messaging allowance ${threshold}%`,
          text: message,
          html: `<p>${message}</p>`,
        })
      )
  );
}

export async function checkAndAlertThreshold(churchId, periodMonth) {
  const church = await loadChurch(churchId);
  const allowance = resolveAllowance(church || {});
  if (allowance == null || allowance <= 0) return;
  const usage = await db.oneOrNone(
    `
    select total_billable_units as "totalBillable"
    from church_message_usage
    where church_id=$1 and period_month=$2
    limit 1
    `,
    [churchId, periodMonth]
  );
  const used = Number(usage?.totalBillable || 0);
  for (const threshold of [80, 100, 125]) {
    if (used / allowance < threshold / 100) continue;
    const inserted = await db.result(
      `
      insert into church_message_threshold_alerts (church_id, period_month, threshold_pct, alerted_at)
      values ($1,$2,$3,now())
      on conflict do nothing
      `,
      [churchId, periodMonth, threshold]
    );
    if (inserted.rowCount > 0) {
      await notifyAdminsThreshold({ churchId, threshold, message: THRESHOLD_COPY[threshold] });
    }
  }
}

export async function dispatchMessage({
  churchId,
  memberPk,
  broadcastId = null,
  templateKey = null,
  vars = {},
  preferredChannels = ["WHATSAPP", "SMS", "IN_APP"],
  title = null,
  body = null,
} = {}) {
  const member = await loadMember(churchId, memberPk);
  if (!member) return { ok: false, reason: "INVALID_MEMBER", channel: null };
  const channels = (Array.isArray(preferredChannels) ? preferredChannels : ["WHATSAPP", "SMS", "IN_APP"])
    .map(cleanChannel)
    .filter(Boolean);

  let lastAttempt = null;
  let paused = false;
  const mergedVars = { firstName: firstName(member.fullName), ...vars };
  const externalAllowed = await mayUseMessagingCredits(churchId, templateKey);

  for (const channel of channels) {
    const whatsappPhone = cleanPhone(member.whatsappNumber || member.phone);
    const smsPhone = cleanPhone(member.phone);
    const eligible =
      (channel === "WHATSAPP" && member.whatsappConsent === true && whatsappPhone) ||
      (channel === "SMS" && smsPhone) ||
      channel === "IN_APP";
    if (!eligible) continue;

    lastAttempt = channel;
    if (channel === "IN_APP") {
      try {
        const notification = await createNotification({
          churchId,
          memberId: member.memberPk,
          type: "CHURCH_BROADCAST",
          title: title || "Church update",
          body: body || String(vars?.message || "You have a new church update."),
          data: { churchId, broadcastId, templateKey, ...vars },
          sendPush: Boolean(member.hasPushToken),
          sendWhatsApp: false,
        });
        await recordLog({ churchId, broadcastId, memberPk, channel, templateKey, status: "SENT", billableUnits: 0, costZar: 0 });
        await recordBroadcastRecipient({
          churchId,
          broadcastId,
          memberPk,
          memberId: member.memberId,
          notificationId: notification?.id || null,
          status: "SENT",
        });
        await incrementUsage({ churchId, channel, conversationType: null });
        return { ok: true, channel, providerMessageId: notification?.id || null };
      } catch (err) {
        await recordLog({ churchId, broadcastId, memberPk, channel, templateKey, status: "FAILED", providerError: err?.message || String(err), billableUnits: 0, costZar: 0 });
        await recordBroadcastRecipient({ churchId, broadcastId, memberPk, memberId: member.memberId, status: "FAILED", error: err?.message || String(err) });
      }
      continue;
    }

    if (!externalAllowed) {
      // this month's WhatsApp/SMS are used up: the next channel (the app) still reaches the member
      paused = true;
      continue;
    }
    const targetPhone = channel === "WHATSAPP" ? whatsappPhone : smsPhone;
    const result = await sendExternalMessage({ channel, to: targetPhone, templateKey, vars: mergedVars });
    if (result.ok) {
      const cost = providerCostForMessage({ channel, conversationType: result.conversationType });
      await recordLog({
        churchId,
        broadcastId,
        memberPk,
        channel,
        templateKey,
        conversationType: result.conversationType,
        toPhone: targetPhone,
        status: "SENT",
        providerMessageId: result.providerMessageId,
        billableUnits: 1,
        costZar: cost,
      });
      await recordBroadcastRecipient({ churchId, broadcastId, memberPk, memberId: member.memberId, status: "SENT" });
      await incrementUsage({ churchId, channel, conversationType: result.conversationType });
      return { ok: true, channel, providerMessageId: result.providerMessageId, conversationType: result.conversationType };
    }
    await recordLog({
      churchId,
      broadcastId,
      memberPk,
      channel,
      templateKey,
      conversationType: result.conversationType,
      toPhone: targetPhone,
      status: "FAILED",
      providerError: result.error,
      billableUnits: 0,
      costZar: 0,
    });
    await recordBroadcastRecipient({ churchId, broadcastId, memberPk, memberId: member.memberId, status: "FAILED", error: result.error });
  }

  if (paused) {
    await recordLog({ churchId, broadcastId, memberPk, channel: lastAttempt || "SMS", templateKey, status: "FAILED", providerError: "ALLOWANCE_REACHED", billableUnits: 0, costZar: 0 });
    await recordBroadcastRecipient({ churchId, broadcastId, memberPk, memberId: member.memberId, status: "FAILED", error: "ALLOWANCE_REACHED" });
    return { ok: false, reason: "ALLOWANCE_REACHED", channel: lastAttempt };
  }
  if (lastAttempt) return { ok: false, reason: "DELIVERY_FAILED", channel: lastAttempt };
  await recordLog({ churchId, broadcastId, memberPk, channel: "IN_APP", templateKey, status: "FAILED", providerError: "NO_CHANNEL", billableUnits: 0, costZar: 0 });
  await recordBroadcastRecipient({ churchId, broadcastId, memberPk, memberId: member.memberId, status: "FAILED", error: "NO_CHANNEL" });
  return { ok: false, reason: "NO_CHANNEL", channel: null };
}

export async function dispatchContactMessage({
  churchId,
  toPhone,
  templateKey = null,
  vars = {},
  preferredChannels = ["WHATSAPP", "SMS"],
} = {}) {
  const channels = (Array.isArray(preferredChannels) ? preferredChannels : ["WHATSAPP", "SMS"])
    .map(cleanChannel)
    .filter((channel) => channel === "WHATSAPP" || channel === "SMS");
  const targetPhone = cleanPhone(toPhone);
  if (!targetPhone) {
    await recordLog({
      churchId,
      channel: "SMS",
      templateKey,
      status: "FAILED",
      providerError: "NO_PHONE",
      billableUnits: 0,
      costZar: 0,
    });
    return { ok: false, reason: "NO_PHONE", channel: null };
  }

  if (!(await mayUseMessagingCredits(churchId, templateKey))) {
    await recordLog({ churchId, channel: channels[0] || "SMS", templateKey, toPhone: targetPhone, status: "FAILED", providerError: "ALLOWANCE_REACHED", billableUnits: 0, costZar: 0 });
    return { ok: false, reason: "ALLOWANCE_REACHED", channel: null };
  }

  let lastAttempt = null;
  for (const channel of channels) {
    lastAttempt = channel;
    const result = await sendExternalMessage({ channel, to: targetPhone, templateKey, vars });
    if (result.ok) {
      const cost = providerCostForMessage({ channel, conversationType: result.conversationType });
      await recordLog({
        churchId,
        channel,
        templateKey,
        conversationType: result.conversationType,
        toPhone: targetPhone,
        status: "SENT",
        providerMessageId: result.providerMessageId,
        billableUnits: 1,
        costZar: cost,
      });
      await incrementUsage({ churchId, channel, conversationType: result.conversationType });
      return { ok: true, channel, providerMessageId: result.providerMessageId, conversationType: result.conversationType };
    }
    await recordLog({
      churchId,
      channel,
      templateKey,
      conversationType: result.conversationType,
      toPhone: targetPhone,
      status: "FAILED",
      providerError: result.error,
      billableUnits: 0,
      costZar: 0,
    });
  }

  return { ok: false, reason: "DELIVERY_FAILED", channel: lastAttempt };
}
