import { db } from "./db.js";
import { createNotification, sendPushForNotification } from "./notifications.js";
import { sendWhatsAppMessage } from "./whatsapp-delivery.js";

const CHURCH_SERVICE_MAIN_CATEGORY = "MAIN";

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function parseIntEnv(name, fallback) {
  const n = Number(process.env[name]);
  return Number.isFinite(n) ? n : fallback;
}

function truncate(str, max) {
  const s = String(str || "");
  return s.length > max ? s.slice(0, max) : s;
}

function normalizeUpper(value, fallback = "") {
  const normalized = String(value || "").trim().toUpperCase();
  return normalized || fallback;
}

function firstName(fullName) {
  const normalized = String(fullName || "").trim();
  if (!normalized) return "";
  return normalized.split(/\s+/)[0] || "";
}

function resolveTimezone() {
  return String(process.env.NOTIFICATION_TIMEZONE || "Africa/Johannesburg").trim() || "Africa/Johannesburg";
}

export async function runBirthdayNotifications({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.BIRTHDAY_NOTIFICATIONS_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };

  const rows = await db.manyOrNone(
    `
    select m.id, m.full_name as "fullName"
    from members m
    where
      m.date_of_birth is not null
      and extract(month from m.date_of_birth) = extract(month from (now() at time zone $1)::date)
      and extract(day from m.date_of_birth) = extract(day from (now() at time zone $1)::date)
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type = 'BIRTHDAY'
          and (n.created_at at time zone $1)::date = (now() at time zone $1)::date
      )
    `,
    [timezone]
  );

  let sent = 0;
  for (const row of rows) {
    const name = firstName(row.fullName);
    await createNotification({
      memberId: row.id,
      type: "BIRTHDAY",
      title: "Happy birthday",
      body: name ? `Happy birthday ${name}! Have a blessed day.` : "Happy birthday! Have a blessed day.",
      data: { timezone, kind: "birthday" },
    });
    sent += 1;
  }

  return { ok: true, sent };
}

export async function runSaturdayCashReminder({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.CASH_SATURDAY_REMINDER_ENABLED, false);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };

  const hourLocal = Math.min(Math.max(parseIntEnv("CASH_SATURDAY_REMINDER_HOUR_LOCAL", 19), 0), 23);

  const local = await db.one(
    `
    select
      extract(dow from (now() at time zone $1))::int as dow,
      extract(hour from (now() at time zone $1))::int as hour
    `,
    [timezone]
  );

  if (Number(local.dow) !== 6 || Number(local.hour) < hourLocal) {
    return { ok: true, skipped: true, reason: "not_due", sent: 0 };
  }

  const members = await db.manyOrNone(
    `
    select m.id, m.full_name as "fullName"
    from members m
    where
      m.church_id is not null
      and lower(m.role) = 'member'
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type = 'CASH_REMINDER'
          and (n.created_at at time zone $1)::date = (now() at time zone $1)::date
      )
    `,
    [timezone]
  );

  let sent = 0;
  for (const member of members) {
    const name = firstName(member.fullName);
    await createNotification({
      memberId: member.id,
      type: "CASH_REMINDER",
      title: "Cash giving reminder",
      body: name
        ? `Hi ${name}, if you're giving cash tomorrow, remember to record it in Churpay.`
        : "If you're giving cash tomorrow, remember to record it in Churpay.",
      data: { timezone, kind: "cash_reminder" },
    });
    sent += 1;
  }

  return { ok: true, sent, hourLocal };
}

export async function runSaturdayCheckInApologyReminder({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.CHECKIN_APOLOGY_REMINDER_ENABLED, false);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };

  const hourLocal = Math.min(Math.max(parseIntEnv("CHECKIN_APOLOGY_REMINDER_HOUR_LOCAL", 20), 0), 23);

  const local = await db.one(
    `
    select
      extract(dow from (now() at time zone $1))::int as dow,
      extract(hour from (now() at time zone $1))::int as hour,
      ((now() at time zone $1)::date + interval '1 day')::date as "targetDate"
    `,
    [timezone]
  );

  if (Number(local.dow) !== 6 || Number(local.hour) < hourLocal) {
    return { ok: true, skipped: true, reason: "not_due", sent: 0 };
  }

  const members = await db.manyOrNone(
    `
    select distinct on (m.id)
      m.id,
      m.full_name as "fullName",
      s.id as "serviceId",
      s.service_name as "serviceName",
      s.service_date as "serviceDate"
    from members m
    join church_services s
      on s.church_id = m.church_id
     and s.published = true
     and coalesce(s.service_category, $3) = $3
     and s.service_date = $2::date
    left join church_checkins ci
      on ci.service_id = s.id
     and ci.member_pk = m.id
    left join church_apologies ap
      on ap.service_id = s.id
     and ap.member_pk = m.id
    where
      m.church_id is not null
      and lower(m.role) = 'member'
      and ci.id is null
      and ap.id is null
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type = 'CHECKIN_APOLOGY_REMINDER'
          and (n.created_at at time zone $1)::date = (now() at time zone $1)::date
      )
    order by m.id, coalesce(s.starts_at, s.created_at) asc
    `,
    [timezone, local.targetDate, CHURCH_SERVICE_MAIN_CATEGORY]
  );

  let sent = 0;
  for (const member of members) {
    const name = firstName(member.fullName);
    const serviceLabel = String(member.serviceName || "").trim() || "tomorrow's service";
    await createNotification({
      memberId: member.id,
      type: "CHECKIN_APOLOGY_REMINDER",
      title: "Check-in or apology reminder",
      body: name
        ? `Hi ${name}, please check in for ${serviceLabel} in Churpay or send an apology if you cannot attend.`
        : `Please check in for ${serviceLabel} in Churpay or send an apology if you cannot attend.`,
      data: {
        timezone,
        kind: "checkin_apology_reminder",
        serviceId: member.serviceId || null,
        serviceDate: member.serviceDate || null,
      },
    });
    sent += 1;
  }

  return { ok: true, sent, hourLocal, targetDate: local.targetDate };
}

export async function runNotificationJobs({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const results = { ok: true, timezone, jobs: {} };

  results.jobs.birthdays = await runBirthdayNotifications({ tz: timezone });
  results.jobs.cashReminder = await runSaturdayCashReminder({ tz: timezone });
  results.jobs.checkInApologyReminder = await runSaturdayCheckInApologyReminder({ tz: timezone });

  return results;
}

async function getNotificationForOutboxRow(row) {
  const payload = row?.payloadJson && typeof row.payloadJson === "object" ? row.payloadJson : {};
  const notificationId = String(payload.notificationId || "").trim();
  if (notificationId) {
    const notification = await db.oneOrNone(
      `
      select
        id,
        church_id as "churchId",
        member_id as "memberId",
        type,
        title,
        body,
        coalesce(data_json, data) as data,
        created_at as "createdAt",
        read_at as "readAt",
        push_sent_at as "pushSentAt"
      from notifications
      where id=$1
      limit 1
      `,
      [notificationId]
    );
    if (notification) return notification;
  }

  const memberId = String(row?.memberId || payload.memberId || "").trim();
  if (!memberId || !payload.title || !payload.body) return null;
  return {
    id: notificationId || row.id,
    churchId: row?.churchId || payload.churchId || null,
    memberId,
    type: String(payload.type || "GENERIC").trim().toUpperCase() || "GENERIC",
    title: truncate(payload.title, 120),
    body: truncate(payload.body, 500),
    data: payload.data || null,
    createdAt: row?.createdAt || null,
    readAt: null,
    pushSentAt: null,
  };
}

async function recordDeliveryEvent({
  outboxId,
  churchId = null,
  memberId = null,
  channel,
  attemptCount = 0,
  eventType,
  status,
  provider = null,
  providerMessageId = null,
  error = null,
  payload = {},
}) {
  if (!outboxId) return;
  try {
    await db.none(
      `
      insert into notification_delivery_events (
        outbox_id,
        church_id,
        member_id,
        channel,
        attempt_count,
        event_type,
        status,
        provider,
        provider_message_id,
        error,
        payload_json,
        created_at
      )
      values (
        $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,now()
      )
      `,
      [
        outboxId,
        churchId,
        memberId,
        channel,
        Math.max(0, Number(attemptCount || 0)),
        truncate(eventType, 80),
        status,
        provider,
        providerMessageId,
        truncate(error, 1000),
        JSON.stringify(payload || {}),
      ]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return;
    throw err;
  }
}

export async function runNotificationOutboxBatch() {
  const maxRetries = Math.max(1, Math.trunc(parseIntEnv("NOTIFICATION_OUTBOX_MAX_RETRIES", 3)));
  const batchSize = Math.max(1, Math.trunc(parseIntEnv("NOTIFICATION_OUTBOX_BATCH_SIZE", 50)));
  const retryBaseMs = Math.max(1000, Math.trunc(parseIntEnv("NOTIFICATION_OUTBOX_RETRY_BASE_MS", 15000)));
  const channels = ["IN_APP", "WHATSAPP"];

  let rows = [];
  try {
    rows = await db.manyOrNone(
      `
      with picked as (
        select id
        from notification_outbox
        where
          channel = any($2::text[])
          and status in ('PENDING', 'RETRY')
          and coalesce(next_attempt_at, created_at) <= now()
        order by created_at asc
        limit $1
        for update skip locked
      )
      update notification_outbox o
      set
        status='RETRY',
        attempt_count=o.attempt_count + 1,
        last_attempted_at=now(),
        updated_at=now()
      from picked
      where o.id = picked.id
      returning
        o.id,
        o.church_id as "churchId",
        o.member_id as "memberId",
        o.channel,
        o.to_phone as "toPhone",
        o.template_key as "templateKey",
        o.payload_json as "payloadJson",
        o.attempt_count as "attemptCount",
        o.created_at as "createdAt"
      `,
      [batchSize, channels]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return { ok: true, skipped: true, reason: "outbox_table_missing", processed: 0 };
    }
    throw err;
  }

  if (!rows.length) return { ok: true, processed: 0, sent: 0, failed: 0, retried: 0 };

  let sent = 0;
  let failed = 0;
  let retried = 0;

  for (const row of rows) {
    const payload = row?.payloadJson && typeof row.payloadJson === "object" ? row.payloadJson : {};
    const attemptCount = Number(row?.attemptCount || 0);
    const channel = normalizeUpper(row?.channel, "IN_APP");
    let provider = null;
    let providerMessageId = null;
    let successEventType = `${channel}_SENT`;
    let successStatus = "SENT";
    let successPayload = payload;

    try {
      if (channel === "IN_APP") {
        const shouldSendPush = payload.sendPush !== false;
        providerMessageId = `inapp:${payload.notificationId || row.id}`;
        if (shouldSendPush) {
          const notification = await getNotificationForOutboxRow(row);
          if (!notification) {
            const missingNotificationErr = new Error("in-app outbox payload is missing notification context");
            missingNotificationErr.statusCode = 400;
            throw missingNotificationErr;
          }
          const pushOutcome = await sendPushForNotification(notification);
          provider = String(pushOutcome?.provider || "expo")
            .trim()
            .toLowerCase();
          successPayload = {
            ...payload,
            push: {
              sent: Number(pushOutcome?.sent || 0),
              attempted: Number(pushOutcome?.attempted || 0),
              accepted: Number(pushOutcome?.accepted || 0),
              ticketFailed: Number(pushOutcome?.ticketFailed || 0),
              receiptFailed: Number(pushOutcome?.receiptFailed || 0),
              pendingReceipts: Number(pushOutcome?.pendingReceipts || 0),
              failed: Number(pushOutcome?.failed || 0),
              invalid: Number(pushOutcome?.invalid || 0),
              staleRevoked: Number(pushOutcome?.staleRevoked || 0),
              reason: pushOutcome?.reason || null,
              receiptFailures: Array.isArray(pushOutcome?.receiptFailures)
                ? pushOutcome.receiptFailures.slice(0, 5)
                : [],
              receiptTransportFailures: Array.isArray(pushOutcome?.receiptTransportFailures)
                ? pushOutcome.receiptTransportFailures.slice(0, 5)
                : [],
              transportFailures: Array.isArray(pushOutcome?.transportFailures)
                ? pushOutcome.transportFailures.slice(0, 5)
                : [],
            },
          };
          if (pushOutcome?.skipped) {
            successStatus = "SKIPPED";
            successEventType = "IN_APP_PUSH_SKIPPED";
          } else {
            const deliveredCount = Number(pushOutcome?.sent || 0);
            const deliveryFailed = pushOutcome?.ok === false || deliveredCount <= 0;
            if (deliveryFailed) {
              const firstReceiptFailure = Array.isArray(pushOutcome?.receiptFailures)
                ? pushOutcome.receiptFailures.find((entry) => entry?.message || entry?.error)
                : null;
              const firstTransportFailure = Array.isArray(pushOutcome?.transportFailures)
                ? pushOutcome.transportFailures.find((entry) => entry?.message)
                : null;
              const firstReceiptTransportFailure = Array.isArray(pushOutcome?.receiptTransportFailures)
                ? pushOutcome.receiptTransportFailures.find((entry) => entry?.message)
                : null;
              const failureReason = String(
                pushOutcome?.reason ||
                  firstReceiptFailure?.message ||
                  firstReceiptFailure?.error ||
                  firstReceiptTransportFailure?.message ||
                  firstTransportFailure?.message ||
                  "in-app push delivery failed"
              );
              const pushErr = new Error(failureReason);
              pushErr.statusCode = pushOutcome?.retryable ? 503 : 422;
              throw pushErr;
            }
            successEventType = pushOutcome?.partialFailure ? "IN_APP_PUSH_PARTIAL" : "IN_APP_PUSH_SENT";
          }
        } else {
          provider = "in_app";
          successEventType = "IN_APP_STORED";
        }
      } else if (channel === "WHATSAPP") {
        const waPayload = payload?.whatsapp && typeof payload.whatsapp === "object" ? payload.whatsapp : {};
        const toPhone = String(row?.toPhone || waPayload?.toPhone || payload?.toPhone || "").trim();
        if (!toPhone) {
          const missingPhoneErr = new Error("whatsapp destination phone is missing");
          missingPhoneErr.statusCode = 400;
          throw missingPhoneErr;
        }

        const templateKey =
          String(row?.templateKey || waPayload?.templateKey || payload?.templateKey || "GENERIC_NOTIFICATION").trim() ||
          "GENERIC_NOTIFICATION";
        const whatsappTemplate =
          waPayload?.template && typeof waPayload.template === "object"
            ? waPayload.template
            : {
                templateKey,
                providerTemplateName: templateKey,
                locale: "en_ZA",
              };
        const whatsappSettings = {
          provider: normalizeUpper(waPayload?.settings?.provider || waPayload?.provider || "LOG", "LOG"),
          senderName: waPayload?.settings?.senderName || waPayload?.senderName || null,
          fallbackToInApp: waPayload?.fallbackToInApp !== false,
        };

        const deliveryResult = await sendWhatsAppMessage({
          churchId: row?.churchId || payload?.churchId || null,
          memberId: row?.memberId || payload?.memberId || null,
          toPhone,
          templateKey,
          template: whatsappTemplate,
          settings: whatsappSettings,
          payload,
        });

        provider = String(deliveryResult?.provider || whatsappSettings.provider || "whatsapp")
          .trim()
          .toLowerCase();
        providerMessageId =
          String(deliveryResult?.providerMessageId || "").trim() || `whatsapp:${payload.notificationId || row.id}`;
        successEventType = "WHATSAPP_SENT";
      } else {
        const unsupportedChannelErr = new Error(`unsupported notification outbox channel: ${channel}`);
        unsupportedChannelErr.statusCode = 400;
        throw unsupportedChannelErr;
      }

      await db.none(
        `
        update notification_outbox
        set
          status='SENT',
          provider_message_id=coalesce(provider_message_id, $2),
          last_error=null,
          next_attempt_at=now(),
          updated_at=now()
        where id=$1
        `,
        [row.id, providerMessageId]
      );

      await recordDeliveryEvent({
        outboxId: row.id,
        churchId: row?.churchId || null,
        memberId: row?.memberId || null,
        channel,
        attemptCount,
        eventType: successEventType,
        status: successStatus,
        provider,
        providerMessageId,
        payload: successPayload,
      });

      sent += 1;
    } catch (err) {
      const statusCode = Number(err?.statusCode || err?.status || 0);
      const terminalClientError = Number.isFinite(statusCode) && statusCode >= 400 && statusCode < 500;
      const nextStatus = terminalClientError || attemptCount >= maxRetries ? "FAILED" : "RETRY";
      const delayMs = retryBaseMs * Math.max(1, attemptCount);
      const errorMessage = truncate(err?.message || err, 1000);
      await db.none(
        `
        update notification_outbox
        set
          status=$2,
          last_error=$3,
          next_attempt_at=case
            when $2='RETRY' then now() + ($4::int * interval '1 millisecond')
            else now()
          end,
          updated_at=now()
        where id=$1
        `,
        [row.id, nextStatus, errorMessage, delayMs]
      );

      await recordDeliveryEvent({
        outboxId: row.id,
        churchId: row?.churchId || null,
        memberId: row?.memberId || null,
        channel,
        attemptCount,
        eventType: `${channel}_DELIVERY_FAILED`,
        status: nextStatus,
        provider,
        providerMessageId,
        error: errorMessage,
        payload,
      });

      const fallbackToInApp =
        channel === "WHATSAPP" &&
        (payload?.whatsapp?.fallbackToInApp !== false || payload?.whatsapp?.settings?.fallbackToInApp !== false);
      if (fallbackToInApp) {
        await recordDeliveryEvent({
          outboxId: row.id,
          churchId: row?.churchId || null,
          memberId: row?.memberId || null,
          channel,
          attemptCount,
          eventType: "WHATSAPP_FALLBACK_IN_APP",
          status: "FALLBACK",
          provider,
          providerMessageId,
          error: errorMessage,
          payload: {
            reason: "whatsapp_failed_non_blocking",
          },
        });
      }

      console.error("[notification-outbox] delivery failed", {
        outboxId: row?.id || null,
        channel,
        status: nextStatus,
        attemptCount,
        error: errorMessage,
      });
      if (nextStatus === "FAILED") failed += 1;
      else retried += 1;
    }
  }

  return {
    ok: true,
    processed: rows.length,
    sent,
    failed,
    retried,
  };
}

export async function runNotificationOutboxJobs() {
  const enabled = parseBool(process.env.NOTIFICATION_OUTBOX_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, reason: "disabled", processed: 0 };

  const maxBatches = Math.max(1, Math.trunc(parseIntEnv("NOTIFICATION_OUTBOX_MAX_BATCHES_PER_TICK", 3)));
  let processed = 0;
  let sent = 0;
  let failed = 0;
  let retried = 0;

  for (let i = 0; i < maxBatches; i += 1) {
    const result = await runNotificationOutboxBatch();
    if (result?.skipped) {
      return result;
    }
    processed += Number(result?.processed || 0);
    sent += Number(result?.sent || 0);
    failed += Number(result?.failed || 0);
    retried += Number(result?.retried || 0);
    if (!result?.processed) break;
  }

  return { ok: true, processed, sent, failed, retried };
}
