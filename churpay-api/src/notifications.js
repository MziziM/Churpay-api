import { db } from "./db.js";
import { mayUseMessagingCredits } from "./messaging-cap.js";
import { isExpoPushToken, sendExpoPushMessages } from "./push.js";
import { isHmsPushToken, sendHmsPushMessages } from "./push-hms.js";
import { resolveWhatsAppDeliveryContext } from "./whatsapp-delivery.js";
import { departureStopsMessage, openDepartureFor } from "./member-departures-rules.js";

const ANDROID_PUSH_CHANNEL_ID = String(process.env.PUSH_ANDROID_CHANNEL_ID || "default").trim() || "default";

function parseIntEnv(name, fallback) {
  const value = Number(process.env[name]);
  if (!Number.isFinite(value)) return fallback;
  return Math.trunc(value);
}

function truncate(str, max) {
  const s = String(str || "");
  return s.length > max ? s.slice(0, max) : s;
}

function dedupeStringArray(values = []) {
  const seen = new Set();
  const out = [];
  for (const value of values) {
    const token = String(value || "").trim();
    if (!token || seen.has(token)) continue;
    seen.add(token);
    out.push(token);
  }
  return out;
}

function resolvePushTokenStaleCutoffDate() {
  // Push tokens do not expire because a member has not opened the app; Expo/FCM/APNs tell us when a device is
  // gone (DeviceNotRegistered) and that revokes the token. So only drop tokens after a full year unseen.
  const staleDays = Math.min(Math.max(parseIntEnv("PUSH_TOKEN_STALE_DAYS", 365), 1), 730);
  const cutoff = new Date();
  cutoff.setUTCDate(cutoff.getUTCDate() - staleDays);
  return cutoff;
}

async function getActivePushTokensForMember(memberId) {
  return db.manyOrNone(
    `
    select
      token,
      platform,
      device_id as "deviceId",
      last_seen_at as "lastSeenAt"
    from push_tokens
    where member_id=$1 and revoked_at is null
    order by last_seen_at desc
    `,
    [memberId]
  );
}

function notificationReturningSql() {
  return `
    returning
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
  `;
}

async function resolveChurchIdForMember(memberId, conn = db) {
  if (!memberId) return null;
  const row = await conn.oneOrNone(`select church_id as "churchId" from members where id=$1 limit 1`, [memberId]);
  return row?.churchId || null;
}

async function insertNotification(conn, { churchId, memberId, type, title, body, data }) {
  try {
    return await conn.one(
      `
      insert into notifications (church_id, member_id, type, title, body, data_json, data, created_at)
      values ($1,$2,$3,$4,$5,$6,$6,now())
      ${notificationReturningSql()}
      `,
      [churchId, memberId, type, title, body, data]
    );
  } catch (err) {
    if (err?.code !== "42703") throw err;
    return conn.one(
      `
      insert into notifications (member_id, type, title, body, data, created_at)
      values ($1,$2,$3,$4,$5,now())
      returning
        id,
        null::uuid as "churchId",
        member_id as "memberId",
        type,
        title,
        body,
        data,
        created_at as "createdAt",
        read_at as "readAt",
        push_sent_at as "pushSentAt"
      `,
      [memberId, type, title, body, data]
    );
  }
}

function serializePayload(payload) {
  try {
    return JSON.stringify(payload || {});
  } catch {
    return "{}";
  }
}

async function insertOutboxRow(conn, { churchId, memberId, toPhone = null, channel, templateKey = null, payload, status }) {
  if (!churchId) return null;
  try {
    return await conn.oneOrNone(
      `
      insert into notification_outbox (
        church_id,
        member_id,
        to_phone,
        channel,
        template_key,
        payload_json,
        status,
        next_attempt_at,
        created_at,
        updated_at
      )
      values (
        $1,
        $2,
        $3,
        $4,
        $5,
        $6::jsonb,
        $7,
        now(),
        now(),
        now()
      )
      returning id
      `,
      [churchId, memberId, toPhone, channel, templateKey, serializePayload(payload), status]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return null;
    throw err;
  }
}

async function enqueueOutbox(conn, { churchId, memberId, notification, payload, sendPush, sendWhatsApp, whatsappContext = null }) {
  if (!churchId || !notification?.id) return null;
  const outbox = {
    inApp: null,
    whatsapp: null,
  };

  outbox.inApp = await insertOutboxRow(conn, {
    churchId,
    memberId,
    channel: "IN_APP",
    payload,
    status: sendPush === true ? "PENDING" : "SENT",
  });

  if (sendWhatsApp !== true) return outbox;

  if (!whatsappContext?.deliverable) return outbox;
  // this month's WhatsApp messages are used up: the in-app notification above still reaches the member
  try {
    if (!(await mayUseMessagingCredits(churchId, whatsappContext.templateKey, conn))) return outbox;
  } catch (err) {
    console.error("[notifications] messaging cap check failed", err?.message || err);
  }

  // Founder 2026-11-23: Thabiso got "Hi Sipho, Grace Church received your gift of 10" after his R10 cash gift was
  // confirmed. The WhatsApp copy was queued with the notification's own data (the amount as a bare number, no name, no
  // church), not the values worked out for the template (resolveWhatsAppDeliveryContext: first name, church name,
  // amount as "R10.00"). With the name and church missing, WhatsApp showed the template's sample words in their place.
  const whatsappPayload = {
    ...payload,
    data: whatsappContext?.payload?.data && typeof whatsappContext.payload.data === "object" ? whatsappContext.payload.data : payload.data,
    channel: "WHATSAPP",
    whatsapp: {
      templateKey: whatsappContext.templateKey,
      toPhone: whatsappContext.toPhone,
      fallbackToInApp: whatsappContext?.settings?.fallbackToInApp !== false,
      settings: {
        provider: whatsappContext?.settings?.provider || "LOG",
        senderName: whatsappContext?.settings?.senderName || null,
      },
      template: {
        id: whatsappContext?.template?.id || null,
        templateKey: whatsappContext?.template?.templateKey || whatsappContext.templateKey,
        providerTemplateName: whatsappContext?.template?.providerTemplateName || null,
        locale: whatsappContext?.template?.locale || "en_ZA",
      },
    },
  };

  outbox.whatsapp = await insertOutboxRow(conn, {
    churchId,
    memberId,
    toPhone: whatsappContext.toPhone,
    channel: "WHATSAPP",
    templateKey: whatsappContext.templateKey,
    payload: whatsappPayload,
    status: "PENDING",
  });

  return outbox;
}

export async function sendInAppNotification(churchId, memberId, title, body, data = null, options = {}) {
  const cleanMemberId = String(memberId || "").trim();
  if (!cleanMemberId) throw new Error("memberId is required");

  const cleanType = String(options?.type || "GENERIC").trim().toUpperCase() || "GENERIC";
  const cleanTitle = truncate(title, 120);
  const cleanBody = truncate(body, 500);
  let sendPush = options?.sendPush !== false;
  let sendWhatsApp = options?.sendWhatsApp !== false;

  // Looked up before the transaction opens. Inside it, these reads took a second pool connection while the
  // transaction held the first; the workers have two, so two notifications at once each waited for the other's
  // until both timed out ("whatsapp context resolve failed", Sunday mornings, 2026-09-27 and 2026-10-04).
  const resolvedChurchId = String(churchId || "").trim() || (await resolveChurchIdForMember(cleanMemberId));

  // Deceased and left church (founder 2026-12-03): the one place every app notification passes. A person their church
  // marked as deceased gets no push and no WhatsApp from it; one who left gets only what they asked for themselves
  // (a receipt, a ticket, their child's check-in). The note still lands in the app's list, so no caller breaks; the
  // senders that choose people already leave them out (notDepartedSql), this is the net under them.
  if ((sendPush || sendWhatsApp) && resolvedChurchId) {
    const departure = await openDepartureFor(db, resolvedChurchId, cleanMemberId).catch(() => null);
    if (departureStopsMessage(departure, { type: cleanType })) {
      sendPush = false;
      sendWhatsApp = false;
    }
  }
  let whatsappContext = null;
  if (sendWhatsApp && resolvedChurchId) {
    try {
      whatsappContext = await resolveWhatsAppDeliveryContext({
        churchId: resolvedChurchId,
        memberId: cleanMemberId,
        payload: { churchId: resolvedChurchId, memberId: cleanMemberId, type: cleanType, title: cleanTitle, body: cleanBody, data: data || null, sendPush },
      });
    } catch (err) {
      console.error("[notifications] whatsapp context resolve failed", err?.message || err);
    }
  }

  const notification = await db.tx(async (t) => {
    const row = await insertNotification(t, {
      churchId: resolvedChurchId || null,
      memberId: cleanMemberId,
      type: cleanType,
      title: cleanTitle,
      body: cleanBody,
      data,
    });

    const payload = {
      notificationId: row.id,
      churchId: row.churchId || resolvedChurchId || null,
      memberId: row.memberId,
      type: row.type,
      title: row.title,
      body: row.body,
      data: row.data || null,
      sendPush,
    };
    await enqueueOutbox(t, {
      churchId: row.churchId || resolvedChurchId || null,
      memberId: row.memberId,
      notification: row,
      payload,
      sendPush,
      sendWhatsApp,
      whatsappContext,
    });
    return row;
  });

  if (!sendPush) return notification;

  return notification;
}

export async function createNotification({
  churchId = null,
  memberId,
  type,
  title,
  body,
  data = null,
  sendPush = true,
  sendWhatsApp = true,
}) {
  try {
    return await sendInAppNotification(churchId, memberId, title, body, data, { type, sendPush, sendWhatsApp });
  } catch (err) {
    if (err?.code !== "42P01" && err?.code !== "42703") throw err;

    const fallback = await db.one(
      `
      insert into notifications (member_id, type, title, body, data, created_at)
      values ($1,$2,$3,$4,$5,now())
      returning
        id,
        null::uuid as "churchId",
        member_id as "memberId",
        type,
        title,
        body,
        data,
        created_at as "createdAt",
        read_at as "readAt",
        push_sent_at as "pushSentAt"
      `,
      [memberId, String(type || "GENERIC"), truncate(title, 120), truncate(body, 500), data]
    );

    if (sendPush) {
      try {
        await sendPushForNotification(fallback);
      } catch (pushErr) {
        console.error("[notifications] fallback push failed", pushErr?.message || pushErr);
      }
    }

    return fallback;
  }
}

// Every phone the member has: Expo (Google and Apple) and, on Huawei phones without Google, Huawei Push Kit (2026-11-06).
/** A notification's picture goes on the push only as a plain https address of a sensible length. */
export function pushImageUrl(value) {
  const url = String(value || "").trim();
  return /^https:\/\/[^\s"'<>]{4,600}$/.test(url) ? url : null;
}

export async function sendPushForNotification(notification) {
  const expo = await sendExpoPushForNotification(notification);
  let hms = null;
  try { hms = await sendHmsPushForNotification(notification); } catch (err) { console.error("[push-hms] send failed", err?.message || err); }
  if (!hms) return expo;
  if (expo.skipped) return hms;
  const sent = expo.sent + hms.sent, failed = expo.failed + hms.failed;
  return { ...expo, provider: "expo+hms", sent, failed, attempted: expo.attempted + hms.attempted, invalid: expo.invalid + hms.invalid,
    ok: sent > 0 || failed === 0, retryable: expo.retryable || hms.retryable, skipped: false, partialFailure: sent > 0 && failed > 0, reason: sent > 0 ? null : expo.reason || hms.reason };
}

async function sendHmsPushForNotification(notification) {
  if (!notification?.memberId) return null;
  const rows = await db.manyOrNone("select token from push_tokens where member_id=$1 and revoked_at is null", [notification.memberId]).catch(() => []);
  const tokens = rows.map((r) => String(r.token || "")).filter(isHmsPushToken);
  if (!tokens.length) return null;
  const data = { notificationId: notification.id, type: notification.type, ...(notification.data || {}) };
  const r = await sendHmsPushMessages({ tokens, title: notification.title, body: notification.body, data, image: pushImageUrl(data.imageUrl) });
  if (r.invalidTokens.length) await db.none("update push_tokens set revoked_at=now() where token = any($1::text[])", [r.invalidTokens]);
  if (r.sent > 0) await db.none("update notifications set push_sent_at=coalesce(push_sent_at, now()) where id=$1", [notification.id]);
  return { ok: r.sent > 0 || r.failed === 0, provider: "hms", sent: r.sent, attempted: tokens.length, invalid: r.invalidTokens.length, staleRevoked: 0,
    failed: r.failed, retryable: r.retryable, skipped: r.sent === 0 && r.failed === 0, reason: r.reason, partialFailure: r.sent > 0 && r.failed > 0, transportFailures: [] };
}

async function sendExpoPushForNotification(notification) {
  const memberId = notification?.memberId;
  if (!memberId) return { ok: false, error: "memberId missing" };

  let tokenRows = [];
  try {
    tokenRows = await getActivePushTokensForMember(memberId);
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return {
        ok: true,
        provider: "expo",
        sent: 0,
        attempted: 0,
        invalid: 0,
        staleRevoked: 0,
        failed: 0,
        retryable: false,
        skipped: true,
        reason: "PUSH_TOKENS_UNAVAILABLE",
        partialFailure: false,
        transportFailures: [],
      };
    }
    throw err;
  }
  const expoTokenRows = tokenRows
    .map((row) => ({
      platform: String(row?.platform || "")
        .trim()
        .toLowerCase(),
      token: String(row?.token || "").trim(),
      lastSeenAt: row?.lastSeenAt || null,
    }))
    .filter((row) => row.token && isExpoPushToken(row.token));

  if (expoTokenRows.length === 0) {
    return {
      ok: true,
      provider: "expo",
      sent: 0,
      attempted: 0,
      invalid: 0,
      staleRevoked: 0,
      failed: 0,
      retryable: false,
      skipped: true,
      reason: "NO_ACTIVE_EXPO_TOKENS",
      partialFailure: false,
      transportFailures: [],
    };
  }

  const staleCutoff = resolvePushTokenStaleCutoffDate();
  const staleTokens = expoTokenRows
    .filter((row) => {
      if (!row.lastSeenAt) return false;
      const seenAt = new Date(String(row.lastSeenAt));
      return !Number.isNaN(seenAt.getTime()) && seenAt < staleCutoff;
    })
    .map((row) => row.token);
  if (staleTokens.length) {
    await db.none("update push_tokens set revoked_at=now() where token = any($1::text[])", [dedupeStringArray(staleTokens)]);
  }

  const staleSet = new Set(staleTokens);
  const deliverableExpoRows = expoTokenRows.filter((row) => row.token && !staleSet.has(row.token));
  if (deliverableExpoRows.length === 0) {
    return {
      ok: true,
      provider: "expo",
      sent: 0,
      attempted: 0,
      invalid: 0,
      staleRevoked: staleTokens.length,
      failed: 0,
      retryable: false,
      skipped: true,
      reason: "ONLY_STALE_EXPO_TOKENS",
      partialFailure: false,
      transportFailures: [],
    };
  }

  const payloadData = {
    notificationId: notification.id,
    type: notification.type,
    ...(notification.data || {}),
  };
  const categoryIdentifier = String(payloadData.categoryIdentifier || payloadData.categoryId || "").trim();
  const pushImage = pushImageUrl(payloadData.imageUrl);

  const messages = deliverableExpoRows.map((row) => {
    const message = {
      to: row.token,
      sound: "default",
      priority: "high",
      title: notification.title,
      body: notification.body,
      data: payloadData,
    };
    if (row.platform === "android") {
      message.channelId = ANDROID_PUSH_CHANNEL_ID;
    }
    if (categoryIdentifier) {
      message.categoryId = categoryIdentifier;
    }
    // A poster on the notification itself (founder 2026-11-26). Android shows it as it is; an iPhone shows it only
    // once the app is built with a notification service extension, and until then simply shows the words.
    if (pushImage) {
      message.richContent = { image: pushImage };
      // an iPhone hands the notification to the app's service extension, which fetches the picture, only when asked to
      if (row.platform !== "android") message.mutableContent = true;
    }
    return message;
  });

  const result = await sendExpoPushMessages(messages);
  const invalidTokens = dedupeStringArray(Array.isArray(result?.invalidTokens) ? result.invalidTokens : []);
  const transportFailures = Array.isArray(result?.transportFailures) ? result.transportFailures : [];
  const receiptFailures = Array.isArray(result?.receiptFailures) ? result.receiptFailures : [];
  const receiptTransportFailures = Array.isArray(result?.receiptTransportFailures)
    ? result.receiptTransportFailures
    : [];
  const sent = Math.max(Number(result?.deliveredCount || 0), 0);
  const accepted = Math.max(Number(result?.acceptedCount || 0), 0);
  const ticketFailed = Math.max(Number(result?.ticketFailedCount || 0), 0);
  const receiptFailed = Math.max(Number(result?.receiptFailedCount || 0), 0);
  const pendingReceipts = Math.max(Number(result?.pendingReceiptCount || 0), 0);
  const failed = Math.max(Number(result?.failedCount || 0), 0);
  const retryable = result?.retryable === true;
  // Every failure was a phone that no longer has the app (DeviceNotRegistered): its token is revoked below and
  // there is nothing to retry, so this is a skip, not a failed delivery (owner Alerts, 2026-10-30).
  const onlyGoneDevices =
    sent <= 0 && failed > 0 && invalidTokens.length >= failed && !retryable &&
    transportFailures.length === 0 && receiptTransportFailures.length === 0;
  const skipped = (sent <= 0 && failed <= 0) || onlyGoneDevices;
  const partialFailure = sent > 0 && failed > 0;
  const ok = sent > 0 || failed === 0 || onlyGoneDevices;
  const reason = onlyGoneDevices
    ? "DEVICE_NOT_REGISTERED"
    : skipped
      ? String(result?.reason || "NO_DELIVERABLE_PUSH_TOKENS")
      : null;

  if (invalidTokens.length) {
    await db.none("update push_tokens set revoked_at=now() where token = any($1::text[])", [invalidTokens]);
  }

  if (sent > 0) {
    await db.none("update notifications set push_sent_at=coalesce(push_sent_at, now()) where id=$1", [notification.id]);
  }

  return {
    ok,
    provider: String(result?.provider || "expo").trim().toLowerCase() || "expo",
    sent,
    attempted: deliverableExpoRows.length,
    accepted,
    ticketFailed,
    receiptFailed,
    pendingReceipts,
    invalid: invalidTokens.length,
    staleRevoked: staleTokens.length,
    failed,
    retryable,
    skipped,
    reason,
    partialFailure,
    transportFailures,
    receiptFailures,
    receiptTransportFailures,
  };
}
