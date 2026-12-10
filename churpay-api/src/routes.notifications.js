import { HMS_PREFIX, isRawHmsToken } from "./push-hms.js";
import express from "express";
import { db } from "./db.js";
import { requireAuth } from "./auth.js";
import { createNotification } from "./notifications.js";
import { runNotificationOutboxJobs } from "./notification-jobs.js";

const router = express.Router();
const UUID_REGEX = /^[0-9a-fA-F-]{36}$/;
const EXPO_PUSH_TOKEN_REGEX = /^(ExponentPushToken|ExpoPushToken)\[[^\]]+\]$/;
const PUSH_TOKEN_PLATFORM_ALLOWLIST = new Set(["ios", "android", "web"]);

function parseBooleanInput(value) {
  if (typeof value === "boolean") return value;
  if (typeof value === "number") {
    if (value === 1) return true;
    if (value === 0) return false;
    return null;
  }
  if (typeof value === "string") {
    const token = value.trim().toLowerCase();
    if (!token) return null;
    if (["1", "true", "yes", "on"].includes(token)) return true;
    if (["0", "false", "no", "off"].includes(token)) return false;
  }
  return null;
}

function resolveAuthContext(req) {
  const memberId = String(req.user?.id || "").trim();
  const churchId = String(req.user?.church_id || "").trim();
  return {
    memberId,
    churchId,
    valid: UUID_REGEX.test(memberId) && UUID_REGEX.test(churchId),
  };
}

function normalizePushPlatform(value) {
  const token = String(value || "")
    .trim()
    .toLowerCase();
  if (!token) return null;
  return PUSH_TOKEN_PLATFORM_ALLOWLIST.has(token) ? token : null;
}

function maskPushToken(token) {
  const raw = String(token || "").trim();
  if (!raw) return null;
  if (raw.length <= 20) return raw;
  return `${raw.slice(0, 12)}...${raw.slice(-8)}`;
}

// The app's store version ("1.0.9") and the over-the-air update it runs (2026-12-10, Growth › App versions).
// Anything odd is dropped rather than refused: an older app sends none of it and still registers.
export function pushTokenAppVersion(body = {}) {
  const version = typeof body.appVersion === "string" && /^\d+(\.\d+){0,3}$/.test(body.appVersion.trim()) ? body.appVersion.trim() : null;
  const updateId = version && typeof body.appUpdateId === "string" && /^[A-Za-z0-9-]{1,64}$/.test(body.appUpdateId.trim()) ? body.appUpdateId.trim() : null;
  const at = version && body.appUpdateAt ? new Date(body.appUpdateAt) : null;
  const updateAt = at && !Number.isNaN(at.getTime()) && at.getTime() <= Date.now() + 864e5 ? at.toISOString() : null;
  return { version, updateId, updateAt };
}

router.post("/push-tokens/register", requireAuth, async (req, res) => {
  try {
    let token = typeof req.body?.token === "string" ? req.body.token.trim() : "";
    const platform = normalizePushPlatform(req.body?.platform);
    const deviceId = typeof req.body?.deviceId === "string" ? req.body.deviceId.trim() : null;

    if (!token) return res.status(400).json({ error: "token is required" });
    if (token.length > 512) return res.status(400).json({ error: "token is too long" });
    // a Huawei phone without Google services sends its Huawei Push Kit token (2026-11-06), kept as "HMS:<token>"
    const hms = String(req.body?.provider || "").toLowerCase() === "hms";
    if (hms ? !isRawHmsToken(token) : !EXPO_PUSH_TOKEN_REGEX.test(token)) {
      return res.status(400).json({ error: hms ? "token format is invalid. Expected a Huawei Push Kit token." : "token format is invalid. Expected Expo push token format." });
    }
    if (hms) token = `${HMS_PREFIX}${token}`;
    if (req.body?.platform && !platform) {
      return res.status(400).json({ error: "platform must be ios, android, or web." });
    }
    if (deviceId && deviceId.length > 255) {
      return res.status(400).json({ error: "deviceId is too long" });
    }

    const app = pushTokenAppVersion(req.body);
    const stats = await db.tx(async (t) => {
      await t.none(
        `
        insert into push_tokens (member_id, token, platform, device_id, created_at, last_seen_at, revoked_at, app_version, app_update_id, app_update_at)
        values ($1,$2,$3,$4,now(),now(),null,$5,$6,$7)
        on conflict (token) do update set
          member_id = excluded.member_id,
          platform = coalesce(excluded.platform, push_tokens.platform),
          device_id = coalesce(excluded.device_id, push_tokens.device_id),
          last_seen_at = now(),
          revoked_at = null,
          app_version = coalesce(excluded.app_version, push_tokens.app_version),
          app_update_id = case when excluded.app_version is not null then excluded.app_update_id else push_tokens.app_update_id end,
          app_update_at = case when excluded.app_version is not null then excluded.app_update_at else push_tokens.app_update_at end
        `,
        [req.user.id, token, platform, deviceId, app.version, app.updateId, app.updateAt]
      );

      if (deviceId) {
        await t.none(
          `
          update push_tokens
          set revoked_at = now()
          where member_id = $1
            and revoked_at is null
            and device_id = $2
            and token <> $3
          `,
          [req.user.id, deviceId, token]
        );
      }

      return t.one(
        `
        select
          count(*)::int as "activeTokenCount",
          max(last_seen_at) as "lastSeenAt"
        from push_tokens
        where member_id = $1
          and revoked_at is null
        `,
        [req.user.id]
      );
    });

    res.json({
      ok: true,
      token: {
        masked: maskPushToken(token),
        platform,
        deviceId: deviceId || null,
      },
      activeTokenCount: Number(stats?.activeTokenCount || 0),
      lastSeenAt: stats?.lastSeenAt || null,
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.status(404).json({ error: "Push tokens not enabled" });
    console.error("[push-tokens] register error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/push-tokens/unregister", requireAuth, async (req, res) => {
  try {
    let token = typeof req.body?.token === "string" ? req.body.token.trim() : "";
    if (token && String(req.body?.provider || "").toLowerCase() === "hms" && !token.startsWith(HMS_PREFIX)) token = `${HMS_PREFIX}${token}`;
    const deviceId = typeof req.body?.deviceId === "string" ? req.body.deviceId.trim() : "";
    if (!token && !deviceId) return res.status(400).json({ error: "token or deviceId is required" });

    const result = await db.result(
      `
      update push_tokens
      set revoked_at=now()
      where member_id=$1
        and revoked_at is null
        and (
          ($2::text is not null and token=$2::text)
          or ($3::text is not null and device_id=$3::text)
        )
      `,
      [req.user.id, token || null, deviceId || null]
    );

    res.json({ ok: true, revokedCount: Number(result?.rowCount || 0) });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.status(404).json({ error: "Push tokens not enabled" });
    console.error("[push-tokens] unregister error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/push-tokens/me", requireAuth, async (req, res) => {
  try {
    const rows = await db.manyOrNone(
      `
      select
        token,
        platform,
        device_id as "deviceId",
        last_seen_at as "lastSeenAt",
        created_at as "createdAt"
      from push_tokens
      where member_id = $1
        and revoked_at is null
      order by last_seen_at desc
      limit 25
      `,
      [req.user.id]
    );

    return res.json({
      ok: true,
      tokens: rows.map((row) => ({
        tokenMasked: maskPushToken(row?.token),
        platform: row?.platform || null,
        deviceId: row?.deviceId || null,
        lastSeenAt: row?.lastSeenAt || null,
        createdAt: row?.createdAt || null,
      })),
      meta: {
        activeTokenCount: rows.length,
      },
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.status(404).json({ error: "Push tokens not enabled" });
    console.error("[push-tokens] me error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/notifications/unread-count", requireAuth, async (req, res) => {
  try {
    const row = await db.one(
      `
      select count(*)::int as count
      from notifications
      where member_id=$1 and read_at is null
      `,
      [req.user.id]
    );
    res.json({ count: Number(row.count || 0) });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.status(404).json({ error: "Notifications not enabled" });
    console.error("[notifications] unread-count error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/notifications", requireAuth, async (req, res) => {
  try {
    const limit = Math.min(Math.max(Number(req.query.limit || 50), 1), 200);
    const offset = Math.max(Number(req.query.offset || 0), 0);
    const unreadOnly = ["1", "true", "yes", "on"].includes(String(req.query.unread || "").toLowerCase());

    const where = ["member_id=$1"];
    const params = [req.user.id];
    if (unreadOnly) where.push("read_at is null");

    const countRow = await db.one(
      `
      select count(*)::int as count
      from notifications
      where ${where.join(" and ")}
      `,
      params
    );

    const rows = await db.manyOrNone(
      `
      select
        id,
        church_id as "churchId",
        type,
        title,
        body,
        coalesce(data_json, data) as data,
        created_at as "createdAt",
        read_at as "readAt"
      from notifications
      where ${where.join(" and ")}
      order by created_at desc
      limit $2 offset $3
      `,
      [...params, limit, offset]
    );

    res.json({
      notifications: rows,
      meta: { limit, offset, count: Number(countRow.count || 0), returned: rows.length },
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.status(404).json({ error: "Notifications not enabled" });
    console.error("[notifications] list error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/notifications/:id/read", requireAuth, async (req, res) => {
  try {
    const id = req.params?.id;
    if (!id || !UUID_REGEX.test(id)) return res.status(400).json({ error: "Valid notification id is required" });

    const row = await db.oneOrNone(
      `
      update notifications
      set read_at = coalesce(read_at, now())
      where id=$1 and member_id=$2
      returning id, read_at as "readAt"
      `,
      [id, req.user.id]
    );
    if (!row) return res.status(404).json({ error: "Notification not found" });
    res.json({ ok: true, notification: row });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.status(404).json({ error: "Notifications not enabled" });
    console.error("[notifications] read error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/notifications/read-all", requireAuth, async (req, res) => {
  try {
    await db.none(
      `
      update notifications
      set read_at = now()
      where member_id=$1 and read_at is null
      `,
      [req.user.id]
    );
    res.json({ ok: true });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return res.status(404).json({ error: "Notifications not enabled" });
    console.error("[notifications] read-all error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.post("/notifications/test-push", requireAuth, async (req, res) => {
  try {
    const title = String(req.body?.title || "ChurPay test notification").trim().slice(0, 120);
    const body = String(req.body?.body || "Push is connected on this device.").trim().slice(0, 500);
    const sync = ["1", "true", "yes", "on"].includes(
      String(req.query?.sync || req.body?.sync || "")
        .trim()
        .toLowerCase()
    );

    const notification = await createNotification({
      churchId: req.user?.church_id || null,
      memberId: req.user?.id,
      type: "TEST",
      title: title || "ChurPay test notification",
      body: body || "Push is connected on this device.",
      data: {
        source: "notifications_test_endpoint",
        at: new Date().toISOString(),
      },
      sendPush: true,
      sendWhatsApp: false,
    });

    let outbox = null;
    let deliveryEvent = null;

    if (sync && notification?.id) {
      outbox = await runNotificationOutboxJobs();
      deliveryEvent = await db.oneOrNone(
        `
        select
          e.id,
          e.status,
          e.event_type as "eventType",
          e.provider,
          e.provider_message_id as "providerMessageId",
          e.error,
          coalesce(e.payload_json, '{}'::jsonb) as payload,
          e.created_at as "createdAt"
        from notification_delivery_events e
        join notification_outbox o on o.id = e.outbox_id
        where o.member_id = $1
          and o.channel = 'IN_APP'
          and o.payload_json->>'notificationId' = $2
        order by e.created_at desc
        limit 1
        `,
        [req.user?.id || null, notification.id]
      );
    }

    res.json({
      ok: true,
      notificationId: notification?.id || null,
      memberId: req.user?.id || null,
      message: "Test notification enqueued",
      sync,
      outbox,
      deliveryEvent,
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "Notifications are not available yet. Run migrations and retry." });
    }
    console.error("[notifications] test-push error", err?.message || err, err?.stack);
    res.status(500).json({ error: "Internal server error" });
  }
});

router.get("/notifications/whatsapp-consent", requireAuth, async (req, res) => {
  try {
    const auth = resolveAuthContext(req);
    if (!auth.valid) {
      return res.status(400).json({ error: "Valid authenticated member context is required" });
    }

    const row = await db.oneOrNone(
      `
      select
        m.id as "memberId",
        m.church_id as "churchId",
        m.phone,
        coalesce(mmc.whatsapp_opt_in, false) as "whatsappOptIn",
        mmc.consent_at as "consentAt",
        mmc.consent_source as "consentSource",
        mmc.updated_at as "consentUpdatedAt",
        coalesce(cmp.consent_contact, false) as "consentContact",
        coalesce(cmp.consent_data, false) as "consentData",
        cmp.consent_updated_at as "profileConsentUpdatedAt",
        cmp.whatsapp_number as "whatsappNumber"
      from members m
      left join member_message_consent mmc
        on mmc.member_id = m.id
       and mmc.church_id = m.church_id
      left join church_member_profiles cmp
        on cmp.member_pk = m.id
       and cmp.church_id = m.church_id
      where m.id = $1
        and m.church_id = $2
      limit 1
      `,
      [auth.memberId, auth.churchId]
    );

    if (!row?.memberId) return res.status(404).json({ error: "Member not found" });

    return res.json({
      ok: true,
      consent: {
        memberId: row.memberId,
        churchId: row.churchId,
        phone: row.phone || null,
        whatsappNumber: row.whatsappNumber || null,
        whatsappOptIn: row.whatsappOptIn === true,
        consentAt: row.consentAt || null,
        consentSource: row.consentSource || null,
        consentUpdatedAt: row.consentUpdatedAt || null,
        consentContact: row.consentContact === true,
        consentData: row.consentData === true,
        profileConsentUpdatedAt: row.profileConsentUpdatedAt || null,
      },
    });
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "WhatsApp consent settings are not available yet. Run migrations and retry." });
    }
    console.error("[notifications] whatsapp-consent GET error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

router.put("/notifications/whatsapp-consent", requireAuth, async (req, res) => {
  try {
    const auth = resolveAuthContext(req);
    if (!auth.valid) {
      return res.status(400).json({ error: "Valid authenticated member context is required" });
    }

    const whatsappOptIn = parseBooleanInput(req.body?.whatsappOptIn);
    if (whatsappOptIn === null) {
      return res.status(400).json({ error: "whatsappOptIn must be true or false." });
    }

    const hasConsentContactInput = Object.prototype.hasOwnProperty.call(req.body || {}, "consentContact");
    const hasConsentDataInput = Object.prototype.hasOwnProperty.call(req.body || {}, "consentData");
    const consentContactInput = parseBooleanInput(req.body?.consentContact);
    const consentDataInput = parseBooleanInput(req.body?.consentData);
    if (hasConsentContactInput && consentContactInput === null) {
      return res.status(400).json({ error: "consentContact must be true or false." });
    }
    if (hasConsentDataInput && consentDataInput === null) {
      return res.status(400).json({ error: "consentData must be true or false." });
    }

    const consentSourceRaw = typeof req.body?.consentSource === "string" ? req.body.consentSource : req.body?.source;
    const consentSource = String(consentSourceRaw || "member_app")
      .trim()
      .slice(0, 80) || "member_app";

    const updated = await db.tx(async (t) => {
      const member = await t.oneOrNone(
        `
        select id, church_id
        from members
        where id = $1
          and church_id = $2
        limit 1
        `,
        [auth.memberId, auth.churchId]
      );
      if (!member?.id) {
        const memberErr = new Error("Member not found");
        memberErr.statusCode = 404;
        throw memberErr;
      }

      const existingProfile = await t.oneOrNone(
        `
        select
          coalesce(consent_data, false) as "consentData",
          coalesce(consent_contact, false) as "consentContact",
          consent_updated_at as "consentUpdatedAt"
        from church_member_profiles
        where church_id = $1
          and member_pk = $2
        limit 1
        `,
        [auth.churchId, auth.memberId]
      );

      const mmc = await t.one(
        `
        insert into member_message_consent (
          member_id,
          church_id,
          whatsapp_opt_in,
          consent_at,
          consent_source,
          created_at,
          updated_at
        )
        values (
          $1,
          $2,
          $3,
          case when $3 then now() else null end,
          $4,
          now(),
          now()
        )
        on conflict (member_id, church_id) do update set
          whatsapp_opt_in = excluded.whatsapp_opt_in,
          consent_at = case
            when excluded.whatsapp_opt_in then coalesce(member_message_consent.consent_at, now())
            else null
          end,
          consent_source = excluded.consent_source,
          updated_at = now()
        returning
          member_id as "memberId",
          church_id as "churchId",
          whatsapp_opt_in as "whatsappOptIn",
          consent_at as "consentAt",
          consent_source as "consentSource",
          updated_at as "updatedAt"
        `,
        [auth.memberId, auth.churchId, whatsappOptIn, consentSource]
      );

      let profile = existingProfile;
      if (hasConsentContactInput || hasConsentDataInput) {
        const consentContact = hasConsentContactInput ? consentContactInput === true : existingProfile?.consentContact === true;
        const consentData = hasConsentDataInput ? consentDataInput === true : existingProfile?.consentData === true;
        profile = await t.one(
          `
          insert into church_member_profiles (
            church_id,
            member_pk,
            consent_data,
            consent_contact,
            consent_updated_at,
            created_at,
            updated_at
          )
          values ($1, $2, $3, $4, now(), now(), now())
          on conflict (church_id, member_pk) do update set
            consent_data = excluded.consent_data,
            consent_contact = excluded.consent_contact,
            consent_updated_at = excluded.consent_updated_at,
            updated_at = now()
          returning
            consent_data as "consentData",
            consent_contact as "consentContact",
            consent_updated_at as "consentUpdatedAt"
          `,
          [auth.churchId, auth.memberId, consentData, consentContact]
        );
      }

      return { mmc, profile };
    });

    return res.json({
      ok: true,
      consent: {
        memberId: updated.mmc.memberId,
        churchId: updated.mmc.churchId,
        whatsappOptIn: updated.mmc.whatsappOptIn === true,
        consentAt: updated.mmc.consentAt || null,
        consentSource: updated.mmc.consentSource || null,
        consentUpdatedAt: updated.mmc.updatedAt || null,
        consentContact: updated.profile?.consentContact === true,
        consentData: updated.profile?.consentData === true,
        profileConsentUpdatedAt: updated.profile?.consentUpdatedAt || null,
      },
    });
  } catch (err) {
    if (Number(err?.statusCode || 0) === 404) {
      return res.status(404).json({ error: "Member not found" });
    }
    if (err?.code === "42P01" || err?.code === "42703") {
      return res.status(503).json({ error: "WhatsApp consent settings are not available yet. Run migrations and retry." });
    }
    console.error("[notifications] whatsapp-consent PUT error", err?.message || err, err?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
});

export default router;
