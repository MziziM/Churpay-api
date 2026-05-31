import crypto from "node:crypto";
import { db } from "./db.js";

const WHATSAPP_PROVIDER_VALUES = new Set(["LOG", "HTTP"]);
const DEFAULT_AUTO_TEMPLATE_BY_TYPE = {
  CHURCH_BROADCAST: "CHURCH_BROADCAST_GENERIC",
  CHILD_CHECKIN_CREATED: "CHILD_CHECKIN_PICKUP",
  CASH_CONFIRMED: "CASH_CONFIRMED_GENERIC",
  GENERIC: "GENERIC_NOTIFICATION",
};

function normalize(value) {
  return String(value || "").trim();
}

function normalizeUpper(value) {
  return normalize(value).toUpperCase();
}

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).trim().toLowerCase());
}

function normalizePhone(raw) {
  const value = String(raw || "").trim();
  if (!value) return "";
  const keepPlus = value.startsWith("+");
  const digits = value.replace(/[^\d]/g, "");
  if (!digits) return "";
  return keepPlus ? `+${digits}` : digits;
}

function resolveTemplateKey(payload = {}) {
  const explicit =
    normalize(payload?.whatsAppTemplateKey) ||
    normalize(payload?.whatsappTemplateKey) ||
    normalize(payload?.templateKey) ||
    "";
  if (explicit) return explicit.toUpperCase();

  const type = normalizeUpper(payload?.type || "GENERIC") || "GENERIC";
  return DEFAULT_AUTO_TEMPLATE_BY_TYPE[type] || DEFAULT_AUTO_TEMPLATE_BY_TYPE.GENERIC;
}

async function loadChurchWhatsAppSettings(churchId) {
  const row = await db.oneOrNone(
    `
    select
      church_id as "churchId",
      enabled,
      provider,
      sender_name as "senderName",
      fallback_to_in_app as "fallbackToInApp",
      updated_at as "updatedAt"
    from church_whatsapp_settings
    where church_id = $1
    limit 1
    `,
    [churchId]
  );

  const provider = normalizeUpper(row?.provider || "LOG");
  return {
    churchId,
    enabled: row?.enabled === true,
    provider: WHATSAPP_PROVIDER_VALUES.has(provider) ? provider : "LOG",
    senderName: normalize(row?.senderName || ""),
    fallbackToInApp: row?.fallbackToInApp !== false,
    updatedAt: row?.updatedAt || null,
  };
}

async function loadMemberWhatsAppContext(churchId, memberId) {
  try {
    const row = await db.oneOrNone(
      `
      select
        m.id as "memberId",
        m.church_id as "churchId",
        m.full_name as "fullName",
        m.phone,
        coalesce(mmc.whatsapp_opt_in, false) as "whatsappOptIn",
        coalesce(p.consent_contact, false) as "consentContact"
      from members m
      left join member_message_consent mmc
        on mmc.member_id = m.id
       and mmc.church_id = m.church_id
      left join church_member_profiles p
        on p.member_pk = m.id
       and p.church_id = m.church_id
      where m.id = $1
        and m.church_id = $2
      limit 1
      `,
      [memberId, churchId]
    );
    if (!row?.memberId) return null;
    return {
      memberId: row.memberId,
      churchId: row.churchId,
      fullName: row.fullName || "",
      phone: normalizePhone(row.phone),
      whatsappOptIn: row.whatsappOptIn === true,
      consentContact: row.consentContact === true,
    };
  } catch (err) {
    if (err?.code !== "42P01" && err?.code !== "42703") throw err;
  }

  const fallback = await db.oneOrNone(
    `
    select
      m.id as "memberId",
      m.church_id as "churchId",
      m.full_name as "fullName",
      m.phone,
      coalesce(mmc.whatsapp_opt_in, false) as "whatsappOptIn"
    from members m
    left join member_message_consent mmc
      on mmc.member_id = m.id
     and mmc.church_id = m.church_id
    where m.id = $1
      and m.church_id = $2
    limit 1
    `,
    [memberId, churchId]
  );
  if (!fallback?.memberId) return null;
  return {
    memberId: fallback.memberId,
    churchId: fallback.churchId,
    fullName: fallback.fullName || "",
    phone: normalizePhone(fallback.phone),
    whatsappOptIn: fallback.whatsappOptIn === true,
    consentContact: true,
  };
}

async function loadApprovedTemplate(churchId, templateKey) {
  return db.oneOrNone(
    `
    select
      id,
      template_key as "templateKey",
      provider_template_name as "providerTemplateName",
      locale,
      required_fields as "requiredFields",
      updated_at as "updatedAt"
    from church_whatsapp_templates
    where church_id = $1
      and lower(template_key) = lower($2)
      and active = true
      and status = 'APPROVED'
    order by updated_at desc
    limit 1
    `,
    [churchId, templateKey]
  );
}

function hasRequiredTemplateFields(requiredFields, payload) {
  const data = payload?.data && typeof payload.data === "object" ? payload.data : {};
  const fields = Array.isArray(requiredFields)
    ? requiredFields.map((v) => String(v || "").trim()).filter(Boolean)
    : [];
  if (!fields.length) return { ok: true, missing: [] };
  const missing = fields.filter((key) => {
    if (!Object.prototype.hasOwnProperty.call(data, key)) return true;
    const value = data[key];
    return value === null || typeof value === "undefined" || String(value).trim() === "";
  });
  return { ok: missing.length === 0, missing };
}

export async function resolveWhatsAppDeliveryContext({ churchId, memberId, payload = {} } = {}) {
  const cleanChurchId = normalize(churchId);
  const cleanMemberId = normalize(memberId);
  if (!cleanChurchId || !cleanMemberId) {
    return { deliverable: false, reason: "missing_context", fallbackToInApp: true };
  }

  if (!parseBool(process.env.WHATSAPP_OUTBOX_ENABLED, false)) {
    return { deliverable: false, reason: "whatsapp_globally_disabled", fallbackToInApp: true };
  }

  const settings = await loadChurchWhatsAppSettings(cleanChurchId);
  if (!settings.enabled) {
    return { deliverable: false, reason: "whatsapp_disabled_for_church", fallbackToInApp: settings.fallbackToInApp };
  }

  const member = await loadMemberWhatsAppContext(cleanChurchId, cleanMemberId);
  if (!member) {
    return { deliverable: false, reason: "member_not_found", fallbackToInApp: settings.fallbackToInApp };
  }
  if (!member.phone) {
    return { deliverable: false, reason: "member_phone_missing", fallbackToInApp: settings.fallbackToInApp };
  }
  if (!member.whatsappOptIn) {
    return { deliverable: false, reason: "whatsapp_opt_in_missing", fallbackToInApp: settings.fallbackToInApp };
  }
  if (!member.consentContact) {
    return { deliverable: false, reason: "contact_consent_missing", fallbackToInApp: settings.fallbackToInApp };
  }

  const templateKey = resolveTemplateKey(payload);
  if (!templateKey) {
    return { deliverable: false, reason: "template_key_missing", fallbackToInApp: settings.fallbackToInApp };
  }

  const template = await loadApprovedTemplate(cleanChurchId, templateKey);
  if (!template?.id) {
    return {
      deliverable: false,
      reason: "template_not_approved",
      fallbackToInApp: settings.fallbackToInApp,
      templateKey,
    };
  }

  const required = hasRequiredTemplateFields(template.requiredFields, payload);
  if (!required.ok) {
    return {
      deliverable: false,
      reason: "template_fields_missing",
      fallbackToInApp: settings.fallbackToInApp,
      templateKey,
      missingFields: required.missing,
    };
  }

  return {
    deliverable: true,
    churchId: cleanChurchId,
    memberId: cleanMemberId,
    toPhone: member.phone,
    templateKey,
    template,
    settings,
    payload,
  };
}

export async function sendWhatsAppMessage(context) {
  const provider = normalizeUpper(context?.settings?.provider || "LOG");
  const payload = context?.payload && typeof context.payload === "object" ? context.payload : {};
  const providerTemplateName = normalize(context?.template?.providerTemplateName);

  if (provider === "LOG") {
    const providerMessageId = `wa-log-${crypto.randomBytes(8).toString("hex")}`;
    console.log("[whatsapp] log delivery", {
      churchId: context?.churchId || null,
      memberId: context?.memberId || null,
      toPhone: context?.toPhone || null,
      templateKey: context?.templateKey || null,
      providerTemplateName: providerTemplateName || null,
      providerMessageId,
    });
    return { ok: true, provider: "log", providerMessageId };
  }

  if (provider !== "HTTP") {
    const err = new Error(`Unsupported WhatsApp provider: ${provider}`);
    err.statusCode = 500;
    throw err;
  }

  const endpoint = normalize(process.env.WHATSAPP_HTTP_URL);
  if (!endpoint) {
    const err = new Error("WHATSAPP_HTTP_URL is not configured");
    err.statusCode = 500;
    throw err;
  }

  const headers = {
    "Content-Type": "application/json",
  };
  const token = normalize(process.env.WHATSAPP_HTTP_BEARER_TOKEN);
  if (token) headers.Authorization = `Bearer ${token}`;

  const response = await fetch(endpoint, {
    method: "POST",
    headers,
    body: JSON.stringify({
      to: context.toPhone,
      sender: context?.settings?.senderName || null,
      templateKey: context.templateKey,
      templateName: providerTemplateName || context.templateKey,
      locale: context?.template?.locale || "en_ZA",
      title: payload.title || "",
      body: payload.body || "",
      variables: payload?.data && typeof payload.data === "object" ? payload.data : {},
      metadata: {
        churchId: context.churchId,
        memberId: context.memberId,
        type: payload.type || null,
      },
    }),
  });

  let parsed = null;
  try {
    parsed = await response.json();
  } catch {
    parsed = null;
  }

  if (!response.ok) {
    const err = new Error(
      normalize(parsed?.error || parsed?.message || `WhatsApp HTTP provider failed (${response.status})`) ||
        "WhatsApp HTTP provider failed"
    );
    err.statusCode = response.status;
    throw err;
  }

  const providerMessageId =
    normalize(parsed?.id || parsed?.messageId || parsed?.providerMessageId) || `wa-http-${crypto.randomBytes(8).toString("hex")}`;
  return {
    ok: true,
    provider: "http",
    providerMessageId,
    response: parsed,
  };
}
