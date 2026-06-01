import twilio from "twilio";

export const TEMPLATE_CONVERSATION_TYPES = Object.freeze({
  service_reminder: "MARKETING",
  cash_record_reminder: "MARKETING",
  sunday_checkin_reminder: "MARKETING",
  event_invite: "MARKETING",
  event_ticket: "UTILITY",
  visitor_welcome: "MARKETING",
  giving_receipt: "UTILITY",
  prayer_reply: "UTILITY",
  checkin_confirm: "UTILITY",
  pickup_collected: "UTILITY",
  pickup_collected_notice: "UTILITY",
  pickup_ready: "UTILITY",
  pickup_code: "UTILITY",
  otp_code: "AUTH",
});

export const KNOWN_MESSAGE_TEMPLATE_KEYS = Object.freeze(Object.keys(TEMPLATE_CONVERSATION_TYPES));

export const MESSAGE_TEMPLATE_BODIES = Object.freeze({
  service_reminder:
    "Hi {{firstName}}, this is a reminder from {{churchName}}. {{serviceName}} is coming up soon. Please open ChurPay for the latest service details.",
  cash_record_reminder:
    "Hi {{firstName}}, if you give cash tomorrow at {{churchName}}, remember to record it in ChurPay so your church can reconcile it safely.",
  sunday_checkin_reminder:
    "Hi {{firstName}}, {{serviceName}} is today at {{churchName}}. Please check in on ChurPay when you arrive, or send an apology if you cannot attend.",
  event_invite:
    "Hi {{firstName}}, {{churchName}} invites you to {{eventName}}. Please open ChurPay to view the event details and register if you can attend.",
  event_ticket:
    "Hi {{firstName}}, your registration for {{eventName}} at {{churchName}} is confirmed. Your ticket code is {{ticketCode}}. Please show this code at the door.",
  visitor_welcome: "Hi {{firstName}}, thank you for visiting {{churchName}}. We are glad you joined us.",
  giving_receipt: "Hi {{firstName}}, {{churchName}} received your gift of {{amount}}. Thank you.",
  prayer_reply:
    "Hi {{firstName}}, {{churchName}} has replied to your prayer request in ChurPay. Please open the app to read the reply and continue the conversation.",
  checkin_confirm: "Hi {{firstName}}, your {{churchName}} check-in is confirmed.",
  pickup_collected:
    "Hi {{firstName}}, ChurPay confirms {{childName}} was picked up from {{churchName}} by {{collectorName}}. Time: {{pickupTime}}.",
  pickup_collected_notice:
    "Hi {{firstName}}, this is a ChurPay child safety notice. {{childName}} has been picked up from the kids desk by {{collectorName}} at {{pickupTime}}. If this was not expected, please contact your church immediately.",
  pickup_ready: "Hi {{firstName}}, your child pickup QR is ready in ChurPay. Open the app and show it at the kids desk.",
  pickup_code: "Hi {{firstName}}, your ChurPay pickup code is {{pickupCode}}. Show it at the kids desk.",
  otp_code: "Your ChurPay code is {{code}}.",
});

const SMS_TEMPLATES = MESSAGE_TEMPLATE_BODIES;

function parseContentSidMap() {
  const raw = String(process.env.TWILIO_CONTENT_SIDS_JSON || "").trim();
  if (!raw) return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch (err) {
    console.error("[messaging-twilio] invalid TWILIO_CONTENT_SIDS_JSON", err?.message || err);
    return {};
  }
}

const TEMPLATE_CONTENT_SIDS = parseContentSidMap();

function statusCallbackUrl() {
  const explicit = String(process.env.TWILIO_STATUS_CALLBACK_URL || "").trim();
  if (explicit) return explicit;
  const base = String(process.env.PUBLIC_BASE_URL || "").trim().replace(/\/+$/, "");
  return base ? `${base}/webhooks/twilio/messages` : null;
}

function client() {
  const sid = String(process.env.TWILIO_ACCOUNT_SID || "").trim();
  const token = String(process.env.TWILIO_AUTH_TOKEN || "").trim();
  if (!sid || !token) throw new Error("Twilio credentials are not configured.");
  return twilio(sid, token);
}

function normalizePhone(value) {
  return String(value || "").trim().replace(/\s+/g, "");
}

function renderTemplate(template, vars = {}) {
  return String(template || "").replace(/\{\{([a-zA-Z0-9_]+)\}\}/g, (_match, key) => String(vars?.[key] ?? ""));
}

function contentVariablesForTemplate(templateKey, vars = {}) {
  if (templateKey === "otp_code") {
    const code = String(vars?.code || "").trim();
    if (!code) throw new Error("OTP code is required.");
    if (code.length >= 15) throw new Error("WhatsApp OTP code must be fewer than 15 characters.");
    return { 1: code };
  }
  return vars || {};
}

function failure(error, conversationType = null) {
  return {
    ok: false,
    providerMessageId: null,
    error: String(error?.message || error || "Message send failed"),
    conversationType,
  };
}

export function isKnownMessageTemplateKey(value) {
  return KNOWN_MESSAGE_TEMPLATE_KEYS.includes(String(value || "").trim());
}

export async function sendViaTwilio({ channel, to, template, vars = {}, templateLanguage = "en" } = {}) {
  const normalizedChannel = String(channel || "").trim().toUpperCase();
  const templateKey = String(template || "").trim();
  const conversationType = TEMPLATE_CONVERSATION_TYPES[templateKey] || null;

  try {
    if (!isKnownMessageTemplateKey(templateKey)) {
      return failure(`Unknown messaging template: ${templateKey || "missing"}`, conversationType);
    }

    if (normalizedChannel === "WHATSAPP") {
      const contentSid = String(TEMPLATE_CONTENT_SIDS[templateKey] || "").trim();
      if (!contentSid) return failure(`Missing Twilio Content SID for template "${templateKey}".`, conversationType);
      const from = String(process.env.TWILIO_WHATSAPP_FROM || "").trim();
      if (!from) return failure("TWILIO_WHATSAPP_FROM is not configured.", conversationType);
      const target = normalizePhone(to);
      if (!target) return failure("WhatsApp recipient phone is required.", conversationType);
      const message = await client().messages.create({
        from,
        to: target.startsWith("whatsapp:") ? target : `whatsapp:${target}`,
        contentSid,
        contentVariables: JSON.stringify(contentVariablesForTemplate(templateKey, vars)),
        ...(statusCallbackUrl() ? { statusCallback: statusCallbackUrl() } : {}),
      });
      return { ok: true, providerMessageId: message?.sid || null, error: null, conversationType };
    }

    if (normalizedChannel === "SMS") {
      const from = String(process.env.TWILIO_SMS_FROM || "").trim();
      if (!from) return failure("TWILIO_SMS_FROM is not configured.", null);
      const body = renderTemplate(SMS_TEMPLATES[templateKey], vars);
      if (body.length > 160) return failure("SMS template is longer than 160 characters.", null);
      const target = normalizePhone(to);
      if (!target) return failure("SMS recipient phone is required.", null);
      const message = await client().messages.create({
        from,
        to: target,
        body,
        ...(statusCallbackUrl() ? { statusCallback: statusCallbackUrl() } : {}),
      });
      return { ok: true, providerMessageId: message?.sid || null, error: null, conversationType: null };
    }

    return failure(`Unsupported Twilio channel: ${normalizedChannel || "missing"}`, conversationType);
  } catch (err) {
    return failure(err, conversationType);
  }
}
