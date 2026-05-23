import { MESSAGE_TEMPLATE_BODIES, isKnownMessageTemplateKey } from "./messaging-twilio.js";

const BULKSMS_MESSAGES_URL = "https://api.bulksms.com/v1/messages";

function normalizePhone(value) {
  const phone = String(value || "").trim().replace(/\s+/g, "");
  if (!phone) return "";
  if (phone.startsWith("+")) return phone;
  if (phone.startsWith("0")) return `+27${phone.slice(1)}`;
  return phone;
}

function renderTemplate(template, vars = {}) {
  return String(template || "").replace(/\{\{([a-zA-Z0-9_]+)\}\}/g, (_match, key) => String(vars?.[key] ?? ""));
}

function failure(error) {
  return {
    ok: false,
    providerMessageId: null,
    error: String(error?.message || error || "BulkSMS send failed"),
    conversationType: null,
  };
}

function authHeader() {
  const username = String(process.env.BULKSMS_USERNAME || "").trim();
  const password = String(process.env.BULKSMS_PASSWORD || "").trim();
  if (!username || !password) throw new Error("BulkSMS credentials are not configured.");
  return `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`;
}

export async function sendViaBulkSms({ to, template, vars = {} } = {}) {
  const templateKey = String(template || "").trim();
  try {
    if (!isKnownMessageTemplateKey(templateKey)) {
      return failure(`Unknown messaging template: ${templateKey || "missing"}`);
    }
    const body = renderTemplate(MESSAGE_TEMPLATE_BODIES[templateKey], vars);
    if (body.length > 160) return failure("SMS template is longer than 160 characters.");
    const target = normalizePhone(to);
    if (!target) return failure("SMS recipient phone is required.");

    const payload = {
      to: target,
      body,
      encoding: "TEXT",
    };
    const senderId = String(process.env.BULKSMS_SENDER_ID || "").trim();
    if (senderId) payload.from = senderId;

    const response = await fetch(BULKSMS_MESSAGES_URL, {
      method: "POST",
      headers: {
        Authorization: authHeader(),
        "Content-Type": "application/json",
      },
      body: JSON.stringify(payload),
    });
    const text = await response.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : null;
    } catch {
      data = text;
    }
    if (!response.ok) {
      return failure(
        (data && typeof data === "object" && (data.detail || data.title || data.error)) ||
          `BulkSMS returned HTTP ${response.status}`
      );
    }
    const first = Array.isArray(data) ? data[0] : data;
    return {
      ok: true,
      providerMessageId: first?.id || first?.message_id || null,
      error: null,
      conversationType: null,
    };
  } catch (err) {
    return failure(err);
  }
}
