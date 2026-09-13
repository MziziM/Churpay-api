import { MESSAGE_TEMPLATE_BODIES, isKnownMessageTemplateKey } from "./messaging-twilio.js";

const BULKSMS_MESSAGES_URL = "https://api.bulksms.com/v1/messages";
const BULKSMS_STATUS_SETTLE_MS = Number(process.env.BULKSMS_STATUS_SETTLE_MS || 10000);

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

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function authHeader() {
  const username = String(process.env.BULKSMS_USERNAME || "").trim();
  const password = String(process.env.BULKSMS_PASSWORD || "").trim();
  if (!username || !password) throw new Error("BulkSMS credentials are not configured.");
  return `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`;
}

/* One SMS segment is 160 GSM characters. A long church or service name used to make the whole send fail;
   now the text is cut at a word boundary so the reminder still goes out. */
export function fitSmsBody(body, max = 160) {
  const text = String(body || "").replace(/\s+/g, " ").trim();
  if (text.length <= max) return text;
  const cut = text.slice(0, max);
  const lastSpace = cut.lastIndexOf(" ");
  return (lastSpace > max * 0.6 ? cut.slice(0, lastSpace) : cut).replace(/[,;:\-]+$/, "").trim();
}

/* Circuit breaker: when BulkSMS rejects the credentials, every further attempt only deepens the lockout
   ("Too many failed auth attempts"). Pause SMS for a while and say so once. */
let bulkSmsAuthPausedUntil = 0;
const BULKSMS_AUTH_PAUSE_MS = Math.max(5, Number(process.env.BULKSMS_AUTH_PAUSE_MINUTES || 360)) * 60 * 1000;
export function bulkSmsAuthPaused() {
  return Date.now() < bulkSmsAuthPausedUntil;
}
function noteBulkSmsAuthFailure(message) {
  bulkSmsAuthPausedUntil = Date.now() + BULKSMS_AUTH_PAUSE_MS;
  console.error(`[messaging/bulksms] credentials rejected (${message}). SMS paused for ${Math.round(BULKSMS_AUTH_PAUSE_MS / 60000)} minutes; check BULKSMS_USERNAME / BULKSMS_PASSWORD.`);
}

export async function sendViaBulkSms({ to, template, vars = {} } = {}) {
  const templateKey = String(template || "").trim();
  try {
    if (!isKnownMessageTemplateKey(templateKey)) {
      return failure(`Unknown messaging template: ${templateKey || "missing"}`);
    }
    if (bulkSmsAuthPaused()) return failure("SMS paused: BulkSMS credentials were rejected. Check BULKSMS_USERNAME and BULKSMS_PASSWORD.");
    const body = fitSmsBody(renderTemplate(MESSAGE_TEMPLATE_BODIES[templateKey], vars));
    if (!body) return failure("SMS body is empty.");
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
      const message =
        (data && typeof data === "object" && (data.detail || data.title || data.error)) ||
        `BulkSMS returned HTTP ${response.status}`;
      if (response.status === 401 || response.status === 403 || /auth|credential/i.test(String(message))) noteBulkSmsAuthFailure(String(message));
      return failure(message);
    }
    const first = Array.isArray(data) ? data[0] : data;
    const messageId = first?.id || first?.message_id || null;
    if (messageId) {
      await sleep(BULKSMS_STATUS_SETTLE_MS);
      const statusResponse = await fetch(`${BULKSMS_MESSAGES_URL}/${encodeURIComponent(messageId)}`, {
        headers: { Authorization: authHeader() },
      });
      const statusText = await statusResponse.text();
      let statusData = null;
      try {
        statusData = statusText ? JSON.parse(statusText) : null;
      } catch {
        statusData = statusText;
      }
      const statusType = String(statusData?.status?.type || "").trim().toUpperCase();
      const statusId = String(statusData?.status?.id || "").trim();
      const statusSubtype = String(statusData?.status?.subtype || "").trim();
      if (statusResponse.ok && statusType === "FAILED") {
        return failure(statusId || statusSubtype || "BulkSMS failed after submission.");
      }
    }
    return {
      ok: true,
      providerMessageId: messageId,
      error: null,
      conversationType: null,
    };
  } catch (err) {
    return failure(err);
  }
}
