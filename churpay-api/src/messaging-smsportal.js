// SMSPortal (South Africa) as an SMS provider. Set SMS_PROVIDER=smsportal with SMSPORTAL_CLIENT_ID and
// SMSPORTAL_API_SECRET from the SMSPortal dashboard (Settings › REST API). Optional SMSPORTAL_SENDER_ID for a
// registered sender.
//
// REST v1: GET /v1/Authentication with Basic clientId:secret returns a bearer token (about 24 hours);
// POST /v1/BulkMessages with { messages: [{ content, destination }] } sends. The response carries eventId,
// cost, remainingBalance and an errorReport with faults per number.
import { MESSAGE_TEMPLATE_BODIES, isKnownMessageTemplateKey } from "./messaging-twilio.js";
import { fitSmsBody } from "./messaging-bulksms.js";

const SMSPORTAL_BASE_URL = String(process.env.SMSPORTAL_BASE_URL || "https://rest.smsportal.com/v1").replace(/\/+$/, "");
const SMSPORTAL_AUTH_PAUSE_MS = Math.max(5, Number(process.env.SMSPORTAL_AUTH_PAUSE_MINUTES || 60)) * 60 * 1000;

function renderTemplate(template, vars = {}) {
  return String(template || "").replace(/\{\{([a-zA-Z0-9_]+)\}\}/g, (_match, key) => String(vars?.[key] ?? ""));
}

/** SMSPortal wants the number in international format without the plus: 27821234567. */
export function smsPortalDestination(value) {
  const phone = String(value || "").trim().replace(/[\s()-]/g, "");
  if (!phone) return "";
  if (phone.startsWith("+")) return phone.slice(1);
  if (/^0\d{9}$/.test(phone)) return `27${phone.slice(1)}`;
  if (/^27\d{9}$/.test(phone)) return phone;
  return phone.replace(/^\+/, "");
}

function failure(error) {
  return {
    ok: false,
    providerMessageId: null,
    error: String(error?.message || error || "SMSPortal send failed"),
    conversationType: null,
  };
}

function credentials() {
  const clientId = String(process.env.SMSPORTAL_CLIENT_ID || "").trim();
  const secret = String(process.env.SMSPORTAL_API_SECRET || "").trim();
  if (!clientId || !secret) throw new Error("SMSPortal credentials are not configured (SMSPORTAL_CLIENT_ID / SMSPORTAL_API_SECRET).");
  return `Basic ${Buffer.from(`${clientId}:${secret}`).toString("base64")}`;
}

async function readJson(response) {
  const text = await response.text();
  try {
    return text ? JSON.parse(text) : null;
  } catch {
    return text;
  }
}

function messageFrom(data, fallback) {
  if (data && typeof data === "object") {
    const fault = Array.isArray(data.errorReport?.faults) && data.errorReport.faults[0];
    return (
      (fault && (fault.errorMessage || fault.message)) ||
      data.errorMessage ||
      data.message ||
      data.error ||
      data.detail ||
      data.title ||
      fallback
    );
  }
  return (typeof data === "string" && data.trim()) || fallback;
}

/* Circuit breaker: rejected credentials pause SMS for a while instead of hammering the API and locking the account. */
let authPausedUntil = 0;
export function smsPortalAuthPaused() {
  return Date.now() < authPausedUntil;
}
function noteAuthFailure(message) {
  authPausedUntil = Date.now() + SMSPORTAL_AUTH_PAUSE_MS;
  cachedToken = null;
  console.error(`[messaging/smsportal] credentials rejected (${message}). SMS paused for ${Math.round(SMSPORTAL_AUTH_PAUSE_MS / 60000)} minutes; check SMSPORTAL_CLIENT_ID / SMSPORTAL_API_SECRET.`);
}

let cachedToken = null; // { token, expiresAt }
async function bearerToken(fetchImpl) {
  if (cachedToken && cachedToken.expiresAt > Date.now() + 60 * 1000) return cachedToken.token;
  const response = await fetchImpl(`${SMSPORTAL_BASE_URL}/Authentication`, {
    method: "GET",
    headers: { Authorization: credentials(), Accept: "application/json" },
  });
  const data = await readJson(response);
  if (!response.ok || !data?.token) {
    const message = messageFrom(data, `SMSPortal authentication returned HTTP ${response.status}`);
    if (response.status === 401 || response.status === 403) noteAuthFailure(String(message));
    throw new Error(message);
  }
  const minutes = Number(data.expiresInMinutes || 1380);
  cachedToken = { token: String(data.token), expiresAt: Date.now() + Math.max(5, minutes) * 60 * 1000 };
  return cachedToken.token;
}

/**
 * Sends one templated SMS. Returns the same shape as the BulkSMS and Twilio drivers so the router treats them alike.
 * `fetchImpl` is only for tests.
 */
export async function sendViaSmsPortal({ to, template, vars = {}, fetchImpl = fetch } = {}) {
  const templateKey = String(template || "").trim();
  try {
    if (!isKnownMessageTemplateKey(templateKey)) {
      return failure(`Unknown messaging template: ${templateKey || "missing"}`);
    }
    if (smsPortalAuthPaused()) return failure("SMS paused: SMSPortal credentials were rejected. Check SMSPORTAL_CLIENT_ID and SMSPORTAL_API_SECRET.");
    const body = fitSmsBody(renderTemplate(MESSAGE_TEMPLATE_BODIES[templateKey], vars));
    if (!body) return failure("SMS body is empty.");
    const destination = smsPortalDestination(to);
    if (!destination) return failure("SMS recipient phone is required.");

    const payload = { messages: [{ content: body, destination }] };
    const senderId = String(process.env.SMSPORTAL_SENDER_ID || "").trim();
    if (senderId) payload.sendOptions = { senderId };

    const send = async (token) =>
      fetchImpl(`${SMSPORTAL_BASE_URL}/BulkMessages`, {
        method: "POST",
        headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json", Accept: "application/json" },
        body: JSON.stringify(payload),
      });

    let response = await send(await bearerToken(fetchImpl));
    if (response.status === 401) {
      // token expired early: fetch a fresh one once
      cachedToken = null;
      response = await send(await bearerToken(fetchImpl));
    }
    const data = await readJson(response);
    if (!response.ok) {
      const message = messageFrom(data, `SMSPortal returned HTTP ${response.status}`);
      if (response.status === 401 || response.status === 403) noteAuthFailure(String(message));
      return failure(message);
    }
    const accepted = Number(data?.messages ?? 1);
    const faults = Array.isArray(data?.errorReport?.faults) ? data.errorReport.faults : [];
    const report = data?.errorReport || {};
    if (!accepted || faults.length) {
      const reason =
        (faults[0] && (faults[0].errorMessage || faults[0].message)) ||
        (Number(report.optedOuts) > 0 ? "The number has opted out of SMS." : "") ||
        (Number(report.noNetwork) > 0 ? "SMSPortal could not route to this network." : "") ||
        (Number(report.duplicates) > 0 ? "SMSPortal dropped this as a duplicate." : "") ||
        "SMSPortal did not accept the message.";
      return failure(reason);
    }
    if (data && Number.isFinite(Number(data.remainingBalance)) && Number(data.remainingBalance) < 50) {
      console.warn(`[messaging/smsportal] balance low: ${data.remainingBalance} credits left.`);
    }
    return {
      ok: true,
      providerMessageId: data?.eventId != null ? String(data.eventId) : null,
      error: null,
      conversationType: null,
    };
  } catch (err) {
    return failure(err);
  }
}
