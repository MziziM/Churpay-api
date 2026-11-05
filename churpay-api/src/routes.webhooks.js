import express from "express";
import twilio from "twilio";
import { db } from "./db.js";
import { isStopWord, optOutByPhone } from "./visitor-followups.js";
import { handleDemoReply } from "./sales-rep-tools.js";
import { enqueueWebhookInbox, processWebhookInboxById } from "./payments/webhook-inbox.js";
import { recordResendWebhookEvent, verifyResendWebhookSignature } from "./email-bounces.js";
import { handlePaycloudNotice, paycloudRawParser } from "./routes.card-machine.js";

const router = express.Router();
const BUILD = "v2026-02-24-payment-gateway";

// PayFast sends application/x-www-form-urlencoded POST (ITN)
export const payfastItnRawParser = express.raw({
  type: (req) =>
    (req.headers["content-type"] || "")
      .toLowerCase()
      .startsWith("application/x-www-form-urlencoded"),
});

export const paystackRawParser = express.raw({
  type: (req) => (req.headers["content-type"] || "").toLowerCase().startsWith("application/json"),
});

function toRawBody(input) {
  if (typeof input === "string") return input;
  if (Buffer.isBuffer(input)) return input.toString("utf8");
  return "";
}

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).trim().toLowerCase());
}

function parseItnParams(rawBody) {
  const raw = toRawBody(rawBody);
  if (!raw) return {};
  return Object.fromEntries(new URLSearchParams(raw));
}

// Debug helpers to confirm route mounts.
router.get("/build", (_req, res) => {
  res.json({ ok: true, build: BUILD });
});

router.get("/payfast/itn", (_req, res) => {
  res.status(410).json({ ok: false, error: "PayFast webhooks are retired. Use Paystack webhooks.", build: BUILD });
});

router.get("/payfast/subscription", (_req, res) => {
  res.status(410).json({ ok: false, error: "PayFast subscription webhooks are retired. Use Paystack webhooks.", build: BUILD });
});

router.get("/paystack", (_req, res) => {
  res.status(200).json({ ok: true, route: "webhooks/paystack", build: BUILD });
});

function mapTwilioMessageStatus(value) {
  const status = String(value || "").trim().toLowerCase();
  if (["delivered", "read"].includes(status)) return "DELIVERED";
  if (["failed", "undelivered"].includes(status)) return "FAILED";
  if (["queued", "accepted", "scheduled", "sending", "sent"].includes(status)) return "SENT";
  return null;
}

function twilioStatusCallbackUrl(req) {
  const explicit = String(process.env.TWILIO_STATUS_CALLBACK_URL || "").trim();
  if (explicit) return explicit;
  const base = String(process.env.PUBLIC_BASE_URL || "").trim().replace(/\/+$/, "");
  if (base) return `${base}${req.originalUrl || "/webhooks/twilio/messages"}`;
  return `${req.protocol}://${req.get("host")}${req.originalUrl || "/webhooks/twilio/messages"}`;
}

router.post("/twilio/messages", async (req, res) => {
  try {
    const authToken = String(process.env.TWILIO_AUTH_TOKEN || "").trim();
    const signature = String(req.headers?.["x-twilio-signature"] || "").trim();
    if (authToken) {
      if (!signature) return res.status(403).send("missing signature");
      const valid = twilio.validateRequest(authToken, signature, twilioStatusCallbackUrl(req), req.body || {});
      if (!valid) return res.status(403).send("invalid signature");
    }

    const body = req.body || {};
    const messageSid = String(body.MessageSid || body.SmsSid || "").trim();
    if (!messageSid) return res.status(400).send("missing MessageSid");

    // A message coming in (Twilio's "a message comes in" webhook points here too): STOP ends every church's WhatsApp
    // messages to that number (founder 2026-10-19, POPIA s69: every message can be stopped). Other replies are ignored.
    const inboundText = typeof body.Body === "string" ? body.Body : null;
    const inbound = inboundText !== null && String(body.From || "").trim() && !String(body.MessageStatus || "").trim();
    if (inbound) {
      if (isStopWord(inboundText)) {
        const done = await optOutByPhone({ phone: String(body.From).replace(/^whatsapp:/i, ""), source: "whatsapp_reply_stop" });
        console.log("[webhooks/twilio] STOP received", { members: done.members });
        res.type("text/xml");
        return res.status(200).send("<Response><Message>Done. You will not get more WhatsApp messages from churches on Churpay. To hear from a church again, tell them at their welcome desk or in the Churpay app.</Message></Response>");
      }
      // an answer to a demo reminder (founder 2026-10-25): YES confirms it, MOVE asks for another time; the rep is told
      const answer = await handleDemoReply(db, { phone: String(body.From).replace(/^whatsapp:/i, ""), text: inboundText, payload: body.ButtonPayload }).catch((err) => {
        console.error("[webhooks/twilio] demo reply", err?.message || err); return null; });
      const xml = (t) => String(t).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
      res.type("text/xml");
      return res.status(200).send(answer ? `<Response><Message>${xml(answer)}</Message></Response>` : "<Response></Response>");
    }

    const mappedStatus = mapTwilioMessageStatus(body.MessageStatus || body.SmsStatus || body.Status);
    if (!mappedStatus) return res.status(200).send("IGNORED");

    const errorCode = String(body.ErrorCode || "").trim();
    const errorMessage = String(body.ErrorMessage || "").trim();
    const providerError = errorCode || errorMessage ? [errorCode, errorMessage].filter(Boolean).join(": ") : null;

    await db.none(
      `
      update church_message_log
      set
        status=$2,
        provider_error=case when $3::text is null then provider_error else $3 end
      where provider_message_id=$1
      `,
      [messageSid, mappedStatus, providerError]
    );

    return res.status(200).send("OK");
  } catch (err) {
    console.error("[webhooks/twilio/messages] server error", err?.message || err, err?.stack);
    return res.status(500).send("server error");
  }
});

export async function handlePayfastItn(req, res) {
  return res.status(410).send("PayFast webhooks are retired. Use Paystack webhooks.");
}

router.post("/payfast/itn", payfastItnRawParser, handlePayfastItn);
router.post("/payfast/subscription", payfastItnRawParser, handlePayfastItn);

// WAPPoint card machines: the signed result of a card-machine gift (routes.card-machine.js)
router.post("/paycloud", paycloudRawParser, handlePaycloudNotice);

router.post("/paystack", paystackRawParser, async (req, res) => {
  try {
    const rawBody = toRawBody(req.rawBody) || toRawBody(req.body);
    const signature = String(req.headers?.["x-paystack-signature"] || "").trim();
    if (!signature) {
      return res.status(400).send("missing signature");
    }

    const queued = await enqueueWebhookInbox({
      provider: "paystack",
      endpoint: req.originalUrl || req.path || "/webhooks/paystack",
      headers: req.headers,
      rawBody,
      query: req.query || {},
      body: req.body,
    });

    const processInline = parseBool(process.env.WEBHOOK_INBOX_PROCESS_INLINE, true);
    if (processInline && queued?.row?.id) {
      await processWebhookInboxById(queued.row.id, { provider: "paystack" });
    }

    return res.status(200).send("OK");
  } catch (err) {
    const statusCode = Number(err?.statusCode || 500);
    if (statusCode >= 400 && statusCode < 500) {
      return res.status(statusCode).send(String(err?.publicMessage || err?.message || "invalid webhook"));
    }
    console.error("[webhooks/paystack] server error", err?.message || err, err?.stack);
    return res.status(500).send("server error");
  }
});

// Resend tells us when an email bounced or was marked as spam. Signed (Svix); unsigned calls are refused, and with no
// secret configured the endpoint stays shut rather than trusting anyone who finds the URL.
router.post("/resend", paystackRawParser, async (req, res) => {
  try {
    const rawBody = toRawBody(req.rawBody) || toRawBody(req.body);
    const eventId = String(req.headers?.["svix-id"] || "").trim();
    const verdict = verifyResendWebhookSignature({
      secret: process.env.RESEND_WEBHOOK_SECRET,
      id: eventId,
      timestamp: req.headers?.["svix-timestamp"],
      signature: req.headers?.["svix-signature"],
      rawBody,
    });
    if (!verdict.ok) {
      if (verdict.reason === "secret_missing") return res.status(503).send("webhook not configured");
      return res.status(400).send("invalid signature");
    }
    let event = null;
    try {
      event = JSON.parse(rawBody);
    } catch (_err) {
      return res.status(400).send("invalid payload");
    }
    const result = await recordResendWebhookEvent({ eventId, event });
    if (result.recorded) console.log("[webhooks/resend] recorded", { type: event?.type, recorded: result.recorded });
    return res.status(200).send("OK");
  } catch (err) {
    console.error("[webhooks/resend] server error", err?.message || err);
    return res.status(500).send("server error");
  }
});

export default router;
