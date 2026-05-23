import express from "express";
import { enqueueWebhookInbox, processWebhookInboxById } from "./payments/webhook-inbox.js";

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

export async function handlePayfastItn(req, res) {
  return res.status(410).send("PayFast webhooks are retired. Use Paystack webhooks.");
}

router.post("/payfast/itn", payfastItnRawParser, handlePayfastItn);
router.post("/payfast/subscription", payfastItnRawParser, handlePayfastItn);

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

export default router;
