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
  res.status(200).json({ ok: true, route: "webhooks/payfast/itn", build: BUILD });
});

router.get("/payfast/subscription", (_req, res) => {
  res.status(200).json({ ok: true, route: "webhooks/payfast/subscription", build: BUILD });
});

export async function handlePayfastItn(req, res) {
  try {
    const rawBody = toRawBody(req.rawBody) || toRawBody(req.body);
    const params = parseItnParams(rawBody);
    const signature = String(params?.signature || "").trim();
    if (!signature) {
      return res.status(400).send("missing signature");
    }

    const queued = await enqueueWebhookInbox({
      provider: "payfast",
      endpoint: req.originalUrl || req.path || "/webhooks/payfast/itn",
      headers: req.headers,
      rawBody,
      query: req.query || {},
      body: req.body,
    });

    const processInline = parseBool(process.env.WEBHOOK_INBOX_PROCESS_INLINE, true);
    if (processInline && queued?.row?.id) {
      // Best-effort low-latency processing; periodic job loop handles retries.
      await processWebhookInboxById(queued.row.id, { provider: "payfast" });
    }

    return res.status(200).send("OK");
  } catch (err) {
    const statusCode = Number(err?.statusCode || 500);
    if (statusCode >= 400 && statusCode < 500) {
      return res.status(statusCode).send(String(err?.publicMessage || err?.message || "invalid webhook"));
    }
    console.error("[webhooks/payfast/itn] server error", err?.message || err, err?.stack);
    return res.status(500).send("server error");
  }
}

router.post("/payfast/itn", payfastItnRawParser, handlePayfastItn);
router.post("/payfast/subscription", payfastItnRawParser, handlePayfastItn);

export default router;
