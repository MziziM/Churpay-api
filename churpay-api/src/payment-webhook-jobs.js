import { processWebhookInboxBatch } from "./payments/webhook-inbox.js";

function parseIntValue(value, fallback, { min = 1 } = {}) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.trunc(n));
}

export async function runWebhookInboxJobs(options = {}) {
  const limit = parseIntValue(options.limit ?? process.env.WEBHOOK_INBOX_BATCH_SIZE, 20);
  const maxAttempts = parseIntValue(options.maxAttempts ?? process.env.WEBHOOK_INBOX_MAX_ATTEMPTS, 8);
  const retryBaseMs = parseIntValue(options.retryBaseMs ?? process.env.WEBHOOK_INBOX_RETRY_BASE_MS, 15000, { min: 1000 });
  const lockTimeoutSeconds = parseIntValue(
    options.lockTimeoutSeconds ?? process.env.WEBHOOK_INBOX_LOCK_TIMEOUT_SECONDS,
    300,
    { min: 30 }
  );
  const provider = String(options.provider || process.env.WEBHOOK_INBOX_PROVIDER || "paystack").trim().toLowerCase() || "paystack";

  return processWebhookInboxBatch({
    provider,
    limit,
    maxAttempts,
    retryBaseMs,
    lockTimeoutSeconds,
  });
}

export default runWebhookInboxJobs;
