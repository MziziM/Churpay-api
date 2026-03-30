const EXPO_PUSH_URL = "https://exp.host/--/api/v2/push/send";
const EXPO_RECEIPTS_URL = "https://exp.host/--/api/v2/push/getReceipts";
const MAX_EXPO_MESSAGES_PER_REQUEST = 100;
const MAX_EXPO_RECEIPTS_PER_REQUEST = 300;

function chunk(array, size) {
  const out = [];
  for (let i = 0; i < array.length; i += size) out.push(array.slice(i, i + size));
  return out;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function isExpoPushToken(token) {
  const t = String(token || "").trim();
  if (!t) return false;
  // Common formats:
  // - ExponentPushToken[xxxxxxxxxxxxxxxxxxxxxx]
  // - ExpoPushToken[xxxxxxxxxxxxxxxxxxxxxx]
  return /^(ExponentPushToken|ExpoPushToken)\[[^\]]+\]$/.test(t);
}

export function getPushProvider() {
  const provider = String(process.env.PUSH_PROVIDER || "").trim().toLowerCase();
  if (provider === "expo") return "expo";
  return "log";
}

function isInvalidTokenError(value) {
  const message = String(value || "").trim().toLowerCase();
  if (!message) return false;
  return message.includes("notregistered") || message.includes("device") || message.includes("invalid");
}

function isRetryableReceiptError(value) {
  const message = String(value || "").trim().toLowerCase();
  if (!message) return false;
  return (
    message.includes("message rate exceeded") ||
    message.includes("service unavailable") ||
    message.includes("temporarily unavailable") ||
    message.includes("too many requests")
  );
}

function dedupeStrings(values = []) {
  const seen = new Set();
  const out = [];
  for (const value of values) {
    const token = String(value || "").trim();
    if (!token || seen.has(token)) continue;
    seen.add(token);
    out.push(token);
  }
  return out;
}

async function fetchExpoPushReceipts({
  headers,
  ticketIds = [],
  ticketTokenMap = new Map(),
  attempts = 2,
  delayMs = 1500,
}) {
  const pending = new Set(ticketIds.filter((id) => String(id || "").trim()));
  const receiptFailures = [];
  const receiptTransportFailures = [];
  const receiptOkTicketIds = new Set();
  const invalidTokens = [];
  let retryable = false;

  for (let attempt = 0; attempt < attempts && pending.size > 0; attempt += 1) {
    if (attempt > 0) await sleep(delayMs);
    const idsForAttempt = Array.from(pending);

    for (const batch of chunk(idsForAttempt, MAX_EXPO_RECEIPTS_PER_REQUEST)) {
      let response;
      let json;
      try {
        response = await fetch(EXPO_RECEIPTS_URL, {
          method: "POST",
          headers,
          body: JSON.stringify({ ids: batch }),
        });
        json = await response.json().catch(() => null);
      } catch (err) {
        receiptTransportFailures.push({
          status: null,
          retryable: true,
          message: String(err?.message || "expo_receipt_request_failed"),
          batchSize: batch.length,
        });
        retryable = true;
        continue;
      }

      if (!response.ok) {
        const message =
          String(json?.errors?.[0]?.message || json?.message || `expo_receipt_http_${response.status}`) ||
          `expo_receipt_http_${response.status}`;
        const batchRetryable = response.status >= 500 || response.status === 429 || response.status === 408;
        receiptTransportFailures.push({
          status: response.status,
          retryable: batchRetryable,
          message,
          batchSize: batch.length,
        });
        if (batchRetryable) retryable = true;
        continue;
      }

      const data = json?.data && typeof json.data === "object" ? json.data : {};
      for (const ticketId of batch) {
        const receipt = data?.[ticketId];
        if (!receipt || typeof receipt !== "object") continue;
        pending.delete(ticketId);

        if (receipt.status === "ok") {
          receiptOkTicketIds.add(ticketId);
          continue;
        }
        if (receipt.status !== "error") continue;

        const details = receipt.details || {};
        const detailError = String(details.error || "").trim();
        const message = String(receipt.message || detailError || "expo_receipt_error").trim();
        const normalizedError = String(detailError || message).toLowerCase();
        const token = ticketTokenMap.get(ticketId) || null;

        if (token && isInvalidTokenError(normalizedError)) invalidTokens.push(token);
        if (isRetryableReceiptError(normalizedError)) retryable = true;

        receiptFailures.push({
          ticketId,
          token,
          error: detailError || null,
          message,
          details: details && typeof details === "object" ? details : null,
        });
      }
    }
  }

  return {
    receiptFailures,
    receiptTransportFailures,
    receiptOkCount: receiptOkTicketIds.size,
    pendingReceiptCount: pending.size,
    invalidTokens: dedupeStrings(invalidTokens),
    retryable,
  };
}

export async function sendExpoPushMessages(messages) {
  const provider = getPushProvider();
  if (provider !== "expo") {
    console.log("[push/log]", messages);
    return {
      ok: true,
      provider,
      skipped: true,
      reason: "PUSH_PROVIDER_LOG",
      tickets: [],
      invalidTokens: [],
      acceptedCount: 0,
      failedCount: 0,
      transportFailures: [],
    };
  }

  const accessToken = String(process.env.EXPO_ACCESS_TOKEN || "").trim();
  const headers = {
    Accept: "application/json",
    "Accept-Encoding": "gzip, deflate",
    "Content-Type": "application/json",
  };
  if (accessToken) headers.Authorization = `Bearer ${accessToken}`;

  const invalidTokens = [];
  const tickets = [];
  const transportFailures = [];
  const ticketIds = [];
  const ticketTokenMap = new Map();
  let acceptedCount = 0;
  let ticketFailedCount = 0;

  for (const batch of chunk(messages, MAX_EXPO_MESSAGES_PER_REQUEST)) {
    let response;
    let json;
    try {
      response = await fetch(EXPO_PUSH_URL, {
        method: "POST",
        headers,
        body: JSON.stringify(batch),
      });
      json = await response.json().catch(() => null);
    } catch (err) {
      console.error("[push/expo] send failed", err?.message || err);
      transportFailures.push({
        status: null,
        retryable: true,
        message: String(err?.message || "expo_push_request_failed"),
        batchSize: batch.length,
      });
      continue;
    }

    if (!response.ok) {
      console.error("[push/expo] http error", response.status, json || null);
      transportFailures.push({
        status: response.status,
        retryable: response.status >= 500 || response.status === 429 || response.status === 408,
        message:
          String(json?.errors?.[0]?.message || json?.message || `expo_push_http_${response.status}`) ||
          `expo_push_http_${response.status}`,
        batchSize: batch.length,
      });
      continue;
    }

    const data = Array.isArray(json?.data) ? json.data : [];
    for (let i = 0; i < data.length; i += 1) {
      const ticket = data[i] || {};
      tickets.push(ticket);

      if (ticket.status === "ok") {
        acceptedCount += 1;
        const ticketId = String(ticket.id || "").trim();
        const to = String(batch[i]?.to || "").trim();
        if (ticketId) {
          ticketIds.push(ticketId);
          if (to) ticketTokenMap.set(ticketId, to);
        }
      } else if (ticket.status === "error") {
        ticketFailedCount += 1;
        const details = ticket.details || {};
        const err = String(details.error || ticket.message || "").toLowerCase();
        if (isInvalidTokenError(err)) {
          const to = batch[i]?.to;
          if (to) invalidTokens.push(String(to));
        }
      }
    }
  }

  let receiptFailures = [];
  let receiptTransportFailures = [];
  let receiptFailedCount = 0;
  let pendingReceiptCount = 0;
  let deliveryCount = acceptedCount;
  let receiptRetryable = false;

  const checkReceipts = String(process.env.PUSH_EXPO_RECEIPT_CHECK || "1").trim() !== "0";
  if (checkReceipts && ticketIds.length > 0) {
    const attempts = Math.min(Math.max(Number(process.env.PUSH_EXPO_RECEIPT_ATTEMPTS || 2), 1), 5);
    const delayMs = Math.min(Math.max(Number(process.env.PUSH_EXPO_RECEIPT_DELAY_MS || 1500), 250), 5000);
    const receiptResult = await fetchExpoPushReceipts({
      headers,
      ticketIds,
      ticketTokenMap,
      attempts,
      delayMs,
    });
    receiptFailures = receiptResult.receiptFailures || [];
    receiptTransportFailures = receiptResult.receiptTransportFailures || [];
    receiptFailedCount = receiptFailures.length;
    pendingReceiptCount = Number(receiptResult.pendingReceiptCount || 0);
    receiptRetryable = receiptResult.retryable === true;
    if (Array.isArray(receiptResult.invalidTokens) && receiptResult.invalidTokens.length) {
      invalidTokens.push(...receiptResult.invalidTokens);
    }
    // Tickets accepted by Expo but explicitly failed at receipt stage are not delivered.
    deliveryCount = Math.max(acceptedCount - receiptFailedCount, 0);
  }

  const failedCount = ticketFailedCount + transportFailures.length + receiptFailedCount + receiptTransportFailures.length;
  const retryable = transportFailures.some((entry) => entry?.retryable !== false) || receiptRetryable;

  return {
    ok: failedCount === 0,
    provider,
    tickets,
    ticketIds,
    invalidTokens: dedupeStrings(invalidTokens),
    deliveredCount: deliveryCount,
    acceptedCount,
    failedCount,
    ticketFailedCount,
    receiptFailedCount,
    pendingReceiptCount,
    transportFailures,
    receiptFailures,
    receiptTransportFailures,
    retryable,
    skipped: false,
    reason: null,
  };
}
