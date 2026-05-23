import crypto from "node:crypto";
import { db } from "../db.js";
import { applySubscriptionPaymentEvent, buildSubscriptionEventKey } from "../church-subscriptions.js";
import { applyPaymentEvent } from "./apply-payment-event.js";
import { PaymentGatewayFactory } from "./index.js";

const PROCESSABLE_STATUSES = ["PENDING", "RETRY"];
const TERMINAL_STATUSES = new Set(["PROCESSED", "FAILED", "DEAD_LETTER"]);
const RETRYABLE_STATUSES = new Set(["FAILED", "DEAD_LETTER"]);

function normalize(value) {
  return String(value || "").trim();
}

function normalizeProvider(value) {
  return normalize(value || "paystack").toLowerCase() || "paystack";
}

function normalizeStatus(value) {
  return normalize(value).toUpperCase();
}

function toPositiveInt(value, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(n)));
}

function toRawBody(input) {
  if (typeof input === "string") return input;
  if (Buffer.isBuffer(input)) return input.toString("utf8");
  return "";
}

function safeJsonObject(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return {};
  return value;
}

function hashPayload(value) {
  return crypto.createHash("sha256").update(String(value || "")).digest("hex");
}

function dedupeKey({ provider, endpoint, rawBody, query, body }) {
  const compact =
    normalize(rawBody) ||
    JSON.stringify({
      endpoint: normalize(endpoint),
      query: safeJsonObject(query),
      body: safeJsonObject(body),
    });
  return hashPayload(`${normalize(provider).toLowerCase()}|${compact}`);
}

function extractProviderEventId({ provider, rawBody, body }) {
  const providerKey = normalize(provider).toLowerCase();
  if (providerKey === "paystack") {
    const raw = normalize(rawBody) || "";
    const payload = raw ? safeParseJson(raw) : safeJsonObject(body);
    const data = payload?.data && typeof payload.data === "object" ? payload.data : {};
    const reference = normalize(data?.reference);
    const event = normalize(payload?.event);
    return [event || "paystack.event", reference].filter(Boolean).join(":") || null;
  }
  if (providerKey !== "payfast") return null;
  const raw = normalize(rawBody) || "";
  const params = raw ? Object.fromEntries(new URLSearchParams(raw)) : safeJsonObject(body);
  const pfPaymentId = normalize(params?.pf_payment_id);
  if (pfPaymentId) return pfPaymentId;

  const mPaymentId = normalize(params?.m_payment_id);
  const paymentStatus = normalize(params?.payment_status);
  const paymentDate = normalize(params?.payment_date);
  const fallback = [mPaymentId, paymentStatus, paymentDate].filter(Boolean).join(":");
  return fallback || null;
}

function safeParseJson(value) {
  try {
    const parsed = JSON.parse(String(value || ""));
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch (_err) {
    return {};
  }
}

function classifyTerminalError(err) {
  const statusCode = Number(err?.statusCode || err?.status || 500);
  return statusCode >= 400 && statusCode < 500;
}

function nextRetryAt(attemptCount, retryBaseMs) {
  const attempts = Math.max(1, Number(attemptCount || 1));
  const delayMs = retryBaseMs * attempts;
  return new Date(Date.now() + delayMs);
}

function toSerializableError(err) {
  const message = normalize(err?.message || err?.publicMessage || "webhook processing failed");
  const code = normalize(err?.code || "");
  const statusCode = Number(err?.statusCode || err?.status || 500);
  const serialized = {
    message: message || "webhook processing failed",
    code: code || null,
    statusCode: Number.isFinite(statusCode) ? statusCode : 500,
  };
  return serialized;
}

export async function enqueueWebhookInbox(input = {}) {
  const provider = normalizeProvider(input.provider);
  const endpoint = normalize(input.endpoint || "/");
  const rawBody = toRawBody(input.rawBody) || toRawBody(input.body);
  const headers = safeJsonObject(input.headers);
  const query = safeJsonObject(input.query);
  const body = safeJsonObject(input.body);
  const idempotencyKey = dedupeKey({ provider, endpoint, rawBody, query, body });
  const providerEventId = extractProviderEventId({ provider, rawBody, body });

  if (!provider) {
    const err = new Error("provider is required");
    err.statusCode = 400;
    throw err;
  }

  const payloadHash = hashPayload(rawBody || JSON.stringify({ query, body }));
  const inserted = await db.oneOrNone(
    `
    insert into webhook_inbox (
      provider,
      endpoint,
      idempotency_key,
      provider_event_id,
      status,
      payload_hash,
      headers_json,
      query_json,
      body_json,
      raw_body
    )
    values (
      $1,$2,$3,nullif($4,''),'PENDING',$5,$6::jsonb,$7::jsonb,$8::jsonb,$9
    )
    on conflict do nothing
    returning
      id,
      provider,
      endpoint,
      provider_event_id as "providerEventId",
      status,
      attempt_count as "attemptCount",
      created_at as "createdAt",
      updated_at as "updatedAt"
    `,
    [
      provider,
      endpoint,
      idempotencyKey,
      providerEventId,
      payloadHash,
      JSON.stringify(headers),
      JSON.stringify(query),
      JSON.stringify(body),
      rawBody,
    ]
  );

  if (inserted?.id) {
    return { ok: true, queued: true, duplicate: false, row: inserted };
  }

  const existing = await db.oneOrNone(
    `
    select
      id,
      provider,
      endpoint,
      provider_event_id as "providerEventId",
      status,
      attempt_count as "attemptCount",
      created_at as "createdAt",
      updated_at as "updatedAt"
    from webhook_inbox
    where provider=$1 and idempotency_key=$2
    limit 1
    `,
    [provider, idempotencyKey]
  );

  if (existing?.id) {
    return { ok: true, queued: false, duplicate: true, row: existing };
  }

  if (providerEventId) {
    const byProviderEvent = await db.oneOrNone(
      `
      select
        id,
        provider,
        endpoint,
        provider_event_id as "providerEventId",
        status,
        attempt_count as "attemptCount",
        created_at as "createdAt",
        updated_at as "updatedAt"
      from webhook_inbox
      where provider=$1 and provider_event_id=$2
      limit 1
      `,
      [provider, providerEventId]
    );
    if (byProviderEvent?.id) {
      return { ok: true, queued: false, duplicate: true, row: byProviderEvent };
    }
  }

  return { ok: true, queued: false, duplicate: true, row: null };
}

async function markRowProcessed(rowId, { paymentEventId = null, normalizedEvent = null } = {}) {
  await db.none(
    `
    update webhook_inbox
    set
      status='PROCESSED',
      processed_at=now(),
      locked_at=null,
      event_id=$2,
      normalized_event_json=$3::jsonb,
      last_error=null,
      updated_at=now()
    where id=$1
    `,
    [rowId, paymentEventId, JSON.stringify(normalizedEvent || {})]
  );
}

async function markRowFailed(row, err, { retryBaseMs, maxAttempts }) {
  const serialized = toSerializableError(err);
  const terminalClientError = classifyTerminalError(err);
  const attemptCount = Number(row?.attemptCount || 1);
  const shouldRetry = !terminalClientError && attemptCount < maxAttempts;
  const status = terminalClientError ? "DEAD_LETTER" : shouldRetry ? "RETRY" : "FAILED";
  const nextAttemptAt = shouldRetry ? nextRetryAt(attemptCount, retryBaseMs).toISOString() : new Date().toISOString();

  await db.none(
    `
    update webhook_inbox
    set
      status=$2,
      locked_at=null,
      last_error=$3,
      next_attempt_at=$4,
      processed_at=case when $2 in ('FAILED','DEAD_LETTER') then now() else processed_at end,
      updated_at=now()
    where id=$1
    `,
    [row.id, status, JSON.stringify(serialized), nextAttemptAt]
  );

  return { status, shouldRetry };
}

async function pickWebhookRows({ provider, limit, lockTimeoutSeconds }) {
  return db.manyOrNone(
    `
    with picked as (
      select id
      from webhook_inbox
      where
        provider = $1
        and (
          (
            status = any($2::text[])
            and coalesce(next_attempt_at, created_at) <= now()
          )
          or (
            status = 'PROCESSING'
            and locked_at is not null
            and locked_at <= now() - ($4::int * interval '1 second')
          )
        )
      order by created_at asc
      limit $3
      for update skip locked
    )
    update webhook_inbox w
    set
      status='PROCESSING',
      attempt_count=w.attempt_count + 1,
      last_attempted_at=now(),
      locked_at=now(),
      updated_at=now()
    from picked
    where w.id = picked.id
    returning
      w.id,
      w.provider,
      w.endpoint,
      w.status,
      w.attempt_count as "attemptCount",
      w.headers_json as "headersJson",
      w.query_json as "queryJson",
      w.body_json as "bodyJson",
      w.raw_body as "rawBody",
      w.created_at as "createdAt"
    `,
    [provider, PROCESSABLE_STATUSES, limit, lockTimeoutSeconds]
  );
}

async function pickWebhookRowById({ id, provider, lockTimeoutSeconds }) {
  return db.oneOrNone(
    `
    with picked as (
      select id
      from webhook_inbox
      where
        id = $1
        and provider = $2
        and (
          (
            status = any($3::text[])
            and coalesce(next_attempt_at, created_at) <= now()
          )
          or (
            status = 'PROCESSING'
            and locked_at is not null
            and locked_at <= now() - ($4::int * interval '1 second')
          )
        )
      for update skip locked
    )
    update webhook_inbox w
    set
      status='PROCESSING',
      attempt_count=w.attempt_count + 1,
      last_attempted_at=now(),
      locked_at=now(),
      updated_at=now()
    from picked
    where w.id = picked.id
    returning
      w.id,
      w.provider,
      w.endpoint,
      w.status,
      w.attempt_count as "attemptCount",
      w.headers_json as "headersJson",
      w.query_json as "queryJson",
      w.body_json as "bodyJson",
      w.raw_body as "rawBody",
      w.created_at as "createdAt"
    `,
    [id, provider, PROCESSABLE_STATUSES, lockTimeoutSeconds]
  );
}

async function processWebhookRow(row, { gateway, retryBaseMs, maxAttempts }) {
  try {
    const normalizedEvent = await gateway.handleWebhook({
      headers: safeJsonObject(row.headersJson),
      rawBody: row.rawBody || "",
      query: safeJsonObject(row.queryJson),
      body: safeJsonObject(row.bodyJson),
    });
    if (normalizedEvent?.kind === "IGNORED_WEBHOOK") {
      await markRowProcessed(row.id, {
        paymentEventId: null,
        normalizedEvent,
      });
      return {
        succeeded: 1,
        retries: 0,
        failed: 0,
        deadLettered: 0,
        idempotent: 0,
      };
    }
    if (normalizedEvent?.kind === "CHURCH_SUBSCRIPTION_EVENT") {
      await applySubscriptionPaymentEvent({
        churchId: normalizedEvent.churchId,
        eventType: normalizedEvent.eventType,
        planCode: normalizedEvent.planCode || null,
        provider: normalizedEvent.provider || "paystack",
        providerPaymentId: normalizedEvent.providerPaymentId || null,
        providerSubscriptionId: normalizedEvent.providerSubscriptionId || null,
        eventKey:
          normalizedEvent.eventKey ||
          buildSubscriptionEventKey({
            eventType: normalizedEvent.eventType,
            providerPaymentId: normalizedEvent.providerPaymentId || null,
            churchId: normalizedEvent.churchId,
          }),
        payload: normalizedEvent.payload || {},
        actorType: "SYSTEM",
        actorId: null,
        amountCents: normalizedEvent.amountCents || null,
        currency: normalizedEvent.currency || "ZAR",
      });
      await markRowProcessed(row.id, {
        paymentEventId: null,
        normalizedEvent,
      });
      return {
        succeeded: 1,
        retries: 0,
        failed: 0,
        deadLettered: 0,
        idempotent: 0,
      };
    }
    const applied = await applyPaymentEvent(normalizedEvent);
    await markRowProcessed(row.id, {
      paymentEventId: applied?.paymentEventId || null,
      normalizedEvent,
    });
    return {
      succeeded: 1,
      retries: 0,
      failed: 0,
      deadLettered: 0,
      idempotent: applied?.idempotent ? 1 : 0,
    };
  } catch (err) {
    const outcome = await markRowFailed(row, err, { retryBaseMs, maxAttempts });
    return {
      succeeded: 0,
      retries: outcome.status === "RETRY" ? 1 : 0,
      failed: outcome.status === "FAILED" ? 1 : 0,
      deadLettered: outcome.status === "DEAD_LETTER" ? 1 : 0,
      idempotent: 0,
    };
  }
}

export async function processWebhookInboxBatch(options = {}) {
  const provider = normalizeProvider(options.provider || "paystack");
  const limit = Math.max(1, Math.trunc(Number(options.limit || process.env.WEBHOOK_INBOX_BATCH_SIZE || 20)));
  const maxAttempts = Math.max(1, Math.trunc(Number(options.maxAttempts || process.env.WEBHOOK_INBOX_MAX_ATTEMPTS || 8)));
  const retryBaseMs = Math.max(1000, Math.trunc(Number(options.retryBaseMs || process.env.WEBHOOK_INBOX_RETRY_BASE_MS || 15000)));
  const lockTimeoutSeconds = Math.max(
    30,
    Math.trunc(Number(options.lockTimeoutSeconds || process.env.WEBHOOK_INBOX_LOCK_TIMEOUT_SECONDS || 300))
  );

  const rows = await pickWebhookRows({ provider, limit, lockTimeoutSeconds });
  if (!rows.length) {
    return {
      ok: true,
      provider,
      processed: 0,
      succeeded: 0,
      retries: 0,
      failed: 0,
      deadLettered: 0,
      idempotent: 0,
    };
  }

  let succeeded = 0;
  let retries = 0;
  let failed = 0;
  let deadLettered = 0;
  let idempotent = 0;
  const gateway = PaymentGatewayFactory.getByProvider(provider);

  for (const row of rows) {
    const result = await processWebhookRow(row, { gateway, retryBaseMs, maxAttempts });
    succeeded += Number(result.succeeded || 0);
    retries += Number(result.retries || 0);
    failed += Number(result.failed || 0);
    deadLettered += Number(result.deadLettered || 0);
    idempotent += Number(result.idempotent || 0);
  }

  return {
    ok: true,
    provider,
    processed: rows.length,
    succeeded,
    retries,
    failed,
    deadLettered,
    idempotent,
  };
}

export async function processWebhookInboxById(id, options = {}) {
  const rowId = normalize(id);
  if (!rowId) {
    return { ok: false, processed: 0 };
  }

  const rowMeta = await db.oneOrNone("select id, provider, status from webhook_inbox where id=$1 limit 1", [rowId]);
  if (!rowMeta) return { ok: false, processed: 0, reason: "not_found" };
  if (TERMINAL_STATUSES.has(normalize(rowMeta.status).toUpperCase())) {
    return { ok: true, processed: 0, reason: "terminal" };
  }

  const provider = normalizeProvider(rowMeta.provider || options.provider || "paystack");
  const maxAttempts = Math.max(1, Math.trunc(Number(options.maxAttempts || process.env.WEBHOOK_INBOX_MAX_ATTEMPTS || 8)));
  const retryBaseMs = Math.max(1000, Math.trunc(Number(options.retryBaseMs || process.env.WEBHOOK_INBOX_RETRY_BASE_MS || 15000)));
  const lockTimeoutSeconds = Math.max(
    30,
    Math.trunc(Number(options.lockTimeoutSeconds || process.env.WEBHOOK_INBOX_LOCK_TIMEOUT_SECONDS || 300))
  );
  const gateway = PaymentGatewayFactory.getByProvider(provider);

  const row = await pickWebhookRowById({ id: rowId, provider, lockTimeoutSeconds });
  if (!row) {
    return { ok: true, processed: 0, reason: "locked_or_not_due" };
  }

  const result = await processWebhookRow(row, { gateway, retryBaseMs, maxAttempts });
  return {
    ok: true,
    provider,
    processed: 1,
    ...result,
  };
}

export async function listWebhookInboxRows(options = {}) {
  const provider = normalizeProvider(options.provider || "paystack");
  const limit = toPositiveInt(options.limit ?? process.env.WEBHOOK_INBOX_LIST_LIMIT, 50, { min: 1, max: 500 });
  const statusRaw = normalizeStatus(options.status || "");
  const status = statusRaw && statusRaw !== "ALL" ? statusRaw : null;

  return db.manyOrNone(
    `
    select
      id,
      provider,
      endpoint,
      provider_event_id as "providerEventId",
      status,
      attempt_count as "attemptCount",
      next_attempt_at as "nextAttemptAt",
      last_attempted_at as "lastAttemptedAt",
      processed_at as "processedAt",
      locked_at as "lockedAt",
      event_id as "eventId",
      payload_hash as "payloadHash",
      raw_body as "rawBody",
      normalized_event_json as "normalizedEventJson",
      last_error as "lastError",
      created_at as "createdAt",
      updated_at as "updatedAt"
    from webhook_inbox
    where provider = $1
      and ($2::text is null or status = $2::text)
    order by created_at desc
    limit $3
    `,
    [provider, status, limit]
  );
}

export async function getWebhookInboxSummary(options = {}) {
  const provider = normalizeProvider(options.provider || "paystack");
  return db.one(
    `
    select
      $1::text as provider,
      count(*)::int as total,
      count(*) filter (where status = 'PENDING')::int as pending,
      count(*) filter (where status = 'PROCESSING')::int as processing,
      count(*) filter (where status = 'RETRY')::int as retry,
      count(*) filter (where status = 'PROCESSED')::int as processed,
      count(*) filter (where status = 'FAILED')::int as failed,
      count(*) filter (where status = 'DEAD_LETTER')::int as dead_letter,
      min(created_at) filter (where status in ('PENDING', 'PROCESSING', 'RETRY')) as "oldestOpenCreatedAt",
      max(updated_at) as "lastUpdatedAt"
    from webhook_inbox
    where provider = $1
    `,
    [provider]
  );
}

export async function retryWebhookInboxById(id, options = {}) {
  const rowId = normalize(id);
  if (!rowId) {
    const err = new Error("id is required");
    err.statusCode = 400;
    throw err;
  }
  const provider = normalizeProvider(options.provider || "paystack");
  const force = options.force === true;

  const row = await db.oneOrNone(
    `
    update webhook_inbox
    set
      status = 'RETRY',
      next_attempt_at = now(),
      processed_at = null,
      locked_at = null,
      updated_at = now()
    where id = $1
      and provider = $2
      and ($3::boolean = true or status = any($4::text[]))
    returning
      id,
      provider,
      status,
      attempt_count as "attemptCount",
      next_attempt_at as "nextAttemptAt",
      updated_at as "updatedAt"
    `,
    [rowId, provider, force, Array.from(RETRYABLE_STATUSES)]
  );

  if (row) return { ok: true, retried: true, row };

  const existing = await db.oneOrNone(
    `
    select
      id,
      provider,
      status,
      attempt_count as "attemptCount",
      next_attempt_at as "nextAttemptAt",
      updated_at as "updatedAt"
    from webhook_inbox
    where id = $1 and provider = $2
    limit 1
    `,
    [rowId, provider]
  );
  if (!existing) return { ok: false, retried: false, reason: "not_found" };

  return { ok: true, retried: false, reason: "status_not_retryable", row: existing };
}

export async function retryWebhookInboxBatch(options = {}) {
  const provider = normalizeProvider(options.provider || "paystack");
  const limit = toPositiveInt(options.limit ?? process.env.WEBHOOK_INBOX_RETRY_BATCH_LIMIT, 50, { min: 1, max: 500 });
  const statusRaw = normalizeStatus(options.status || "DEAD_LETTER");
  const statuses = statusRaw === "ALL"
    ? ["FAILED", "DEAD_LETTER"]
    : RETRYABLE_STATUSES.has(statusRaw)
    ? [statusRaw]
    : ["DEAD_LETTER"];

  const rows = await db.manyOrNone(
    `
    with picked as (
      select id
      from webhook_inbox
      where provider = $1
        and status = any($2::text[])
      order by updated_at desc
      limit $3
      for update skip locked
    )
    update webhook_inbox w
    set
      status = 'RETRY',
      next_attempt_at = now(),
      processed_at = null,
      locked_at = null,
      updated_at = now()
    from picked
    where w.id = picked.id
    returning
      w.id,
      w.provider,
      w.status,
      w.attempt_count as "attemptCount",
      w.next_attempt_at as "nextAttemptAt",
      w.updated_at as "updatedAt"
    `,
    [provider, statuses, limit]
  );

  return {
    ok: true,
    provider,
    retried: rows.length,
    rows,
    statuses,
  };
}
