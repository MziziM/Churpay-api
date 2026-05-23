import { db } from "./db.js";
import { createNotification } from "./notifications.js";

const ISSUE_CODE = "WEBHOOK_DEAD_LETTER_THRESHOLD";
const GLOBAL_SCOPE_KEY = "__global__";
const ADMIN_ALERT_ROLES = ["admin", "pastor", "finance", "accountant"];
const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function normalize(value) {
  return String(value || "").trim();
}

function normalizeProvider(value) {
  return normalize(value || "paystack").toLowerCase() || "paystack";
}

function toPositiveInt(value, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(n)));
}

function toSeverity(count, criticalThreshold) {
  return count >= criticalThreshold ? "CRITICAL" : "WARN";
}

function toPayloadObject(rawBody, bodyJson) {
  const raw = normalize(rawBody);
  if (raw) {
    return Object.fromEntries(new URLSearchParams(raw));
  }
  if (bodyJson && typeof bodyJson === "object" && !Array.isArray(bodyJson)) {
    return bodyJson;
  }
  return {};
}

function extractRawError(lastError) {
  const raw = normalize(lastError);
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw);
    if (parsed && typeof parsed === "object") {
      return normalize(parsed.message || parsed.code || raw) || raw;
    }
  } catch (_) {}
  return raw;
}

async function listDeadLetterRows({ provider, windowMinutes, sampleLimit }) {
  return db.manyOrNone(
    `
    select
      id,
      provider,
      provider_event_id as "providerEventId",
      raw_body as "rawBody",
      body_json as "bodyJson",
      last_error as "lastError",
      created_at as "createdAt",
      updated_at as "updatedAt"
    from webhook_inbox
    where provider = $1
      and status = 'DEAD_LETTER'
      and coalesce(updated_at, created_at) >= now() - ($2::int * interval '1 minute')
    order by coalesce(updated_at, created_at) desc
    limit $3
    `,
    [provider, windowMinutes, sampleLimit]
  );
}

async function mapChurchByMPaymentId(values) {
  const mPaymentIds = Array.from(new Set((values || []).map((value) => normalize(value)).filter(Boolean)));
  if (!mPaymentIds.length) return new Map();
  const rows = await db.manyOrNone(
    `
    select m_payment_id as "mPaymentId", church_id as "churchId"
    from payment_intents
    where m_payment_id = any($1::text[])
    `,
    [mPaymentIds]
  );
  return new Map(rows.map((row) => [normalize(row.mPaymentId), normalize(row.churchId)]));
}

async function listChurchAlertRecipients(churchId) {
  if (!UUID_REGEX.test(normalize(churchId))) return [];
  return db.manyOrNone(
    `
    select id
    from members
    where church_id = $1
      and lower(coalesce(role, 'member')) = any($2::text[])
    order by created_at asc
    `,
    [churchId, ADMIN_ALERT_ROLES]
  );
}

function buildScopeAggregates(rows, churchByMPaymentId, { provider, windowMinutes, criticalThreshold }) {
  const byScope = new Map();

  const addToScope = (scopeKey, churchId, row, payload) => {
    const current = byScope.get(scopeKey) || {
      scopeKey,
      churchId: churchId || null,
      count: 0,
      sampleRowIds: [],
      sampleProviderEventIds: [],
      sampleErrors: [],
      windowMinutes,
      provider,
    };
    current.count += 1;
    if (current.sampleRowIds.length < 10) current.sampleRowIds.push(row.id);
    const providerEventId = normalize(row.providerEventId);
    if (providerEventId && current.sampleProviderEventIds.length < 10) current.sampleProviderEventIds.push(providerEventId);
    const err = extractRawError(row.lastError);
    if (err && current.sampleErrors.length < 10) current.sampleErrors.push(err);
    byScope.set(scopeKey, current);
  };

  for (const row of rows) {
    const payload = toPayloadObject(row.rawBody, row.bodyJson);
    const payloadChurchId = normalize(payload.custom_str1);
    const payloadMPaymentId = normalize(payload.m_payment_id);
    const resolvedChurchId =
      (UUID_REGEX.test(payloadChurchId) ? payloadChurchId : null) ||
      (payloadMPaymentId ? churchByMPaymentId.get(payloadMPaymentId) : null) ||
      null;
    if (resolvedChurchId && UUID_REGEX.test(resolvedChurchId)) {
      addToScope(resolvedChurchId, resolvedChurchId, row, payload);
    } else {
      addToScope(GLOBAL_SCOPE_KEY, null, row, payload);
    }
  }

  return Array.from(byScope.values()).map((scope) => ({
    ...scope,
    severity: toSeverity(scope.count, criticalThreshold),
  }));
}

async function loadOpenIncidents(provider) {
  return db.manyOrNone(
    `
    select
      id,
      provider,
      issue_code as "issueCode",
      scope_key as "scopeKey",
      church_id as "churchId",
      status,
      severity,
      details,
      last_notified_at as "lastNotifiedAt",
      notify_count as "notifyCount",
      created_at as "createdAt",
      updated_at as "updatedAt"
    from webhook_alert_incidents
    where provider = $1
      and issue_code = $2
      and status = 'OPEN'
    `,
    [provider, ISSUE_CODE]
  );
}

async function upsertOpenIncident(scope) {
  return db.tx(async (t) => {
    const existing = await t.oneOrNone(
      `
      select
        id,
        provider,
        issue_code as "issueCode",
        scope_key as "scopeKey",
        church_id as "churchId",
        status,
        severity,
        details,
        last_notified_at as "lastNotifiedAt",
        notify_count as "notifyCount",
        created_at as "createdAt",
        updated_at as "updatedAt"
      from webhook_alert_incidents
      where provider = $1
        and issue_code = $2
        and scope_key = $3
        and status = 'OPEN'
      limit 1
      for update
      `,
      [scope.provider, ISSUE_CODE, scope.scopeKey]
    );

    const details = {
      provider: scope.provider,
      issueCode: ISSUE_CODE,
      scopeKey: scope.scopeKey,
      churchId: scope.churchId || null,
      count: scope.count,
      windowMinutes: scope.windowMinutes,
      sampleRowIds: scope.sampleRowIds,
      sampleProviderEventIds: scope.sampleProviderEventIds,
      sampleErrors: scope.sampleErrors,
      updatedAt: new Date().toISOString(),
    };

    if (existing?.id) {
      const row = await t.one(
        `
        update webhook_alert_incidents
        set
          severity = $2,
          details = $3::jsonb,
          last_seen_at = now(),
          updated_at = now()
        where id = $1
        returning
          id,
          provider,
          issue_code as "issueCode",
          scope_key as "scopeKey",
          church_id as "churchId",
          status,
          severity,
          details,
          last_notified_at as "lastNotifiedAt",
          notify_count as "notifyCount",
          created_at as "createdAt",
          updated_at as "updatedAt"
        `,
        [existing.id, scope.severity, JSON.stringify(details)]
      );
      return { created: false, row };
    }

    const inserted = await t.one(
      `
      insert into webhook_alert_incidents (
        provider,
        issue_code,
        scope_key,
        church_id,
        status,
        severity,
        details,
        first_seen_at,
        last_seen_at,
        created_at,
        updated_at
      )
      values (
        $1,$2,$3,$4,'OPEN',$5,$6::jsonb,now(),now(),now(),now()
      )
      returning
        id,
        provider,
        issue_code as "issueCode",
        scope_key as "scopeKey",
        church_id as "churchId",
        status,
        severity,
        details,
        last_notified_at as "lastNotifiedAt",
        notify_count as "notifyCount",
        created_at as "createdAt",
        updated_at as "updatedAt"
      `,
      [scope.provider, ISSUE_CODE, scope.scopeKey, scope.churchId || null, scope.severity, JSON.stringify(details)]
    );
    return { created: true, row: inserted };
  });
}

async function resolveIncident(incident, reason = "below_threshold") {
  await db.none(
    `
    update webhook_alert_incidents
    set
      status = 'RESOLVED',
      details = coalesce(details, '{}'::jsonb) || $2::jsonb,
      resolved_at = coalesce(resolved_at, now()),
      last_seen_at = now(),
      updated_at = now()
    where id = $1
      and status = 'OPEN'
    `,
    [incident.id, JSON.stringify({ resolvedReason: reason, resolvedAt: new Date().toISOString() })]
  );
}

function shouldNotifyIncident(incident, cooldownMinutes) {
  const last = Date.parse(String(incident?.lastNotifiedAt || ""));
  if (!Number.isFinite(last)) return true;
  const cooldownMs = cooldownMinutes * 60 * 1000;
  return Date.now() - last >= cooldownMs;
}

async function markIncidentNotified(incidentId) {
  await db.none(
    `
    update webhook_alert_incidents
    set
      last_notified_at = now(),
      notify_count = coalesce(notify_count, 0) + 1,
      updated_at = now()
    where id = $1
    `,
    [incidentId]
  );
}

async function notifyChurchAdmins(incident, scope, { windowMinutes, count }) {
  const churchId = normalize(scope?.churchId);
  if (!UUID_REGEX.test(churchId)) {
    return { sent: 0, skipped: true, reason: "non_church_scope" };
  }
  const recipients = await listChurchAlertRecipients(churchId);
  if (!recipients.length) {
    return { sent: 0, skipped: true, reason: "no_recipients" };
  }

  let sent = 0;
  const severity = normalize(scope?.severity || "WARN").toUpperCase();
  const title = severity === "CRITICAL" ? "Critical payment webhook alert" : "Payment webhook alert";
  const body =
    severity === "CRITICAL"
      ? `${count} payment webhooks failed in the last ${windowMinutes} minutes. Check Paystack webhook delivery now.`
      : `${count} payment webhooks failed in the last ${windowMinutes} minutes. Please review payment webhook health.`;

  for (const recipient of recipients) {
    try {
      await createNotification({
        churchId,
        memberId: recipient.id,
        type: "PAYMENT_WEBHOOK_ALERT",
        title,
        body,
        data: {
          incidentId: incident.id,
          issueCode: ISSUE_CODE,
          provider: scope.provider,
          severity,
          deadLetterCount: count,
          windowMinutes,
        },
      });
      sent += 1;
    } catch (err) {
      console.error("[jobs] webhook alert notify failed", churchId, recipient.id, err?.message || err);
    }
  }
  if (sent > 0) {
    await markIncidentNotified(incident.id);
  }
  return { sent };
}

export async function runWebhookDeadLetterAlertJobs(options = {}) {
  const provider = normalizeProvider(options.provider || process.env.WEBHOOK_ALERT_PROVIDER || "paystack");
  const windowMinutes = toPositiveInt(
    options.windowMinutes ?? process.env.WEBHOOK_ALERT_WINDOW_MINUTES,
    15,
    { min: 1, max: 24 * 60 }
  );
  const deadLetterThreshold = toPositiveInt(
    options.deadLetterThreshold ?? process.env.WEBHOOK_ALERT_DEAD_LETTER_THRESHOLD,
    5,
    { min: 1, max: 10000 }
  );
  const deadLetterCriticalThreshold = toPositiveInt(
    options.deadLetterCriticalThreshold ?? process.env.WEBHOOK_ALERT_DEAD_LETTER_CRITICAL_THRESHOLD,
    20,
    { min: deadLetterThreshold, max: 100000 }
  );
  const notifyCooldownMinutes = toPositiveInt(
    options.notifyCooldownMinutes ?? process.env.WEBHOOK_ALERT_NOTIFY_COOLDOWN_MINUTES,
    60,
    { min: 1, max: 24 * 60 }
  );
  const sampleLimit = toPositiveInt(
    options.sampleLimit ?? process.env.WEBHOOK_ALERT_SAMPLE_LIMIT,
    200,
    { min: 1, max: 5000 }
  );

  const rows = await listDeadLetterRows({ provider, windowMinutes, sampleLimit });
  const payloadRows = rows.map((row) => toPayloadObject(row.rawBody, row.bodyJson));
  const mPaymentIds = payloadRows.map((payload) => payload?.m_payment_id);
  const churchByMPaymentId = await mapChurchByMPaymentId(mPaymentIds);
  const aggregates = buildScopeAggregates(rows, churchByMPaymentId, {
    provider,
    windowMinutes,
    criticalThreshold: deadLetterCriticalThreshold,
  });

  const activeScopes = new Set();
  const alertsToOpen = [];
  for (const scope of aggregates) {
    if (scope.count < deadLetterThreshold) continue;
    activeScopes.add(scope.scopeKey);
    alertsToOpen.push(scope);
  }

  const result = {
    ok: true,
    provider,
    scannedRows: rows.length,
    threshold: deadLetterThreshold,
    criticalThreshold: deadLetterCriticalThreshold,
    windowMinutes,
    activeScopes: alertsToOpen.length,
    opened: 0,
    updated: 0,
    resolved: 0,
    notified: 0,
  };

  const existingOpen = await loadOpenIncidents(provider);

  for (const scope of alertsToOpen) {
    const upserted = await upsertOpenIncident(scope);
    if (upserted.created) result.opened += 1;
    else result.updated += 1;

    const incident = upserted.row;
    if (!shouldNotifyIncident(incident, notifyCooldownMinutes)) continue;
    const notify = await notifyChurchAdmins(incident, scope, {
      windowMinutes: scope.windowMinutes,
      count: scope.count,
    });
    result.notified += Number(notify.sent || 0);
  }

  for (const incident of existingOpen) {
    if (activeScopes.has(incident.scopeKey)) continue;
    await resolveIncident(incident, "dead_letter_recovered");
    result.resolved += 1;
  }

  return result;
}

export default runWebhookDeadLetterAlertJobs;
