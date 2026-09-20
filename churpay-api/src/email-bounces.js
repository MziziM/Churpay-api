import crypto from "node:crypto";
import { db } from "./db.js";

// Resend signs its webhooks the Svix way: HMAC-SHA256 over "<id>.<timestamp>.<raw body>" with the base64 part of
// the endpoint's "whsec_…" secret. Anything unsigned, stale or mismatched is refused: a forged bounce would put a
// false alarm in front of the owner.
const SIGNATURE_TOLERANCE_SECONDS = 5 * 60;
const PAYOUT_NOTICE_SUBJECT = /paid into your account|payout/i;

function normalize(value) {
  return String(value || "").trim();
}

function safeEqual(a, b) {
  const left = Buffer.from(String(a));
  const right = Buffer.from(String(b));
  return left.length === right.length && crypto.timingSafeEqual(left, right);
}

export function verifyResendWebhookSignature({ secret, id, timestamp, signature, rawBody, now = Date.now() } = {}) {
  const key = normalize(secret);
  if (!key) return { ok: false, reason: "secret_missing" };
  if (!normalize(id) || !normalize(timestamp) || !normalize(signature)) return { ok: false, reason: "headers_missing" };
  const seconds = Number(timestamp);
  if (!Number.isFinite(seconds) || Math.abs(now / 1000 - seconds) > SIGNATURE_TOLERANCE_SECONDS) {
    return { ok: false, reason: "timestamp_out_of_range" };
  }
  const keyBytes = Buffer.from(key.startsWith("whsec_") ? key.slice(6) : key, "base64");
  const expected = crypto.createHmac("sha256", keyBytes).update(`${id}.${timestamp}.${rawBody}`).digest("base64");
  const offered = normalize(signature)
    .split(/\s+/)
    .map((part) => part.split(","))
    .filter(([version, value]) => version === "v1" && value)
    .map(([, value]) => value);
  return offered.some((value) => safeEqual(value, expected)) ? { ok: true } : { ok: false, reason: "signature_mismatch" };
}

function bounceReason(data = {}) {
  const bounce = data.bounce || {};
  const kind = [normalize(bounce.type), normalize(bounce.subType)].filter(Boolean).join(" / ");
  return [normalize(bounce.message), kind].filter(Boolean).join(" · ").slice(0, 1000) || null;
}

// Only the two events that mean "this address is not getting our mail". Delays sort themselves out or end in a bounce.
export async function recordResendWebhookEvent({ eventId, event = {} } = {}) {
  const type = normalize(event.type).toLowerCase();
  const eventType = type === "email.bounced" ? "BOUNCED" : type === "email.complained" ? "COMPLAINED" : "";
  if (!eventType) return { recorded: 0, ignored: type || "unknown" };
  const data = event.data || {};
  const recipients = (Array.isArray(data.to) ? data.to : [data.to]).map((item) => normalize(item).toLowerCase()).filter(Boolean);
  let recorded = 0;
  for (const [index, email] of recipients.entries()) {
    const row = await db.oneOrNone(
      `
      insert into email_bounces (email, event_type, reason, subject, provider, provider_email_id, provider_event_id, occurred_at)
      values ($1, $2, $3, $4, 'resend', $5, $6, coalesce($7::timestamptz, now()))
      on conflict (provider, provider_event_id) do nothing
      returning id
      `,
      [
        email,
        eventType,
        eventType === "COMPLAINED" ? "The reader marked this email as spam" : bounceReason(data),
        normalize(data.subject).slice(0, 500) || null,
        normalize(data.email_id) || null,
        recipients.length > 1 ? `${eventId}:${index}` : eventId,
        normalize(event.created_at) || null,
      ]
    );
    if (row) recorded += 1;
  }
  return { recorded };
}

// Open bounces, one line per address: the latest event, how many times it has happened, and whose address it is.
export async function listOpenEmailBounces({ limit = 100 } = {}) {
  const rows = await db.any(
    `
    with open as (
      select distinct on (lower(b.email))
        b.id, lower(b.email) as email, b.event_type, b.reason, b.subject, b.occurred_at,
        count(*) over (partition by lower(b.email))::int as times
      from email_bounces b
      where b.resolved_at is null
      order by lower(b.email), b.occurred_at desc
    )
    select
      o.id,
      o.email,
      o.event_type as "eventType",
      o.reason,
      o.subject,
      o.occurred_at as "occurredAt",
      o.times,
      coalesce(cc.id, mm.church_id) as "churchId",
      coalesce(cc.name, mm.name) as "churchName",
      case when cc.id is not null then 'Church contact' else mm.role end as "whose",
      pp.id as "payoutId"
    from open o
    left join lateral (
      select c.id, c.name
      from churches c
      where lower(coalesce(c.contact_email, '')) = o.email
         or exists (select 1 from unnest(coalesce(c.payout_email_recipients, '{}'::text[])) r where lower(btrim(r)) = o.email)
      order by c.created_at asc
      limit 1
    ) cc on true
    left join lateral (
      select m.church_id, c2.name, m.role
      from members m
      join churches c2 on c2.id = m.church_id
      where lower(coalesce(m.email, '')) = o.email
      order by (lower(coalesce(m.role, '')) = 'admin') desc, m.created_at asc
      limit 1
    ) mm on true
    left join lateral (
      select p.id
      from church_payouts p
      where p.church_id = coalesce(cc.id, mm.church_id)
        and p.created_at <= o.occurred_at
      order by p.created_at desc
      limit 1
    ) pp on true
    order by o.occurred_at desc
    limit $1
    `,
    [Math.min(Math.max(Number(limit) || 100, 1), 500)]
  );
  return rows.map((row) => ({ ...row, payoutId: PAYOUT_NOTICE_SUBJECT.test(row.subject || "") ? row.payoutId : null }));
}

// "Fixed" is about the address, not one event: every open row for it closes together.
export async function resolveEmailBounce({ id, resolvedBy = null } = {}) {
  const target = await db.oneOrNone("select lower(email) as email from email_bounces where id = $1", [id]);
  if (!target) return null;
  const rows = await db.any(
    "update email_bounces set resolved_at = now(), resolved_by = $2 where lower(email) = $1 and resolved_at is null returning id",
    [target.email, normalize(resolvedBy) || null]
  );
  return { email: target.email, resolved: rows.length };
}
