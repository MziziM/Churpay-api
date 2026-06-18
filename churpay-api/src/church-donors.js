import { db } from "./db.js";

const EXTERNAL_DONOR_SOURCES = new Set(["PUBLIC_GIVE", "SHARE_LINK", "EXTERNAL_GIVE"]);
const EXTERNAL_DONOR_PAYER_TYPES = new Set(["visitor", "on_behalf", "donor"]);

function normalizeText(value, max = 255) {
  const text = String(value || "").trim();
  return text ? text.slice(0, max) : "";
}

function normalizeEmail(value) {
  const email = normalizeText(value, 320).toLowerCase();
  if (!email) return "";
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) ? email : "";
}

function normalizePhone(value) {
  const phone = normalizeText(value, 32).replace(/\s+/g, "");
  if (!phone) return "";
  return /^[+\d][\d-]{6,20}$/.test(phone) ? phone : "";
}

function normalizeSource(value) {
  return normalizeText(value, 80).toUpperCase();
}

function normalizeAmount(value) {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) return 0;
  return Number((Math.round(n * 100) / 100).toFixed(2));
}

function isRelationMissing(err) {
  return err?.code === "42P01";
}

function isUniqueViolation(err) {
  return err?.code === "23505";
}

export function shouldTrackExternalDonorIntent(intent) {
  const source = normalizeSource(intent?.source);
  const payerType = String(intent?.payer_type || "").trim().toLowerCase();
  if (payerType === "anonymous" || payerType === "unattributed") return false;
  return EXTERNAL_DONOR_SOURCES.has(source) || EXTERNAL_DONOR_PAYER_TYPES.has(payerType);
}

export async function upsertChurchDonor(
  {
    churchId,
    payerName,
    payerEmail,
    payerPhone,
    amount = null,
    paymentIntentId = null,
    transactionId = null,
    source = null,
  } = {},
  executor = db
) {
  const churchIdSafe = normalizeText(churchId, 64);
  const email = normalizeEmail(payerEmail);
  const phone = normalizePhone(payerPhone);
  const fullName = normalizeText(payerName, 180);
  const sourceCode = normalizeSource(source);
  const amountDelta = normalizeAmount(amount);
  const givingInc = amountDelta > 0 ? 1 : 0;

  if (!churchIdSafe || (!email && !phone)) return null;

  const lookupSql = `
    select id, email, phone
    from church_donors
    where church_id=$1
      and (
        ($2 <> '' and lower(coalesce(email, '')) = $2)
        or ($3 <> '' and coalesce(phone, '') = $3)
      )
    order by
      case when $2 <> '' and lower(coalesce(email, '')) = $2 then 0 else 1 end asc,
      case when $3 <> '' and coalesce(phone, '') = $3 then 0 else 1 end asc,
      updated_at desc
    limit 1
  `;

  const updateSql = `
    update church_donors
    set
      full_name = coalesce(nullif($2, ''), full_name),
      email = case when $3 <> '' then $3 else email end,
      phone = case when $4 <> '' then $4 else phone end,
      giving_count = coalesce(giving_count, 0) + $5,
      total_given_amount = (coalesce(total_given_amount, 0) + $6)::numeric(14,2),
      first_given_at = coalesce(first_given_at, now()),
      last_given_at = case when $5 > 0 then now() else coalesce(last_given_at, now()) end,
      last_payment_intent_id = coalesce($7, last_payment_intent_id),
      last_transaction_id = coalesce($8, last_transaction_id),
      last_source = coalesce(nullif($9, ''), last_source),
      updated_at = now()
    where id = $1
    returning *
  `;

  const updateSafeSql = `
    update church_donors
    set
      full_name = coalesce(nullif($2, ''), full_name),
      giving_count = coalesce(giving_count, 0) + $3,
      total_given_amount = (coalesce(total_given_amount, 0) + $4)::numeric(14,2),
      first_given_at = coalesce(first_given_at, now()),
      last_given_at = case when $3 > 0 then now() else coalesce(last_given_at, now()) end,
      last_payment_intent_id = coalesce($5, last_payment_intent_id),
      last_transaction_id = coalesce($6, last_transaction_id),
      last_source = coalesce(nullif($7, ''), last_source),
      updated_at = now()
    where id = $1
    returning *
  `;

  const insertSql = `
    insert into church_donors (
      church_id,
      full_name,
      email,
      phone,
      first_given_at,
      last_given_at,
      giving_count,
      total_given_amount,
      last_payment_intent_id,
      last_transaction_id,
      last_source,
      created_at,
      updated_at
    ) values (
      $1,
      nullif($2, ''),
      nullif($3, ''),
      nullif($4, ''),
      now(),
      now(),
      $5,
      $6,
      $7,
      $8,
      nullif($9, ''),
      now(),
      now()
    )
    returning *
  `;

  try {
    const existing = await executor.oneOrNone(lookupSql, [churchIdSafe, email, phone]);
    if (existing?.id) {
      try {
        return await executor.one(updateSql, [
          existing.id,
          fullName,
          email,
          phone,
          givingInc,
          amountDelta,
          paymentIntentId,
          transactionId,
          sourceCode,
        ]);
      } catch (err) {
        if (!isUniqueViolation(err)) throw err;
        return executor.one(updateSafeSql, [
          existing.id,
          fullName,
          givingInc,
          amountDelta,
          paymentIntentId,
          transactionId,
          sourceCode,
        ]);
      }
    }

    try {
      return await executor.one(insertSql, [
        churchIdSafe,
        fullName,
        email,
        phone,
        givingInc,
        amountDelta,
        paymentIntentId,
        transactionId,
        sourceCode,
      ]);
    } catch (err) {
      if (!isUniqueViolation(err)) throw err;
      const raced = await executor.oneOrNone(lookupSql, [churchIdSafe, email, phone]);
      if (!raced?.id) throw err;
      return executor.one(updateSafeSql, [
        raced.id,
        fullName,
        givingInc,
        amountDelta,
        paymentIntentId,
        transactionId,
        sourceCode,
      ]);
    }
  } catch (err) {
    if (isRelationMissing(err)) return null;
    throw err;
  }
}
