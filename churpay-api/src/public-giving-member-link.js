function normalizeEmail(value) {
  const email = String(value || "").trim().toLowerCase();
  if (!email) return "";
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) ? email : "";
}

export function publicGivingPhoneVariants(value) {
  const digits = String(value || "").replace(/\D+/g, "");
  if (!digits) return [];

  const variants = new Set([digits]);
  if (digits.length === 10 && digits.startsWith("0")) variants.add(`27${digits.slice(1)}`);
  if (digits.length === 11 && digits.startsWith("27")) variants.add(`0${digits.slice(2)}`);
  return [...variants];
}

export async function resolveExistingChurchMemberByContact({
  executor,
  churchId,
  payerEmail,
  payerPhone,
} = {}) {
  if (!executor?.manyOrNone || !churchId) return null;

  const email = normalizeEmail(payerEmail);
  const phoneVariants = publicGivingPhoneVariants(payerPhone);
  if (!email && !phoneVariants.length) return null;

  const rows = await executor.manyOrNone(
    `
    select
      id,
      church_id as "churchId",
      full_name as "fullName",
      email,
      phone
    from members
    where church_id = $1
      and (
        ($2 <> '' and lower(trim(coalesce(email, ''))) = $2)
        or (
          cardinality($3::text[]) > 0
          and regexp_replace(coalesce(phone, ''), '[^0-9]', '', 'g') = any($3::text[])
        )
      )
    order by id
    limit 4
    `,
    [String(churchId), email, phoneVariants]
  );

  const uniqueMembers = new Map();
  for (const row of rows || []) {
    const id = String(row?.id || "").trim();
    if (id) uniqueMembers.set(id, row);
  }

  // Conflicting email/phone matches must remain a visitor until a person resolves
  // the ambiguity; silently choosing one would attach a financial record incorrectly.
  return uniqueMembers.size === 1 ? [...uniqueMembers.values()][0] : null;
}
