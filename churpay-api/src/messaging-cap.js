// Monthly WhatsApp/SMS cap per church (founder 2026-09-24: "cap messages by subscription"). Read-only helpers so
// notifications.js, the messaging router and the visiting flow can all ask the same question without import cycles.
import { db } from "./db.js";
import { isEssentialMessage, resolveAllowance } from "./messaging-pricing.js";

export { ESSENTIAL_MESSAGE_TEMPLATES, isEssentialMessage } from "./messaging-pricing.js";

/** This month's WhatsApp + SMS use against the church's cap. */
export async function messagingCapFor(churchId, client = db) {
  const church = await client.oneOrNone(
    `select platform_fee_tier, messaging_tier, messaging_allowance_override from churches where id = $1`,
    [churchId]
  );
  const allowance = resolveAllowance(church || {});
  const row = await client.oneOrNone(
    `select coalesce(whatsapp_utility_count, 0) + coalesce(whatsapp_marketing_count, 0) + coalesce(sms_count, 0) as used
       from church_message_usage
      where church_id = $1 and period_month = date_trunc('month', now() at time zone 'Africa/Johannesburg')::date`,
    [churchId]
  );
  const used = Number(row?.used || 0);
  return { allowance, used, remaining: Math.max(0, allowance - used), capped: used >= allowance };
}

/** True when a WhatsApp/SMS for this church and template may go out now. Fails open if usage cannot be read. */
export async function mayUseMessagingCredits(churchId, templateKey, client = db) {
  if (!churchId || isEssentialMessage(templateKey)) return true;
  try {
    return !(await messagingCapFor(churchId, client)).capped;
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return true;
    throw err;
  }
}
