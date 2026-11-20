// A church that is close to, or past, the number of members its plan is for (founder 2026-11-20: "are tiers capped to
// members that they're have to upgrade" -> "what do you think?" -> "yes build it"). The limit is a prompt, not a wall:
// the church's admins are told in the portal, and Churpay's owner and the church's rep are told in the CRM, once at
// 80% and once when the plan is outgrown. The words live here so they can be tested without a database.
import { db } from "./db.js";
import { createNotification } from "./notifications.js";

export const MEMBER_LIMIT_WARN_AT = 0.8;
export const MEMBER_LIMIT_GRACE_DAYS = 30;

const day = (d) => new Date(d).toLocaleDateString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "long" });

/** What the church's admins read. `stage` is NEAR (80%) or OUTGROWN. */
export function memberLimitChurchNotice({ stage, tierLabel, count, max, upgradeTo, graceEndsAt }) {
  if (stage === "OUTGROWN") {
    return {
      title: `You have outgrown ${tierLabel}`,
      body: `${count} members. ${tierLabel} is for up to ${max}. Move to ${upgradeTo}${graceEndsAt ? ` by ${day(graceEndsAt)}` : ""} to keep adding members. Visitors and check-ins are never stopped.`,
    };
  }
  return {
    title: `Close to the ${tierLabel} limit`,
    body: `${count} of ${max} members. ${upgradeTo} is the next plan when you pass ${max}.`,
  };
}

/** What Churpay's owner and the church's rep read in the CRM. */
export function memberLimitSalesNotice({ stage, churchName, tierLabel, count, max, upgradeTo }) {
  return stage === "OUTGROWN"
    ? { title: `${churchName} has outgrown ${tierLabel}`, body: `${count} members, ${tierLabel} is for up to ${max}. Ready for ${upgradeTo}.` }
    : { title: `${churchName} is close to its ${tierLabel} limit`, body: `${count} of ${max} members. Next plan: ${upgradeTo}.` };
}

/** Tell the church and the sales side. Never throws: a notice that fails must not stop a person being added. */
export async function sendMemberLimitNotices({ churchId, stage, capacity, graceEndsAt = null }) {
  try {
    const church = await db.oneOrNone("select id, name from churches where id = $1", [churchId]);
    if (!church) return;
    const facts = {
      stage, churchName: church.name, tierLabel: capacity.tierLabel, count: capacity.count, max: capacity.limit?.max,
      upgradeTo: capacity.limit?.upgradeTo || "the next plan", graceEndsAt,
    };
    const forChurch = memberLimitChurchNotice(facts);
    const admins = await db.manyOrNone(
      `select id from members where church_id = $1 and deleted_at is null and login_disabled_at is null
          and coalesce(account_type, 'PERSONAL') <> 'DEVICE' and lower(coalesce(role, 'member')) in ('admin', 'owner') limit 12`,
      [churchId]
    );
    for (const admin of admins) {
      await createNotification({ churchId, memberId: admin.id, type: stage === "OUTGROWN" ? "MEMBER_LIMIT_OUTGROWN" : "MEMBER_LIMIT_NEAR", title: forChurch.title, body: forChurch.body, data: { churchId, count: capacity.count, max: capacity.limit?.max } })
        .catch((err) => console.error("[member-limit] church notice failed", err?.message || err));
    }
    const forSales = memberLimitSalesNotice(facts);
    const lead = await db.oneOrNone("select id, lower(owner_email) as owner from sales_leads where church_id = $1 order by created_at asc limit 1", [churchId]).catch(() => null);
    const owners = await db.manyOrNone("select lower(email) as email from super_admin_credentials where upper(coalesce(super_role, '')) = 'OWNER'").catch(() => []);
    const to = [...new Set([lead?.owner, ...owners.map((o) => o.email)].filter(Boolean))];
    for (const email of to) {
      await db.none(
        `insert into sales_notifications (recipient_email, kind, lead_id, title, body, actor_email) values ($1, 'UPGRADE', $2, $3, $4, 'system')`,
        [email, lead?.id || null, forSales.title.slice(0, 200), forSales.body.slice(0, 400)]
      ).catch((err) => console.error("[member-limit] sales notice failed", err?.message || err));
    }
  } catch (err) {
    console.error("[member-limit] notices failed", err?.message || err);
  }
}
