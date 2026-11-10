// Purchase reminders (finance gaps step 4, founder 2026-11-10): every morning at 07:15 the church office hears about
// a contract whose notice day has come (before it renews or ends), and a supplier document (tax clearance, B-BBEE)
// that expires within 14 days. Each contract is reminded once per end date and each document once.
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { purchaseAccess } from "./routes.purchase.js";
import { contractActBy, SUPPLIER_DOC_KINDS } from "./purchase-rules.js";

const day = (iso) => new Date(String(iso).slice(0, 10) + "T12:00:00").toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric" });

export async function runPurchaseReminders({ db = null, send = sendEmail, today = new Date(Date.now() + 2 * 3600 * 1000).toISOString().slice(0, 10) } = {}) {
  db = db || (await import("./db.js")).db; // loaded when the job runs, so the module can be read without a database
  const contracts = await db.any(
    `select c.id, c.church_id, c.title, c.counterparty, c.kind, c.ends_on::text as ends_on, c.notice_days, c.auto_renews, s.name as supplier_name
       from church_contracts c left join church_suppliers s on s.id = c.supplier_id
      where c.status = 'ACTIVE' and c.ends_on is not null and c.ends_on >= $1::date
        and (c.ends_on - c.notice_days) <= $1::date and c.reminded_for is distinct from c.ends_on`,
    [today]
  );
  const docs = await db.any(
    `select d.id, d.church_id, d.kind, d.expires_on::text as expires_on, s.name as supplier_name
       from church_supplier_documents d join church_suppliers s on s.id = d.supplier_id and s.active
      where d.expires_on is not null and d.expires_on <= $1::date + 14 and d.reminded_at is null`,
    [today]
  );
  const byChurch = new Map();
  for (const c of contracts) (byChurch.get(c.church_id) || byChurch.set(c.church_id, { contracts: [], docs: [] }).get(c.church_id)).contracts.push(c);
  for (const d of docs) (byChurch.get(d.church_id) || byChurch.set(d.church_id, { contracts: [], docs: [] }).get(d.church_id)).docs.push(d);
  const out = { churches: 0, emails: 0, contracts: 0, documents: 0, skipped: 0 };
  for (const [churchId, items] of byChurch) {
    const access = await purchaseAccess(db, churchId).catch(() => ({ state: "UPGRADE" }));
    if (!["INCLUDED", "ADDON", "TRIAL"].includes(access.state)) { out.skipped += 1; continue; }
    const church = await db.oneOrNone("select name from churches where id=$1", [churchId]);
    const office = await db.any(
      `select distinct lower(email) as email, full_name from members
        where church_id=$1 and deleted_at is null and lower(role) in ('admin','finance','accountant') and email is not null and email <> ''`,
      [churchId]
    );
    out.churches += 1;
    const details = [
      ...items.contracts.map((c) => [
        c.title + (c.counterparty || c.supplier_name ? ` · ${c.counterparty || c.supplier_name}` : ""),
        `${c.auto_renews ? "Renews by itself" : "Ends"} on ${day(c.ends_on)} · give notice by ${day(contractActBy(c.ends_on, c.notice_days))}`,
      ]),
      ...items.docs.map((d) => [`${d.supplier_name} · ${SUPPLIER_DOC_KINDS[d.kind] || "Document"}`, `${d.expires_on < today ? "Expired" : "Expires"} on ${day(d.expires_on)} · ask the supplier for a new one`]),
    ];
    const mail = buildBrandedInfoEmail({
      subject: `${church?.name || "Your church"}: ${items.contracts.length ? `${items.contracts.length} contract${items.contracts.length === 1 ? "" : "s"} to act on` : ""}${items.contracts.length && items.docs.length ? " and " : ""}${items.docs.length ? `${items.docs.length} supplier document${items.docs.length === 1 ? "" : "s"} expiring` : ""}`,
      recipientName: church?.name || "Church office",
      headline: "Contracts and supplier documents",
      intro: "These need the church office's attention. Decide whether to renew, give notice or ask the supplier for a new document.",
      statusPill: "Purchase",
      details,
      notes: ["See them in the admin portal under Finance › Purchase › Contracts and Suppliers."],
      actionLabel: "Open Purchase",
      actionUrl: `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/admin/portal#giving/purchase`,
    });
    let sent = false;
    for (const person of office) {
      const ok = await send({ to: person.email, subject: mail.subject, html: mail.html, text: mail.text, idempotencyKey: `purchase-reminders-${churchId}-${today}-${person.email}` })
        .then(() => true).catch((e) => { console.error("[purchase-reminders] email failed", e?.message || e); return false; });
      if (ok) { sent = true; out.emails += 1; }
    }
    // marked only when someone was told, so a church with no office email is tried again tomorrow
    if (sent) {
      if (items.contracts.length) await db.none("update church_contracts set reminded_for = ends_on where id = any($1::uuid[])", [items.contracts.map((c) => c.id)]);
      if (items.docs.length) await db.none("update church_supplier_documents set reminded_at = now() where id = any($1::uuid[])", [items.docs.map((d) => d.id)]);
      out.contracts += items.contracts.length;
      out.documents += items.docs.length;
    }
  }
  return out;
}
