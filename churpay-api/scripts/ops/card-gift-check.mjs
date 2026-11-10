// READ-ONLY. Where did a card-machine gift go, and why is it not in the giver's app? (founder 2026-11-10: "I gave on a
// POS, not showing"). Lists the last card gifts started on Churpay's card-machine app, what each was named with, its
// status, whether it became a received gift, and whether the app account with the given number would see it. Also lists
// sales the machine's own WAPPoint screen took that never came through Churpay's app (they carry no name).
// Shows only the last 4 digits of phone numbers and no emails.
//
//   … card-gift-check.mjs 0658760444 [--days=2] [--app]   the number your app signs in with; --app also asks the API what the app gets
// (run as: node --env-file=/etc/churpay/churpay-api.env scripts/ops/card-gift-check.mjs …)
import { db } from "../../src/db.js";

const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).trim();
const first = String(process.argv[2] || "");
const days = Number(arg("days")) || 2;
const key = (v) => { const d = String(v || "").replace(/\D/g, ""); if (/^27\d{9}$/.test(d)) return d.slice(2); if (/^0\d{9}$/.test(d)) return d.slice(1); return d; };
const mine = first.startsWith("--") ? "" : key(first);
const last4 = (v) => { const d = String(v || "").replace(/\D/g, ""); return d ? `…${d.slice(-4)}` : "none"; };
const when = (d) => (d ? new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" }) : "-");

try {
  let me = [];
  if (mine) {
    me = await db.manyOrNone(
      `select m.id, m.full_name, m.role, c.name as church, m.email is not null and m.email <> '' as has_email
         from members m left join churches c on c.id = m.church_id
        where m.deleted_at is null and right(regexp_replace(coalesce(m.phone,''), '\\D', '', 'g'), 9) = $1`,
      [mine.slice(-9)]
    );
    console.log(`App accounts with …${mine.slice(-4)}: ${me.map((m) => `${m.full_name} (${m.role || "member"}, ${m.church || "no church"})`).join("; ") || "none"}`);
  }
  const ids = me.map((m) => m.id);
  const rows = await db.manyOrNone(
    `select pi.id, pi.created_at, pi.amount, upper(coalesce(pi.status,'PENDING')) as status, c.name as church, coalesce(c.is_demo,false) as demo,
            pi.payer_type, pi.payer_phone, pi.payer_email is not null and pi.payer_email <> '' as has_email,
            pi.metadata->>'memberId' as member_id, pi.metadata->>'route' as route, coalesce((pi.metadata->>'withoutName')::boolean,false) as without_name,
            pi.metadata->'terminal' as terminal,
            exists (select 1 from transactions t where t.payment_intent_id = pi.id) as received,
            (select v.linked_member_pk::text from members v where v.id::text = pi.metadata->>'memberId') as linked_to
       from payment_intents pi join churches c on c.id = pi.church_id
      where pi.source = 'CARD_MACHINE' and pi.created_at > now() - ($1 || ' days')::interval
      order by pi.created_at desc limit 25`,
    [String(days)]
  );
  console.log(`\nCard gifts started on Churpay's card-machine app, last ${days} day(s): ${rows.length}`);
  for (const r of rows) {
    const named = r.without_name ? "given without a name" : r.member_id ? `picked as a member${r.linked_to ? " (visitor row linked to a home record)" : ""}` : `visitor, phone ${last4(r.payer_phone)}${r.has_email ? ", email given" : ""}`;
    const sees = !mine ? "" : (key(r.payer_phone) === mine || ids.includes(r.member_id) || ids.includes(r.linked_to)) ? " → YOUR app sees it" : " → not linked to your number";
    const t = r.terminal && typeof r.terminal === "object" ? ` · machine said ${r.terminal.type || r.terminal.result || r.terminal.status || r.terminal.resultCode || JSON.stringify(r.terminal).slice(0, 60)}` : " · no answer from the machine yet";
    console.log(`- ${when(r.created_at)} · R${Number(r.amount).toFixed(2)} · ${r.church}${r.demo ? " (demo)" : ""} · ${r.status}${r.received ? " · received gift" : " · not a received gift yet"} · ${r.route || "route ?"}${t} · ${named}${sees}`);
  }
  const loose = await db.manyOrNone(
    `select w.occurred_at, w.amount, w.approved, w.card_last4, c.name as church
       from wappoint_transactions w left join churches c on c.id = w.church_id
      where w.payment_intent_id is null and coalesce(w.occurred_at, w.first_seen_at) > now() - ($1 || ' days')::interval
      order by coalesce(w.occurred_at, w.first_seen_at) desc limit 15`,
    [String(days)]
  ).catch(() => []);
  console.log(`\nSales on the machine's own WAPPoint screen, not through Churpay's app (no name, can't reach an app): ${loose.length}`);
  for (const w of loose) console.log(`- ${when(w.occurred_at)} · R${Number(w.amount || 0).toFixed(2)} · ${w.church || "church ?"} · ${w.approved ? "approved" : "not approved"} · card …${w.card_last4 || "?"}`);

  // --app: ask this server's own API for the history exactly as the phone does (GET only) and show the newest gifts
  if (process.argv.includes("--app") && me.length) {
    const { signUserToken } = await import("../../src/auth.js");
    const port = process.env.PORT || 8080;
    for (const m of me) {
      const token = await signUserToken({ id: m.id });
      const res = await fetch(`http://127.0.0.1:${port}/api/churches/me/transactions?limit=100`, { headers: { authorization: `Bearer ${token}` } });
      const body = await res.json().catch(() => ({}));
      const list = Array.isArray(body.transactions) ? body.transactions : [];
      console.log(`\nWhat ${m.full_name}'s app gets (HTTP ${res.status}${body.error ? `, error: ${body.error}` : ""}): ${list.length} gifts, newest first`);
      for (const t of list.slice(0, 8)) console.log(`- ${when(t.createdAt)} · R${Number(t.amount || 0).toFixed(2)} · ${t.churchName || "?"} · ${t.status} · ${t.channel || t.provider || ""}`);
    }
  }
} finally {
  await db.close?.();
}
