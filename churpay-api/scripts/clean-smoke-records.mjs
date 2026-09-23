#!/usr/bin/env node
// Lists what smoke-test runs left behind in one church, table by table, and (only when told to) removes exactly those
// rows in one transaction.
//   node scripts/clean-smoke-records.mjs                     list, Great Commission (join code TGCCOC-00001); changes nothing
//   node scripts/clean-smoke-records.mjs --join-code ABC-123 another church
//   node scripts/clean-smoke-records.mjs --samples 5         show up to 5 example rows per table
//   node scripts/clean-smoke-records.mjs --delete --confirm TGCCOC-00001
//                                                            delete them; --confirm must repeat the join code
// A payment attempt is never deleted when a gift, cash count or refund hangs off it.
//
// A row counts as smoke when one of its text columns is written the way the smoke scripts write (scripts/smoke-*):
// starts with "Smoke" as a word ("Smoke Guard", "Smoke Ministry 2026…", "smoke schedule"), starts with smoke- smoke+
// smoke. smoke: or SMOKE-, mentions "ChurPay Smoke" / "Automated smoke" / "smoke test", or is an @example.com address.
// Every table tied to a church (a church_id or organization_id column) is searched.
import { db } from "../src/db.js";

const args = process.argv.slice(2);
const argValue = (name, fallback) => {
  const at = args.indexOf(name);
  return at >= 0 && args[at + 1] ? args[at + 1] : fallback;
};
const joinCode = String(argValue("--join-code", "TGCCOC-00001")).trim().toUpperCase();
const samples = Math.max(0, Math.min(20, Number(argValue("--samples", "3")) || 0));
const deleting = args.includes("--delete");
if (deleting && String(argValue("--confirm", "")).trim().toUpperCase() !== joinCode) {
  console.error(`--delete needs --confirm ${joinCode}`);
  process.exit(2);
}

// Children first where the foreign keys do not cascade; parents cascade the rest (event registrations, ministry roles,
// schedules and terms, expense receipts). Tables not listed here are deleted after these, in any order.
const DELETE_ORDER = [
  "notifications",
  "church_life_audit_logs",
  "church_expense_audit_logs",
  "ministry_schedule_assignments",
  "volunteer_role_terms",
  "ministry_schedules",
  "church_ministry_roles",
  "church_ministries",
  "church_expenses",
  "church_events",
];
// money: only an attempt nothing else points at
const EXTRA_GUARD = {
  payment_intents: `upper(coalesce(status, '')) not in ('PAID', 'SUCCESS', 'COMPLETED')
    and not exists (select 1 from transactions x where x.payment_intent_id = payment_intents.id)
    and not exists (select 1 from cash_batch_items x where x.payment_intent_id = payment_intents.id)
    and not exists (select 1 from cash_deposit_items x where x.payment_intent_id = payment_intents.id)
    and not exists (select 1 from church_event_refund_requests x where x.payment_intent_id = payment_intents.id)`,
};

export const SMOKE_PATTERN = String.raw`^\s*smoke(\s|[-+.:@_]|$)|\mchurpay smoke\M|\mautomated smoke\M|\msmoke (test|apology|assignment|prayer|volunteer|expense|event|schedule|ministry)|@example\.com\s*$`;

const quote = (name) => `"${String(name).replace(/"/g, '""')}"`;

async function main() {
  const church = await db.oneOrNone(
    `select id, name, join_code as "joinCode" from churches where upper(join_code) = $1`,
    [joinCode]
  );
  if (!church) throw new Error(`No church with join code ${joinCode}`);
  console.log(`Church: ${church.name} (${church.joinCode}, ${church.id})`);

  const columns = await db.any(
    `select c.table_name as "table", c.column_name as "column",
            (select string_agg(k.column_name, ',') from information_schema.columns k
              where k.table_schema = 'public' and k.table_name = c.table_name
                and k.column_name in ('church_id', 'organization_id')) as "links"
       from information_schema.columns c
       join information_schema.tables t on t.table_schema = c.table_schema and t.table_name = c.table_name
      where c.table_schema = 'public' and t.table_type = 'BASE TABLE'
        and c.data_type in ('text', 'character varying')
        and c.column_name not in ('church_id', 'organization_id')
        and exists (
          select 1 from information_schema.columns k
           where k.table_schema = 'public' and k.table_name = c.table_name and k.column_name in ('church_id', 'organization_id')
        )
      order by c.table_name, c.ordinal_position`
  );
  const byTable = new Map();
  const churchLink = new Map();
  for (const { table, column, links } of columns) {
    if (!byTable.has(table)) byTable.set(table, []);
    byTable.get(table).push(column);
    const linkCols = String(links || "").split(",").filter(Boolean);
    churchLink.set(table, `(${linkCols.map((col) => `${quote(col)}::text = $1::text`).join(" or ")})`);
  }

  let total = 0;
  const found = [];
  for (const [table, cols] of byTable) {
    const where = cols.map((col) => `${quote(col)} ~* $2`).join(" or ");
    const inChurch = churchLink.get(table);
    const row = await db.one(
      `select count(*)::int as n from ${quote(table)} where ${inChurch} and (${where})`,
      [church.id, SMOKE_PATTERN]
    );
    if (!row.n) continue;
    total += row.n;
    const matchCols = [];
    for (const col of cols) {
      const hit = await db.one(
        `select count(*)::int as n from ${quote(table)} where ${inChurch} and ${quote(col)} ~* $2`,
        [church.id, SMOKE_PATTERN]
      );
      if (hit.n) matchCols.push(`${col}:${hit.n}`);
    }
    const shown = samples
      ? await db.any(
          `select ${cols.slice(0, 4).map(quote).join(", ")} from ${quote(table)}
            where ${inChurch} and (${where}) limit ${samples}`,
          [church.id, SMOKE_PATTERN]
        )
      : [];
    found.push({ table, rows: row.n, matchedOn: matchCols.join(" "), examples: shown, predicate: `${inChurch} and (${where})` });
  }

  for (const item of found.sort((a, b) => b.rows - a.rows)) {
    console.log(`\n${item.table}: ${item.rows} row(s)  [matched on ${item.matchedOn}]`);
    for (const example of item.examples) console.log(`   ${JSON.stringify(example).slice(0, 220)}`);
  }
  if (!deleting) {
    console.log(`\n${total} smoke row(s) in ${found.length} table(s). Nothing was changed.`);
    return;
  }

  const rank = (table) => {
    const at = DELETE_ORDER.indexOf(table);
    return at >= 0 ? at : DELETE_ORDER.length;
  };
  const plan = [...found].sort((a, b) => rank(a.table) - rank(b.table));
  const removed = await db.tx(async (t) => {
    const out = [];
    for (const item of plan) {
      const guard = EXTRA_GUARD[item.table] ? ` and ${EXTRA_GUARD[item.table]}` : "";
      const result = await t.result(`delete from ${quote(item.table)} where ${item.predicate}${guard}`, [church.id, SMOKE_PATTERN]);
      out.push({ table: item.table, found: item.rows, deleted: result.rowCount });
    }
    return out;
  });
  console.log("\nDeleted (one transaction):");
  for (const r of removed) console.log(`  ${r.table}: ${r.deleted} of ${r.found}${r.deleted < r.found ? "  (the rest are kept: something still points at them)" : ""}`);
  console.log(`${removed.reduce((n, r) => n + r.deleted, 0)} row(s) deleted from ${church.name}.`);
}

main()
  .catch((err) => {
    console.error(err?.message || err);
    process.exitCode = 1;
  })
  .finally(() => db.close?.());
