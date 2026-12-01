// Bank inbox: statement lines wait here until they are sorted, the church keeps its own categories, and a remembered
// answer ("always Food & hospitality for MAKRO") belongs to the church, not to one browser. Posting still goes through
// POST /admin/statement-imports, which marks the inbox line POSTED by its line key.
import crypto from "node:crypto";

export const DEFAULT_FINANCE_CATEGORIES = {
  EXPENSE: [
    ["Ministry", ["Worship & sound", "Kids church", "Youth", "Outreach", "Missions", "Benevolence", "Communion elements"]],
    ["People", ["Pastor's stipend", "Staff salaries", "Honoraria & guest speakers", "Training"]],
    ["Building", ["Rent & utilities", "Maintenance & repairs", "Security", "Cleaning", "Insurance"]],
    ["Running", ["Bank fees", "Loan repayment", "Airtime & data", "Printing & stationery", "Transport & fuel", "Food & hospitality", "Software & subscriptions", "Conferences & travel", "Refunds", "Other expense"]],
  ],
  INCOME: [
    ["Money in", ["Tithes", "Offering", "Building fund", "Missions", "Rental income", "Grants", "Bank fee refund", "Interest", "Loan received", "Refund received", "Transfers", "Other income"]],
  ],
};

const clean = (value, max = 160) => String(value ?? "").replace(/\s+/g, " ").trim().slice(0, max);
const kindOf = (value) => (String(value || "").trim().toUpperCase() === "INCOME" ? "INCOME" : "EXPENSE");
const money = (value) => {
  const n = Number(String(value ?? "").replace(/[^0-9.-]/g, ""));
  return Number.isFinite(n) ? Math.round(Math.abs(n) * 100) / 100 : 0;
};

/** A statement line's identity: the same line uploaded twice is the same inbox row, whatever it is later sorted as. */
export function statementLineKey(churchId, { date, reference, description, incomeAmount, expenseAmount }) {
  const seed = [churchId, clean(date, 10), clean(reference, 500), clean(description, 1200), money(incomeAmount).toFixed(2), money(expenseAmount).toFixed(2)].join("|");
  return crypto.createHash("sha256").update(seed).digest("hex").slice(0, 32);
}

/** A rule's key: the bank text with long numbers (account and card numbers, dates) taken out, lower case. */
export function statementRuleKey(text) {
  return clean(String(text || "").toLowerCase().replace(/[^a-z0-9& ]+/g, " ").replace(/\b\d{6,}\b/g, " "), 140);
}

export async function listFinanceCategories(db, churchId) {
  let rows = await db.any(
    `select id, kind, group_name as "group", name, active, sort_order as "sortOrder"
       from church_finance_categories where church_id = $1 order by kind, sort_order, lower(name)`,
    [churchId]
  );
  if (!rows.length) {
    // first visit: the church starts from a church-shaped list it can add to
    let order = 0;
    for (const kind of ["EXPENSE", "INCOME"]) {
      for (const [group, names] of DEFAULT_FINANCE_CATEGORIES[kind]) {
        for (const name of names) {
          order += 1;
          await db.none(
            `insert into church_finance_categories (church_id, kind, group_name, name, sort_order)
             values ($1,$2,$3,$4,$5) on conflict do nothing`,
            [churchId, kind, group, name, order]
          );
        }
      }
    }
    rows = await db.any(
      `select id, kind, group_name as "group", name, active, sort_order as "sortOrder"
         from church_finance_categories where church_id = $1 order by kind, sort_order, lower(name)`,
      [churchId]
    );
  }
  return rows;
}

export async function addFinanceCategory(db, churchId, { kind, group, name }, actorId = null) {
  const cleanName = clean(name, 80);
  if (!cleanName) throw Object.assign(new Error("Give the category a name."), { statusCode: 400 });
  await listFinanceCategories(db, churchId); // a church's first category must not stop its default list being made
  const row = await db.one(
    `insert into church_finance_categories (church_id, kind, group_name, name, sort_order, created_by)
     values ($1, $2, $3, $4, coalesce((select max(sort_order) + 1 from church_finance_categories where church_id = $1), 1), $5)
     on conflict (church_id, kind, lower(name)) do update set active = true, updated_at = now()
     returning id, kind, group_name as "group", name, active, sort_order as "sortOrder"`,
    [churchId, kindOf(kind), clean(group, 40) || (kindOf(kind) === "INCOME" ? "Money in" : "Running"), cleanName, actorId]
  );
  return row;
}

export async function listStatementRules(db, churchId) {
  return db.any(
    `select r.match_key as "matchKey", r.kind, r.category, r.fund_id as "fundId", r.label, r.updated_at as "updatedAt",
            m.id as "memberPk", m.full_name as "memberName"
       from church_statement_rules r
       left join members m on m.id = r.member_pk and m.church_id = r.church_id and m.deleted_at is null
      where r.church_id = $1 order by r.updated_at desc`,
    [churchId]
  );
}

const nameWords = (text) => String(text || "").toLowerCase().normalize("NFKD").replace(/[\u0300-\u036f]/g, "").replace(/[^a-z0-9]+/g, " ").trim().split(" ").filter(Boolean);

/**
 * The one member a money-in bank line names, or null. A line names a member when it holds their member number, the
 * last nine digits of their phone, or every word of their full name (two words or more). Two members named, or none:
 * null, and a person chooses. `members` rows: { id, fullName, phone, memberId }.
 */
export function suggestGiver(text, members) {
  const words = nameWords(text);
  if (!words.length) return null;
  const has = new Set(words);
  const digits = String(text || "").replace(/\D+/g, "");
  const found = new Map();
  for (const m of Array.isArray(members) ? members : []) {
    const number = nameWords(m.memberId).join("");
    const phone = String(m.phone || "").replace(/\D+/g, "").slice(-9);
    const name = nameWords(m.fullName).filter((w) => w.length >= 3);
    const joined = words.join("");
    let by = "";
    if (number.length >= 5 && /\d/.test(number) && (has.has(number) || joined.includes(number))) by = "member number";
    else if (phone.length === 9 && digits.includes(phone)) by = "phone number";
    else if (name.length >= 2 && name.every((w) => has.has(w))) by = "name";
    if (by) found.set(String(m.id), { memberPk: String(m.id), name: clean(m.fullName, 120), by });
  }
  return found.size === 1 ? [...found.values()][0] : null;
}

/** For the money-in lines waiting in the inbox: { rowId: { memberPk, name, by } } where the line names one member. */
export async function suggestInboxGivers(db, churchId, rows) {
  const incoming = (Array.isArray(rows) ? rows : []).filter((r) => Number(r.incomeAmount) > 0 && !(Number(r.expenseAmount) > 0));
  if (!incoming.length) return {};
  const members = await db.any(
    `select id, full_name as "fullName", phone, member_id as "memberId" from members
      where church_id = $1 and deleted_at is null and coalesce(account_type, 'PERSONAL') = 'PERSONAL' limit 50000`,
    [churchId]
  );
  const out = {};
  for (const r of incoming) {
    const hit = suggestGiver(`${r.description || ""} ${r.reference || ""}`, members);
    if (hit) out[r.id] = hit;
  }
  return out;
}

export async function saveStatementRule(db, churchId, { matchText, kind, category, fundId, label, memberPk }, actorId = null) {
  const matchKey = statementRuleKey(matchText);
  if (matchKey.length < 3) throw Object.assign(new Error("That bank text is too short to remember."), { statusCode: 400 });
  const cleanCategory = clean(category, 120);
  const cleanFund = /^[0-9a-f-]{36}$/i.test(String(fundId || "")) ? String(fundId) : null;
  if (!cleanCategory && !cleanFund) throw Object.assign(new Error("Choose a category to remember."), { statusCode: 400 });
  // who gave, remembered with the bank text: only a person of this church, and only for giving to a fund
  let giver = null;
  if (cleanFund && kindOf(kind) === "INCOME" && /^[0-9a-f-]{36}$/i.test(String(memberPk || ""))) {
    giver = (await db.oneOrNone("select id from members where id = $1 and church_id = $2 and deleted_at is null", [memberPk, churchId]))?.id || null;
  }
  return db.one(
    `insert into church_statement_rules (church_id, match_key, kind, category, fund_id, label, updated_by, member_pk)
     values ($1,$2,$3,$4,$5,$6,$7,$8)
     on conflict (church_id, match_key) do update
       set kind = excluded.kind, category = excluded.category, fund_id = excluded.fund_id,
           label = excluded.label, updated_by = excluded.updated_by, member_pk = excluded.member_pk, updated_at = now()
     returning match_key as "matchKey", kind, category, fund_id as "fundId", label, updated_at as "updatedAt", member_pk as "memberPk"`,
    [churchId, matchKey, kindOf(kind), cleanCategory || null, cleanFund, clean(label, 80) || clean(matchText, 80), actorId, giver]
  );
}

export async function deleteStatementRule(db, churchId, matchKey) {
  const res = await db.result(`delete from church_statement_rules where church_id = $1 and match_key = $2`, [churchId, clean(matchKey, 140)]);
  return res.rowCount;
}

/** Stage parsed statement lines. A line already posted or dismissed is not brought back. */
export async function stageInboxRows(db, churchId, { fileName, bankAccountId, rows }, actorId = null) {
  let added = 0;
  let known = 0;
  for (const raw of Array.isArray(rows) ? rows.slice(0, 2000) : []) {
    const line = {
      date: /^\d{4}-\d{2}-\d{2}$/.test(clean(raw?.date, 10)) ? clean(raw.date, 10) : null,
      reference: clean(raw?.reference, 500),
      description: clean(raw?.description, 1200),
      incomeAmount: money(raw?.incomeAmount),
      expenseAmount: money(raw?.expenseAmount),
    };
    if (!line.incomeAmount && !line.expenseAmount) continue;
    const key = statementLineKey(churchId, line);
    const res = await db.result(
      `insert into statement_inbox_rows (church_id, line_key, file_name, bank_account_id, statement_date, description, reference,
         income_amount, expense_amount, balance, created_by)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
       on conflict (church_id, line_key) do nothing`,
      [churchId, key, clean(fileName, 200) || null, /^[0-9a-f-]{36}$/i.test(String(bankAccountId || "")) ? bankAccountId : null,
        line.date, line.description || null, line.reference || null, line.incomeAmount, line.expenseAmount,
        raw?.balance == null || raw?.balance === "" ? null : Number(raw.balance) || null, actorId]
    );
    if (res.rowCount) added += 1; else known += 1;
  }
  return { added, alreadyKnown: known };
}

export async function listInboxRows(db, churchId, { limit = 500 } = {}) {
  return db.any(
    `select id, line_key as "lineKey", file_name as "fileName", bank_account_id as "bankAccountId",
            to_char(statement_date, 'YYYY-MM-DD') as date, description, reference,
            income_amount::float as "incomeAmount", expense_amount::float as "expenseAmount", balance::float as balance,
            created_at as "createdAt"
       from statement_inbox_rows
      where church_id = $1 and status = 'NEW'
      order by statement_date desc nulls last, created_at desc
      limit $2`,
    [churchId, Math.max(1, Math.min(2000, Number(limit) || 500))]
  );
}

export async function dismissInboxRows(db, churchId, ids) {
  const list = (Array.isArray(ids) ? ids : []).filter((id) => /^[0-9a-f-]{36}$/i.test(String(id)));
  if (!list.length) return 0;
  const res = await db.result(
    `update statement_inbox_rows set status = 'DISMISSED', updated_at = now()
      where church_id = $1 and id = any($2::uuid[]) and status = 'NEW'`,
    [churchId, list]
  );
  return res.rowCount;
}

/** Called by the statement import for each line it handles; missing inbox table (old database) is not an error. */
export async function markInboxLineHandled(t, churchId, line, inboxRowId = null) {
  try {
    // by the inbox row itself when the portal says which one it sent, as well as by the line's key: a line whose text
    // or date reads differently on the way back (no date, odd spacing) used to stay in the inbox after it was sent
    // (founder 2026-11-17: "i just sent and i need to send again")
    const rowId = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(String(inboxRowId || "")) ? String(inboxRowId) : null;
    await t.none(
      `update statement_inbox_rows set status = 'POSTED', updated_at = now()
        where church_id = $1 and (line_key = $2 or id = $3::uuid) and status = 'NEW'`,
      [churchId, statementLineKey(churchId, line), rowId]
    );
  } catch (err) {
    if (err?.code !== "42P01") throw err;
  }
}
