// Writes the demo church's month-end summaries (Finance › Reports) for the last full months, so a rep can open one in
// a demo (2026-10-01). It does what the portal does, as the demo admin through the running API: reads the finance pack
// for the month and the month before, pledges and approved cash not yet banked, then asks CHUR AI to write the summary
// (one answer per month, on the demo church's allowance). Only ever the church marked is_demo.
//   node scripts/demo-month-summaries.mjs              the last two full months
//   node scripts/demo-month-summaries.mjs --months=3   the last three
// On the server, pipe it like the seed: ssh churpay-jnb '… node --input-type=module -' < scripts/demo-month-summaries.mjs
import "dotenv/config";
import { db } from "../src/db.js";
import { signUserToken } from "../src/auth.js";

const MONTHS = Math.min(6, Math.max(1, Number((process.argv.find((a) => a.startsWith("--months=")) || "--months=2").split("=")[1]) || 2));
const BASE = `http://127.0.0.1:${process.env.PORT || 3001}`;
const num = (v) => (Number.isFinite(Number(v)) ? Number(v) : 0);
const lastDay = (m) => { const [y, mo] = m.split("-").map(Number); return new Date(Date.UTC(y, mo, 0)).toISOString().slice(0, 10); };
const shift = (m, k) => { const [y, mo] = m.split("-").map(Number); return new Date(Date.UTC(y, mo - 1 + k, 1)).toISOString().slice(0, 7); };
const SOURCE = { CASH_COUNT: "Cash", CASH: "Cash", ADMIN_STATEMENT_IMPORT: "EFT from the bank statement", ADMIN_MANUAL: "Recorded by the office", DIRECT_APP: "App and card", PUBLIC_GIVE: "Giving page", GIVING_LINK: "Giving links", RECURRING: "Recurring giving", KIOSK: "Kiosk" };
const sourceLabel = (r) => { const k = String(r.paymentSource || r.source || "").toUpperCase(); return SOURCE[k] || (k ? k.charAt(0) + k.slice(1).toLowerCase().replace(/_/g, " ") : "Other"); };

async function main() {
  const churches = await db.any("select id, name from churches where is_demo is true");
  if (churches.length !== 1) throw new Error(`expected exactly one church marked is_demo, found ${churches.length}`);
  const church = churches[0];
  const admin = await db.oneOrNone("select * from members where church_id = $1 and lower(email) = 'demo.admin@churpay.com' and deleted_at is null limit 1", [church.id]);
  if (!admin) throw new Error("demo.admin@churpay.com is not on the demo church; run scripts/create-demo-accounts.mjs first.");
  const token = await signUserToken(admin);
  const call = async (path, body) => {
    const res = await fetch(BASE + path, { method: body ? "POST" : "GET", headers: { Authorization: `Bearer ${token}`, ...(body ? { "Content-Type": "application/json" } : {}) }, body: body ? JSON.stringify(body) : undefined });
    const json = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(`${path}: ${res.status} ${json.error || ""}`);
    return json;
  };
  const pack = (m) => call(`/api/admin/reports/finance-pack?from=${m}-01&to=${lastDay(m)}`);
  const thisMonth = new Date().toISOString().slice(0, 7);
  for (let k = MONTHS; k >= 1; k -= 1) {
    const month = shift(thisMonth, -k);
    const [cur, old, pl, cash] = await Promise.all([pack(month), pack(shift(month, -1)).catch(() => ({})), call("/api/admin/pledges?limit=100&offset=0").catch(() => ({})), call("/api/admin/cash-deposits/count-candidates").catch(() => ({}))]);
    const sm = cur.summary || {}, ps = old.summary || {};
    const prevByFund = {}; for (const f of old.byFund || []) prevByFund[f.fundId || f.fundName] = num(f.gross);
    const sources = {}; for (const s of cur.bySource || []) { const key = sourceLabel(s); sources[key] ||= { label: key, gross: 0, count: 0 }; sources[key].gross += num(s.gross); sources[key].count += num(s.count); }
    const end = new Date(`${lastDay(month)}T23:59:59Z`);
    const pledges = (pl.pledges || []).filter((p) => String(p.status || "").toUpperCase() === "ACTIVE");
    const behind = pledges.filter((p) => {
      const start = new Date(`${String(p.startDate || "").slice(0, 10)}T00:00:00Z`), due = p.targetDate ? new Date(`${String(p.targetDate).slice(0, 10)}T23:59:59Z`) : null;
      if (num(p.remainingAmount) <= 0) return false;
      if (due && due < end) return true;
      if (!due || !(due > start)) return false;
      return num(p.receivedAmount) < num(p.pledgedAmount) * Math.min(1, Math.max(0, (end - start) / (due - start))) * 0.8;
    });
    const counts = cash.cashCounts || [];
    const figures = {
      giving: { gross: sm.grossGiving, net: sm.netToChurchAfterRefunds ?? sm.netToChurch, fees: num(sm.platformFees) + num(sm.providerFees), gifts: sm.transactionCount, givers: sm.uniqueGivers, refunds: sm.refundGiving },
      previous: { gross: ps.grossGiving, net: ps.netToChurch, gifts: ps.transactionCount, expenses: ps.expenseTotal },
      byFund: (cur.byFund || []).map((f) => ({ name: f.fundName || f.fundCode || "Fund", gross: f.gross, prevGross: prevByFund[f.fundId || f.fundName] || 0, count: f.count })),
      bySource: Object.values(sources).sort((a, b) => b.gross - a.gross),
      expenses: { total: sm.expenseTotal, count: sm.expenseCount, pendingCount: sm.pendingReviewExpenseCount, pendingTotal: sm.pendingReviewExpenseTotal, byCategory: (cur.expensesByCategory || []).map((e) => ({ name: e.category || "Uncategorised", amount: e.amount })) },
      surplus: sm.surplus,
      liabilities: { outstanding: sm.liabilityOutstanding, overdue: sm.overdueLiabilityCount },
      cashToBank: { count: counts.length, amount: counts.reduce((t, c) => t + num(c.amount || c.total || c.countedTotal || c.totalAmount), 0) },
      pledges: { active: pledges.length, remaining: pledges.reduce((t, p) => t + num(p.remainingAmount), 0), behind: behind.length, behindRemaining: behind.reduce((t, p) => t + num(p.remainingAmount), 0) },
      projects: (cur.projects || []).map((p) => ({ title: p.title, raised: p.gross, target: p.targetAmount })),
    };
    const out = await call("/api/admin/ai/month-summary", { month, figures });
    console.log(`[demo] ${church.name} · ${out.label}: written (${String(out.summary?.summary || "").split("\n")[1]?.slice(0, 90) || "ok"}…)`);
  }
}

main().then(() => process.exit(0)).catch((err) => { console.error("[demo] month summaries failed:", err.message); process.exit(1); });
