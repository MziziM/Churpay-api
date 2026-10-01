// Month-end summary for the treasurer and the council (founder 2026-10-01: "yes please" to CHUR AI's first paid-worthy
// job). The portal gathers the month's figures from the finance pack (the same numbers as Finance › Reports) and sends
// them; CHUR AI writes the plain-English commentary from those figures only; both are saved per church and month, so
// opening or printing again costs nothing and "Write again" refreshes it. Growth and Church+, like the finance pack.
import express from "express";
import { db } from "./db.js";
import { requireStaff } from "./auth.js";
import { churAiWrite, churAiUsageFor } from "./routes.ai.js";

const ROLES = new Set(["super", "admin", "finance", "accountant"]);
const PLANS = new Set(["GROWTH", "CHURCH_PLUS", "ENTERPRISE"]);
const MONTH = /^\d{4}-(0[1-9]|1[0-2])$/;

const fail = (status, message, code) => Object.assign(new Error(message), { status, code });
const n = (v) => (Number.isFinite(Number(v)) ? Math.round(Number(v) * 100) / 100 : 0);
const s = (v, max = 120) => String(v == null ? "" : v).replace(/[\u0000-\u001f]/g, " ").trim().slice(0, max);
const list = (v, max, map) => (Array.isArray(v) ? v.slice(0, max).map(map) : []);
const rand = (v) => `R ${n(v).toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`.replace(/\s/g, "\u00a0");
// an amount in CHUR AI's text stays on one line when printed (it writes plain spaces in "R 963 100,00")
const keepAmounts = (text) => String(text).replace(/R\s?\d{1,3}(?:\s\d{3})*(?:,\d{2})?/g, (m) => m.replace(/\s/g, "\u00a0"));
const esc = (v) => String(v == null ? "" : v).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
export const monthLabel = (month) => new Date(`${month}-15T12:00:00Z`).toLocaleDateString("en-ZA", { month: "long", year: "numeric", timeZone: "UTC" });

/** Only numbers and short labels survive: the figures are shown as sent and are the only facts CHUR AI may use. */
export function cleanFigures(raw = {}) {
  const g = raw.giving || {}, p = raw.previous || {}, e = raw.expenses || {}, c = raw.cashToBank || {}, pl = raw.pledges || {}, li = raw.liabilities || {};
  return {
    giving: { gross: n(g.gross), net: n(g.net), fees: n(g.fees), gifts: Math.trunc(n(g.gifts)), givers: Math.trunc(n(g.givers)), refunds: n(g.refunds) },
    previous: { gross: n(p.gross), net: n(p.net), gifts: Math.trunc(n(p.gifts)), expenses: n(p.expenses) },
    byFund: list(raw.byFund, 12, (f) => ({ name: s(f.name, 60), gross: n(f.gross), prevGross: n(f.prevGross), count: Math.trunc(n(f.count)) })),
    bySource: list(raw.bySource, 8, (f) => ({ label: s(f.label, 60), gross: n(f.gross), count: Math.trunc(n(f.count)) })),
    expenses: {
      total: n(e.total), count: Math.trunc(n(e.count)), pendingCount: Math.trunc(n(e.pendingCount)), pendingTotal: n(e.pendingTotal),
      byCategory: list(e.byCategory, 8, (x) => ({ name: s(x.name, 60), amount: n(x.amount) })),
    },
    surplus: n(raw.surplus),
    liabilities: { outstanding: n(li.outstanding), overdue: Math.trunc(n(li.overdue)) },
    cashToBank: { count: Math.trunc(n(c.count)), amount: n(c.amount) },
    pledges: { active: Math.trunc(n(pl.active)), remaining: n(pl.remaining), behind: Math.trunc(n(pl.behind)), behindRemaining: n(pl.behindRemaining) },
    projects: list(raw.projects, 5, (x) => ({ title: s(x.title, 80), raised: n(x.raised), target: n(x.target) })),
  };
}

// The figures as labelled lines, each saying exactly what it is: raw JSON let the model read "liabilities outstanding"
// (all of them) as the overdue ones' total. Amounts not known (e.g. how much is overdue) are said to be not known.
export function factLines(f) {
  const lines = [
    `Giving received this month (before fees): ${rand(f.giving.gross)} from ${f.giving.gifts} gifts and ${f.giving.givers} givers`,
    `Net to church this month after fees and refunds: ${rand(f.giving.net)} (fees ${rand(f.giving.fees)}, refunds ${rand(f.giving.refunds)})`,
    `Last month: giving received ${rand(f.previous.gross)}, net ${rand(f.previous.net)}, ${f.previous.gifts} gifts, expenses ${rand(f.previous.expenses)}`,
    `Expenses this month: ${rand(f.expenses.total)} in ${f.expenses.count} expenses; of these ${f.expenses.pendingCount} (${rand(f.expenses.pendingTotal)}) still wait for review`,
    `Surplus (or shortfall if negative) this month: ${rand(f.surplus)}`,
    `Approved cash counts not yet deposited at the bank: ${f.cashToBank.count} counts, ${rand(f.cashToBank.amount)}`,
    `Active pledges: ${f.pledges.active}, still to come in on all of them ${rand(f.pledges.remaining)}; behind schedule: ${f.pledges.behind}, still to come in on those ${rand(f.pledges.behindRemaining)}`,
    `Liabilities (loans and money owed by the church): total still owed on ALL of them ${rand(f.liabilities.outstanding)}; ${f.liabilities.overdue} of them are overdue (the overdue amount is not known)`,
  ];
  for (const x of f.byFund) lines.push(`Fund "${x.name}": ${rand(x.gross)} this month (${x.count} gifts), ${rand(x.prevGross)} last month`);
  for (const x of f.bySource) lines.push(`Came in by "${x.label}": ${rand(x.gross)} (${x.count} gifts)`);
  for (const x of f.expenses.byCategory) lines.push(`Spent on "${x.name}": ${rand(x.amount)}`);
  for (const x of f.projects) lines.push(`Project "${x.title}": raised ${rand(x.raised)} this month${x.target ? ` towards a target of ${rand(x.target)}` : ""}`);
  return `FIGURES (the only facts you may use):\n- ${lines.join("\n- ")}`;
}

const INSTRUCTIONS = `You write a church's month-end summary for its treasurer and church council in South Africa.
Use ONLY the figures given; never invent, estimate or recalculate a number that is not in them, and never name a person.
Plain, warm, clear South African English for church leaders who are not accountants. Rands as given (e.g. R 1 234,56).
Write exactly three sections, each starting with its heading on its own line:
## The month in brief
Two or three sentences: what came in, what went out, the surplus or shortfall, and how it compares with last month.
## Worth a look
Two to five short lines starting with "- ": things to check or act on (expenses waiting for review, cash not yet banked,
pledges behind, overdue liabilities, refunds, a fund that dropped sharply). If nothing needs attention, one line saying so.
## For the council
One to three short lines starting with "- ": points the council may want to note or decide. Observations only; no
accounting, tax or legal advice. No other text before, between or after the sections.`;

async function guard(req) {
  if (!ROLES.has(String(req.user?.role || "").toLowerCase())) throw fail(403, "The month-end summary is for church finance staff.");
  const churchId = req.user?.church_id || req.user?.churchId;
  if (!churchId) throw fail(400, "Join a church first.");
  const church = await db.oneOrNone("select id, name, logo_url, platform_fee_tier from churches where id = $1", [churchId]);
  if (!church) throw fail(404, "Church not found.");
  if (!PLANS.has(String(church.platform_fee_tier || "").toUpperCase())) {
    throw fail(403, "The month-end summary is on Growth and Church+, with the finance pack it reads.", "PLAN_REQUIRED");
  }
  return church;
}
const month = (v) => { const m = s(v, 7); if (!MONTH.test(m)) throw fail(400, "Choose a month (YYYY-MM)."); return m; };
const wrap = (fn) => async (req, res) => {
  try { await fn(req, res); } catch (err) {
    const status = err.status || 500;
    if (status >= 500 && status !== 503) console.error("[month-summary]", err?.message || err);
    if (err?.code === "42P01") return res.status(503).json({ error: "The month-end summary is still being set up. Try again shortly." });
    res.status(status).json({ error: status === 500 ? "Could not complete the month-end summary." : err.message, code: err.code });
  }
};

async function saved(churchId, m) {
  return db.oneOrNone(
    `select s.month, s.figures, s.summary, s.created_at as "createdAt", m.full_name as "createdBy"
       from church_month_summaries s left join members m on m.id = s.created_by
      where s.church_id = $1 and s.month = $2`,
    [churchId, m]
  );
}

export function printHtml({ church, month: m, figures: f, summary, createdAt, createdBy }) {
  const label = monthLabel(m);
  const logo = /^(data:image\/|https?:\/\/)/i.test(String(church.logo_url || "")) ? church.logo_url : "";
  const sections = String(summary || "").split(/^##\s+/m).map((x) => x.trim()).filter(Boolean).map((block) => {
    const [head, ...rest] = block.split("\n");
    const body = rest.map((l) => keepAmounts(l.trim())).filter(Boolean);
    const bullets = body.filter((l) => /^[-•]\s+/.test(l)).map((l) => `<li>${esc(l.replace(/^[-•]\s+/, ""))}</li>`).join("");
    const paras = body.filter((l) => !/^[-•]\s+/.test(l)).map((l) => `<p>${esc(l)}</p>`).join("");
    return `<section class="card ai"><h3>${esc(head)}</h3>${paras}${bullets ? `<ul>${bullets}</ul>` : ""}</section>`;
  }).join("");
  const rows = (items, cells, empty, cols) => items.length ? items.map(cells).join("") : `<tr><td colspan="${cols}" class="empty">${esc(empty)}</td></tr>`;
  const when = createdAt ? new Date(createdAt).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit" }) : "";
  return `<!doctype html>
<html lang="en"><head><meta charset="utf-8" /><meta name="viewport" content="width=device-width, initial-scale=1" /><meta name="color-scheme" content="light" />
<title>Month-end summary · ${esc(church.name)} · ${esc(label)}</title>
<style>
  @font-face{font-family:"Figtree";src:url("/assets/fonts/Figtree-Variable.woff2") format("woff2"),url("https://api.churpay.com/assets/fonts/Figtree-Variable.woff2") format("woff2");font-weight:300 800;font-display:swap}
  :root{--page:#F1F2F3;--card:#FFFFFF;--line:#E7ECEA;--ink:#141B22;--muted:#6B7580;--faint:#9AA3AD;--tint:#EEF1F4;--action:#1B2430;--art:#E07A5F;--art-dark:#A84B34;--art-pale:#F6DCC8;--art-pale2:#FBF0E6;--ok:#1D9E75;--warn:#C78312;--bad:#C2410C;--r:14px}
  *{box-sizing:border-box}
  html,body{margin:0;background:var(--page);color:var(--ink);font-family:"Figtree",system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;font-size:13px;line-height:1.45;-webkit-font-smoothing:antialiased}
  b,strong,h1,h2,h3{font-weight:500}
  .num{font-variant-numeric:tabular-nums}
  .sheet{max-width:960px;margin:0 auto;padding:22px 20px 36px;display:grid;gap:12px}
  .card{background:var(--card);border-radius:var(--r);padding:18px 20px;box-shadow:0 2px 10px rgba(16,24,40,.04)}
  .hd{display:flex;align-items:center;justify-content:space-between;gap:16px}
  .hd .who{display:flex;align-items:center;gap:12px;min-width:0}
  .hd .logo{width:44px;height:44px;border-radius:50%;object-fit:cover;background:var(--tint);flex:none;display:block}
  .hd .logo.letter{display:grid;place-items:center;background:var(--action);color:#fff;font-size:16px;font-weight:500}
  .hd h1{margin:0;font-size:18px;letter-spacing:-.01em;line-height:1.2}
  .hd .sub{margin:3px 0 0;font-size:12px;color:var(--muted)}
  .hd .brand{text-align:right;flex:none}
  .hd .brand img{height:22px;width:auto;display:block;margin-left:auto}
  .hd .brand span{display:block;margin-top:6px;font-size:10.5px;color:var(--faint)}
  .hero{background:var(--art-pale2);display:grid;grid-template-columns:1.1fr 2fr;gap:18px;align-items:end;box-shadow:none}
  .hero .lead span{font-size:12px;color:var(--muted)}
  .hero .lead b{display:block;font-size:40px;font-weight:600;letter-spacing:-.03em;line-height:1;margin-top:6px}
  .hero .lead small{display:block;margin-top:8px;font-size:11px;color:var(--art-dark)}
  .two-num{display:grid;grid-template-columns:repeat(4,1fr);gap:10px}
  .two-num div{padding:10px 12px;border-radius:9px;background:rgba(255,255,255,.72)}
  .two-num span{display:block;font-size:10.5px;color:var(--muted)}
  .two-num b{display:block;font-size:15px;margin-top:2px}
  .two-num b.neg{color:var(--bad)}
  .card h3{margin:0;font-size:14px}
  .card .desc{margin:2px 0 0;font-size:12px;color:var(--muted)}
  .ai p{margin:8px 0 0;font-size:13px;max-width:72ch}
  .ai ul{margin:8px 0 0;padding-left:18px}
  .ai li{margin:4px 0;font-size:13px;max-width:72ch}
  .grid2{display:grid;grid-template-columns:1fr 1fr;gap:12px}
  .tbl{margin-top:12px;overflow-x:auto}
  table{width:100%;border-collapse:collapse}
  th{font-size:10.5px;font-weight:500;color:var(--muted);text-align:left;padding:0 8px 8px 0;border-bottom:1px solid var(--line);white-space:nowrap}
  td{font-size:12px;padding:7px 8px 7px 0;border-bottom:1px solid var(--line);vertical-align:top}
  tr:last-child td{border-bottom:0}
  th.num,td.num{text-align:right;padding-left:10px;white-space:nowrap}
  td.empty{color:var(--faint);padding:14px 0}
  .note{margin:10px 0 0;font-size:11px;color:var(--faint)}
  .ft{display:flex;justify-content:space-between;gap:12px;font-size:11px;color:var(--faint);padding:4px 6px 0}
  @media (max-width:640px){.hero,.grid2{grid-template-columns:1fr}.two-num{grid-template-columns:1fr 1fr}.hd{flex-direction:column;align-items:flex-start}.hd .brand{text-align:left}.hd .brand img{margin-left:0}}
  @media print{@page{size:A4;margin:12mm}html,body{background:#fff}.sheet{max-width:none;padding:0;gap:10px}.card{box-shadow:none;border:1px solid var(--line);break-inside:avoid;padding:14px 16px}.hero{border-color:var(--art-pale);-webkit-print-color-adjust:exact;print-color-adjust:exact}.tbl{overflow:visible}}
</style></head>
<body><main class="sheet">
  <header class="card hd">
    <div class="who">${logo ? `<img class="logo" src="${esc(logo)}" alt="" />` : `<div class="logo letter">${esc(String(church.name || "C").trim().charAt(0).toUpperCase())}</div>`}
      <div><h1>${esc(church.name)}</h1><p class="sub">Month-end summary · ${esc(label)}</p></div></div>
    <div class="brand"><img src="/assets/brand/churpay-wordmark.png?v=20260912sunset1" alt="Churpay" onerror="this.onerror=null;this.src='https://api.churpay.com/assets/brand/churpay-wordmark.png?v=20260912sunset1'" /><span>${when ? `Written ${esc(when)}` : ""}${createdBy ? ` · ${esc(createdBy)}` : ""}</span></div>
  </header>
  <section class="card hero">
    <div class="lead"><span>Giving received</span><b class="num">${esc(rand(f.giving.gross))}</b><small>${f.giving.gifts} gift${f.giving.gifts === 1 ? "" : "s"} from ${f.giving.givers} giver${f.giving.givers === 1 ? "" : "s"}${f.previous.gross || f.previous.gifts ? ` · ${esc(rand(f.previous.gross))} last month` : ""}</small></div>
    <div class="two-num">
      <div><span>Net to church</span><b class="num">${esc(rand(f.giving.net))}</b></div>
      <div><span>Expenses</span><b class="num">${esc(rand(f.expenses.total))}</b></div>
      <div><span>Surplus / shortfall</span><b class="num${f.surplus < 0 ? " neg" : ""}">${esc(rand(f.surplus))}</b></div>
      <div><span>Cash not yet banked</span><b class="num">${esc(rand(f.cashToBank.amount))}</b></div>
    </div>
  </section>
  ${sections || `<section class="card ai"><h3>Summary</h3><p>No summary written yet.</p></section>`}
  <div class="grid2">
    <section class="card"><h3>By fund</h3><p class="desc">This month against last month</p><div class="tbl"><table><thead><tr><th>Fund</th><th class="num">This month</th><th class="num">Last month</th></tr></thead><tbody>
      ${rows(f.byFund, (r) => `<tr><td>${esc(r.name)}</td><td class="num">${esc(rand(r.gross))}</td><td class="num">${esc(rand(r.prevGross))}</td></tr>`, "No giving this month.", 3)}</tbody></table></div></section>
    <section class="card"><h3>How it came in</h3><p class="desc">By giving method</p><div class="tbl"><table><thead><tr><th>Method</th><th class="num">Amount</th><th class="num">Gifts</th></tr></thead><tbody>
      ${rows(f.bySource, (r) => `<tr><td>${esc(r.label)}</td><td class="num">${esc(rand(r.gross))}</td><td class="num">${r.count}</td></tr>`, "No giving this month.", 3)}</tbody></table></div></section>
    <section class="card"><h3>Where it went</h3><p class="desc">Expenses by category${f.expenses.pendingCount ? ` · ${f.expenses.pendingCount} waiting for review` : ""}</p><div class="tbl"><table><thead><tr><th>Category</th><th class="num">Amount</th></tr></thead><tbody>
      ${rows(f.expenses.byCategory, (r) => `<tr><td>${esc(r.name)}</td><td class="num">${esc(rand(r.amount))}</td></tr>`, "No expenses this month.", 2)}</tbody></table></div></section>
    <section class="card"><h3>Commitments</h3><p class="desc">Pledges, liabilities and cash</p><div class="tbl"><table><tbody>
      <tr><td>Active pledges · still to come in</td><td class="num">${f.pledges.active} · ${esc(rand(f.pledges.remaining))}</td></tr>
      <tr><td>Pledges behind schedule</td><td class="num">${f.pledges.behind} · ${esc(rand(f.pledges.behindRemaining))}</td></tr>
      <tr><td>Liabilities outstanding${f.liabilities.overdue ? ` · ${f.liabilities.overdue} overdue` : ""}</td><td class="num">${esc(rand(f.liabilities.outstanding))}</td></tr>
      <tr><td>Approved cash counts not yet banked</td><td class="num">${f.cashToBank.count} · ${esc(rand(f.cashToBank.amount))}</td></tr>
      <tr><td>Refunds</td><td class="num">${esc(rand(f.giving.refunds))}</td></tr></tbody></table></div></section>
  </div>
  <p class="note">Figures from the church's Churpay records for ${esc(label)} (finalised gifts). The commentary was written by CHUR AI from these figures only; read it before you present it.</p>
  <div class="ft"><span>${esc(church.name)} · ${esc(label)}</span><span>churpay.com</span></div>
</main>${"<script>if(/autoprint=1/.test(location.search))window.addEventListener('load',function(){setTimeout(function(){window.print()},300)})</script>"}</body></html>`;
}

export function createMonthSummaryRouter() {
  const r = express.Router();
  r.get("/month-summary", requireStaff, wrap(async (req, res) => {
    const church = await guard(req);
    const m = month(req.query.month);
    const row = await saved(church.id, m);
    const usage = await churAiUsageFor(church.id).catch(() => null);
    res.json({ month: m, label: monthLabel(m), summary: row || null, allowance: usage && usage.limit !== null ? { used: usage.used, limit: usage.limit } : null });
  }));
  r.post("/month-summary", requireStaff, wrap(async (req, res) => {
    const church = await guard(req);
    const m = month(req.body?.month);
    const figures = cleanFigures(req.body?.figures);
    const input = `Church: ${church.name}\nMonth: ${monthLabel(m)}\n\n${factLines(figures)}`;
    const summary = await churAiWrite({ instructions: INSTRUCTIONS, input, maxTokens: 700, safetyId: String(req.user.id || church.id), surface: "month_summary", churchId: church.id, actor: req.user.id });
    await db.none(
      `insert into church_month_summaries (church_id, month, figures, summary, created_by)
       values ($1, $2, $3::jsonb, $4, $5)
       on conflict (church_id, month) do update set figures = excluded.figures, summary = excluded.summary, created_by = excluded.created_by, created_at = now()`,
      [church.id, m, JSON.stringify(figures), summary.slice(0, 6000), req.user.id]
    );
    res.json({ month: m, label: monthLabel(m), summary: await saved(church.id, m) });
  }));
  r.get("/month-summary/print", requireStaff, wrap(async (req, res) => {
    const church = await guard(req);
    const m = month(req.query.month);
    const row = await saved(church.id, m);
    if (!row) throw fail(404, "Write the summary for this month first.");
    res.setHeader("Content-Type", "text/html; charset=utf-8");
    res.setHeader("Cache-Control", "private, no-store");
    res.send(printHtml({ church, month: m, figures: cleanFigures(row.figures), summary: row.summary, createdAt: row.createdAt, createdBy: row.createdBy }));
  }));
  return r;
}
