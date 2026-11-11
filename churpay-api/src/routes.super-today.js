// Today: everything waiting for the owner, from every tab, in one list at the top of Pulse (founder 2026-10-07: "so the
// running of the business day to day is in there" → "build" the Today list). Each line says what it is, how many, how
// late, and which tab and pill to open. Owner only; read-only; demo churches are left out.
import express from "express";
import { loadDriftingChurches } from "./routes.super-drift.js";
import { companyToday } from "./routes.super-company.js";
import { cashAndRunway } from "./routes.super-finance.js";
import { paystackCheckSummary } from "./paystack-fee-check.js";

const TZ = "Africa/Johannesburg";
const NOT_DEMO = (col) => `${col} not in (select id from churches where coalesce(is_demo, false) = true)`;

export function localToday(now = new Date()) {
  const d = new Date(now.toLocaleString("en-US", { timeZone: TZ }));
  return { y: d.getFullYear(), m: d.getMonth() + 1, day: d.getDate(), iso: `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}` };
}
const monthName = (y, m) => new Date(Date.UTC(y, m - 1, 15)).toLocaleDateString("en-ZA", { month: "long", timeZone: "UTC" });
const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;

export function createTodayRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER", "STANDBY"); // the standby person sees what is waiting
  // a check that fails (a table not there yet) never takes the whole list down
  const safe = (p, fallback) => p.catch((err) => { console.error("[super/today]", err?.message || err); return fallback; });

  router.get("/today", requireOwner, async (req, res) => {
    try {
      const t = localToday();
      const prevY = t.m === 1 ? t.y - 1 : t.y, prevM = t.m === 1 ? 12 : t.m - 1;
      const prevEnd = new Date(Date.UTC(t.y, t.m - 1, 0)).toISOString().slice(0, 10);
      const thisMonth = `${t.y}-${String(t.m).padStart(2, "0")}-01`;
      const [signups, projects, lateInvoices, payouts, crm, alerts, tickets, team, run, bank] = await Promise.all([
        safe(db.one(`select count(*)::int as n, min(created_at) as oldest from church_onboarding_requests
                     where lower(coalesce(verification_status, 'pending')) not in ('approved', 'rejected', 'declined')
                       and lower(coalesce(admin_email, '')) not like '%@example.com'`), { n: 0 }),
        safe(db.one(`select count(*)::int as n from church_projects p where upper(p.status) = 'PENDING' and ${NOT_DEMO("p.church_id")}`), { n: 0 }),
        safe(db.one(`select count(*)::int as n, coalesce(sum(amount_cents), 0)::bigint as cents,
                            max(current_date - (due_at at time zone '${TZ}')::date)::int as "maxDays"
                     from church_subscription_invoices i where i.status = 'ISSUED' and i.voided_at is null and i.due_at < now() and ${NOT_DEMO("i.church_id")}`), { n: 0 }),
        safe(db.one(`select count(*) filter (where upper(status) in ('FAILED', 'REVERSED'))::int as failed,
                            count(*) filter (where upper(status) = 'PENDING' and created_at < now() - interval '3 days')::int as stuck
                     from church_payouts p where p.created_at > now() - interval '21 days' and ${NOT_DEMO("p.church_id")}`), { failed: 0, stuck: 0 }),
        safe(db.one(`select count(*) filter (where l.next_step_at < now())::int as overdue, -- the CRM's own rule: its time has passed
                            count(*) filter (where l.owner_email is null)::int as unassigned,
                            count(*) filter (where l.owner_email is not null and l.next_step_at is null and l.stage in ('NEW','CONTACTED'))::int as "noStep",
                            count(*) filter (where l.stage = 'DEMO' and (l.next_step_at at time zone '${TZ}')::date = (now() at time zone '${TZ}')::date)::int as "demosToday",
                            -- signing up but quiet for three days (founder 2026-10-12: two churches sat in Onboarding for three weeks)
                            count(*) filter (where l.stage = 'ONBOARDING' and coalesce(l.last_activity_at, l.created_at) < now() - interval '3 days')::int as "onboardingStuck"
                     from sales_leads l where l.stage not in ('WON', 'LOST')`), { overdue: 0, unassigned: 0, noStep: 0, demosToday: 0, onboardingStuck: 0 }),
        safe(db.one(`select count(*)::int as n from app_error_events where resolved_at is null and last_seen_at > now() - interval '3 days'`), { n: 0 }),
        safe(db.one(`select count(*)::int as n,
                            count(*) filter (where first_response_at is null and created_at < now() - interval '24 hours')::int as "unanswered"
                     from support_tickets where upper(coalesce(status, 'OPEN')) not in ('RESOLVED', 'CLOSED')`), { n: 0, unanswered: 0 }),
        safe(db.one(`select count(*) filter (where status = 'ACTIVE' and (base_salary_cents > 0 or rep_email is not null))::int as payable,
                            (select pay_day from team_pay_settings where id = 1) as "payDay" from team_pay_employees`), { payable: 0, payDay: 25 }),
        safe(db.oneOrNone(`select id, status, pay_date as "payDate" from team_pay_runs where month = $1::date`, [thisMonth]), null),
        safe(db.one(`select count(*)::int as n, max(on_date) as latest from finance_bank_balances where on_date >= $1::date`, [prevEnd]), { n: 1 }),
      ]);

      const drifting = await safe(loadDriftingChurches(db), []);
      const incidents = await safe(db.one(`select count(*)::int as n from company_incidents where status = 'OPEN'`), { n: 0 });
      const company = await safe(companyToday(db), { recordTodo: 0, policyWaiting: 0, reviewsDue: 0, goalsBehind: [] });
      const fin = await safe(cashAndRunway(db), { cash: null, runway: null, lastMonth: null });
      const ps = await safe(paystackCheckSummary(db), { gifts: 0, checked: 0, mismatched: 0, shortCents: 0 });
      const delegated = await safe(db.one(`select count(*)::int as n from super_audit_logs where action = 'delegated.approval' and created_at > now() - interval '7 days'`), { n: 0 });
      const kitWaiting = await safe(db.one(`select count(*)::int as n from sales_hardware_sales where status = 'PAID' and delivery_status = 'WAITING'`), { n: 0 });
      const [claims, leaveAsked, deadlines, docs] = await Promise.all([
        safe(db.one(`select count(*)::int as n, coalesce(sum(amount_cents), 0)::bigint as cents from team_expense_claims where status = 'SUBMITTED'`), { n: 0 }),
        safe(db.one(`select count(*)::int as n from team_leave where status = 'REQUESTED'`), { n: 0 }),
        safe(db.any(`select title, to_char(due_on, 'YYYY-MM-DD') as "dueOn", remind_days as "remindDays" from company_deadlines
                     where done_at is null and due_on <= (now() at time zone '${TZ}')::date + remind_days order by due_on`), []),
        safe(db.one(`select count(*)::int as n from team_documents d join team_pay_employees e on e.id = d.employee_id
                     where e.status = 'ACTIVE' and d.expires_on between current_date and current_date + 30`), { n: 0 }),
      ]);
      const items = [];
      // the second line states a figure (an amount, a date, how late) or is left out: no explanation lines in the
      // portals (founder 2026-11-11: "these explanations in portals remove them everywhere")
      const add = (tone, key, title, detail, go) => items.push({ tone, key, title, detail: /\d/.test(String(detail || "")) ? detail : "", go });
      if (signups.n) add("wait", "signups", plural(signups.n, "church sign-up to review", "church sign-ups to review"), "Approve them so they can start receiving gifts", ["churches", "Onboarding"]);
      if (lateInvoices.n) add("late", "invoices", plural(lateInvoices.n, "invoice is late", "invoices are late"), `R ${(Number(lateInvoices.cents) / 100).toLocaleString("en-ZA", { minimumFractionDigits: 2 })} owed${lateInvoices.maxDays ? ` · up to ${plural(lateInvoices.maxDays, "day", "days")} late` : ""}`, ["finance", "Overview"]);
      if (payouts.failed) add("late", "payouts", plural(payouts.failed, "payout to a church failed", "payouts to churches failed"), "A church is waiting for its money: check its bank details", ["money", "Payouts"]);
      if (payouts.stuck) add("wait", "payouts-stuck", plural(payouts.stuck, "payout has been pending over 3 days", "payouts have been pending over 3 days"), "Check them with Paystack", ["money", "Payouts"]);
      if (crm.demosToday) add("wait", "demos", plural(crm.demosToday, "demo today", "demos today"), "In the CRM pipeline under Booked", ["crm", "Pipeline"]);
      if (crm.overdue) add("late", "crm-overdue", plural(crm.overdue, "sales step is overdue", "sales steps are overdue"), "Calls, visits or messages the reps planned and have not done", ["crm", "Pipeline"]);
      if (crm.noStep) add("wait", "crm-nostep", plural(crm.noStep, "lead has no next step", "leads have no next step"), "", ["crm", "Pipeline"]);
      if (crm.onboardingStuck) add("late", "crm-onboarding", plural(crm.onboardingStuck, "church has been signing up for over three days", "churches have been signing up for over three days"), "Help them finish: a church that stalls in sign-up rarely comes back by itself", ["crm", "Pipeline"]);
      if (crm.unassigned) add("wait", "crm-unassigned", plural(crm.unassigned, "lead has no rep", "leads have no rep"), "Give them to a rep so someone calls", ["crm", "Pipeline"]);
      if (alerts.n) add("wait", "alerts", plural(alerts.n, "error the platform noticed", "errors the platform noticed"), "", ["admin", "Alerts"]);
      if (tickets.unanswered) add("late", "tickets-late", plural(tickets.unanswered, "church has waited over a day for a first answer", "churches have waited over a day for a first answer"), "Answer them first: a church that hears nothing phones the pastor", ["admin", "Support"]);
      if (tickets.n - tickets.unanswered > 0) add("wait", "tickets", plural(tickets.n - tickets.unanswered, "support question is open", "support questions are open"), "Churches waiting for an answer", ["admin", "Support"]);
      if (projects.n) add("wait", "projects", plural(projects.n, "church project to review", "church projects to review"), "Approve them before they show to members", ["growth", "Projects"]);
      // pay: from five days before pay day, until the run is paid
      const payDay = Math.min(28, Math.max(1, Number(team.payDay || 25)));
      if (team.payable && t.day >= payDay - 5) {
        if (!run) add(t.day >= payDay ? "late" : "wait", "pay-start", `Start ${monthName(t.y, t.m)}’s pay run`, `Pay day is the ${payDay}th`, ["hr", "Pay"]);
        else if (run.status === "DRAFT") add("wait", "pay-approve", `Approve ${monthName(t.y, t.m)}’s pay run`, "Then upload the bank file", ["hr", "Pay"]);
        else if (run.status === "APPROVED") add(t.day >= payDay ? "late" : "wait", "pay-paid", `Pay the team and mark ${monthName(t.y, t.m)} paid`, "Upload the bank file in your bank, then Mark paid", ["hr", "Pay"]);
      }
      if (claims.n) add("wait", "claims", plural(claims.n, "expense claim to approve", "expense claims to approve"), `R ${(Number(claims.cents) / 100).toLocaleString("en-ZA", { minimumFractionDigits: 2 })} · refunded with the next pay run once approved`, ["hr", "Claims"]);
      if (leaveAsked.n) add("wait", "leave", plural(leaveAsked.n, "leave request to answer", "leave requests to answer"), "Approve or decline so they can plan", ["hr", "Leave"]);
      for (const d of deadlines) {
        const late = d.dueOn < t.iso;
        add(late ? "late" : "wait", "deadline", `${d.title}`, late ? `Was due ${d.dueOn}` : `Due ${d.dueOn}`, ["hr", "Deadlines"]);
      }
      if (incidents.n) add("late", "incidents", plural(incidents.n, "data incident is open", "data incidents are open"), "Tell the Information Regulator and the people affected, then close it", ["company", "Record"]);
      // Paystack's record against ours (batch 3): a gift where Paystack paid Churpay less than we booked
      if (ps.mismatched) add("late", "paystack", plural(ps.mismatched, "gift where Paystack's share to Churpay differs from our record", "gifts where Paystack's share to Churpay differs from our record"), `${Number(ps.shortCents) > 0 ? `R ${(Number(ps.shortCents) / 100).toLocaleString("en-ZA", { minimumFractionDigits: 2 })} short` : "Checked against Paystack"} in the last 30 days`, ["finance", "Income"]);
      if (delegated.n) add("wait", "delegated", plural(delegated.n, "approval by staff this week", "approvals by staff this week"), "Marked paid, written off or commission paid within their limit; details in Admin › Audit", ["admin", "Audit"]);
      // the runway (money batch): red under 6 months, and a month that cost more than it earned
      if (fin.runway != null && fin.runway < 6) add("late", "runway", `Runway is ${plural(fin.runway, "month", "months")}`, `R ${(Number(fin.cash) / 100).toLocaleString("en-ZA", { maximumFractionDigits: 0 })} in the bank at the current loss: cut costs or bring money in`, ["finance", "Overview"]);
      else if (fin.lastMonth && fin.lastMonth.profit < 0 && fin.lastMonth.income.total > 0 && -fin.lastMonth.profit > 0.2 * fin.lastMonth.income.total) add("wait", "loss", `${monthName(Number(fin.lastMonth.month.slice(0, 4)), Number(fin.lastMonth.month.slice(5, 7)))} cost R ${(-fin.lastMonth.profit / 100).toLocaleString("en-ZA", { maximumFractionDigits: 0 })} more than it earned`, "Look at Finance › Costs", ["finance", "Costs"]);
      if (company.goalsBehind.length) add("wait", "goals", company.goalsBehind.length === 1 ? `Behind on a goal: ${company.goalsBehind[0]}` : plural(company.goalsBehind.length, "goal is behind pace", "goals are behind pace"), "", ["company", "Goals"]);
      if (company.reviewsDue) add("wait", "reviews", plural(company.reviewsDue, "staff review is due", "staff reviews are due"), "A check-in: what went well, what to improve, goals until the next one", ["hr", "Team"]);
      if (company.policyWaiting) add("wait", "policies", plural(company.policyWaiting, "policy acceptance is waiting", "policy acceptances are waiting"), "Published over three days ago; press Remind", ["company", "Policies"]);
      if (company.recordTodo) add("wait", "record", plural(company.recordTodo, "company record line to fill in", "company record lines to fill in"), "Numbers and documents: CIPC, SARS, POPIA, B-BBEE…", ["company", "Record"]);
      if (drifting.length) add("wait", "at-risk", plural(drifting.length, "church is going quiet", "churches are going quiet"), "Giving or check-ins stopped, or an invoice is late: call them before they leave", ["churches", "At risk"]);
      if (kitWaiting.n) add("wait", "kit", plural(kitWaiting.n, "paid church kit order to place", "paid church kit orders to place"), "Order from the supplier, then mark delivered", ["growth", "Kit stock"]);
      if (docs.n) add("wait", "documents", plural(docs.n, "contract or document expires within 30 days", "contracts or documents expire within 30 days"), "Renew them in HR › Team", ["hr", "Team"]);
      // the month-end bank balance, from the 1st until it is in
      if (!bank.n) add("wait", "bank", `Enter ${monthName(prevY, prevM)}’s month-end bank balance`, "So Finance can check the cash against the bank", ["finance", "Overview"]);

      // What's new notes written but not published: churches have not been told (2026-10-19 review: 13 drafts, none out)
      const wn = await safe(db.one(`select count(*)::int as n from owner_updates where published_at is null`), { n: 0 });
      if (wn.n) add("wait", "whats-new", plural(wn.n, "What’s new note waits to be published", "What’s new notes wait to be published"), "Churches have not been told about these yet: read them and publish", ["churches", "What’s new"]);

      const order = { late: 0, wait: 1 };
      items.sort((a, b) => order[a.tone] - order[b.tone]);
      res.json({ date: t.iso, items });
    } catch (err) {
      console.error("[super/today]", err?.message || err, err?.stack);
      res.status(500).json({ error: "Internal server error" });
    }
  });
  return router;
}
