// Church data walls: people of Church B call every church-side route with Church A's record ids (in the address, the
// query string and the body). Used by tests/church-data-walls.integration.test.mjs (founder 2026-11-03: 'yes start now
// all of them'). Pure functions over a running API: the test owns the database and the server.

const PUBLIC_PATH = /^\/api\/public\/|\.html$|^\/give\b|^\/g\/|^\/t\/|^\/f\/|^\/o\/|^\/p\/|^\/l\/|^\/jobs\/|^\/\.well-known|^\/apple-app/;
const SKIP_PATH = /^\/api\/super|^\/super|webhook|\/auth\/|\/login|\/logout|refresh|password|\/passkeys/;
// by design (visiting members): a visitor's check-in message names their home church to the host church, and a
// member who checks in as a visitor at another church's service is told which church they checked in at
const BY_DESIGN = [
  { path: /reliability\/notifications\/(outbox|delivery-events)$/, text: /homeChurchName|VISITING_CHECK/ },
  { path: /^\/api\/church-life\/(online-visit|visit-checkin)$/, text: /churchName/ },
];

const snake = (s) => s.replace(/([a-z])([A-Z])/g, "$1_$2").toLowerCase();

/** The likeliest tables for a route parameter, from its name or (for :id) the path segment before it. */
function tablesFor(tables, param, segs, i) {
  let stem = param;
  if (/^id$/i.test(stem)) stem = segs.slice(0, i).reverse().find((s) => s && !s.startsWith(":")) || "";
  stem = snake(stem).replace(/_?id$/, "").replace(/-/g, "_");
  if (!stem) return [];
  const sing = stem.replace(/ies$/, "y").replace(/s$/, "");
  const score = (t) => (t === stem || t === `${sing}s` || t === `church_${sing}s` || t === `church_${stem}` ? 0 : t.endsWith(`${sing}s`) || t.endsWith(stem) ? 1 : t.includes(sing) ? 2 : 9);
  return tables.filter((t) => score(t) < 9).sort((a, b) => score(a) - score(b)).slice(0, 3);
}

/** Calls for routes with record ids in the address: one url per likely table of the last id. */
export function pathCalls(routes, idsA, churchA, methods) {
  const tables = Object.keys(idsA);
  const seen = new Set();
  const calls = [];
  for (const r of routes) {
    if (!r.path.includes(":") || SKIP_PATH.test(r.path) || !methods.includes(r.method)) continue;
    const key = `${r.method} ${r.path}`;
    if (seen.has(key)) continue;
    seen.add(key);
    const segs = r.path.split("/");
    const params = segs.map((s, i) => (s.startsWith(":") ? { i, name: s.slice(1) } : null)).filter(Boolean);
    const choices = params.map((p) => {
      if (/^(churchId|organizationId|orgId)$/i.test(p.name)) return [churchA]; // a church in the address is Church A itself
      const ts = tablesFor(tables, p.name, segs, p.i);
      return ts.length ? ts.map((t) => idsA[t][0]) : ["x"];
    });
    const last = choices.length - 1;
    for (const pick of choices[last]) {
      const url = segs.map((s, i) => {
        const k = params.findIndex((p) => p.i === i);
        return k < 0 ? s : encodeURIComponent(k === last ? pick : choices[k][0]);
      }).join("/");
      calls.push({ method: r.method, path: r.path, url, askedId: pick });
    }
  }
  return calls;
}

/** Calls for routes without ids in the address: Church A's ids ride in the query string (reads) or the body (writes). */
export function bodyCalls(routes, idsA, kind) {
  const one = (t) => (idsA[t] || [])[0];
  const two = (t) => idsA[t] || [];
  const ids = {
    fundId: one("funds"), campusId: one("church_campuses"), serviceId: one("church_services"), memberId: one("members"), memberPk: one("members"),
    childMemberPk: one("members"), assignedMemberId: one("members"), pastorMemberPk: one("members"), usedByMemberPk: one("members"), ownerMemberId: one("members"),
    headMemberPk: one("members"), keepMemberPk: one("members"), mergeMemberPk: two("members")[1], memberIds: two("members"), memberPks: two("members"),
    mergeMemberPks: two("members").slice(1), ministryId: one("church_ministries"), ministryRoleId: one("church_ministry_roles"), roleId: one("church_ministry_roles"),
    ticketTypeId: one("church_event_ticket_types"), eventId: one("church_events"), resourceId: one("church_resources"), groupId: one("church_groups"),
    householdId: one("church_households"), expenseId: one("church_expenses"), countIds: two("church_cash_counts"), cashCountIds: two("church_cash_counts"),
    projectId: one("church_projects"), categoryId: one("church_finance_categories"), budgetId: one("church_expense_budgets"), pledgeId: one("church_pledges"),
    payoutId: one("church_payouts"), transactionId: one("transactions"), paymentIntentId: one("payment_intents"), recurringGivingId: one("recurring_givings"),
    activityId: one("church_calendar_activities"), formId: one("churpay_forms"), broadcastId: one("church_broadcasts"), employeeId: one("church_payroll_employees"),
    runId: one("church_payroll_runs"), assetId: one("church_assets"), liabilityId: one("church_liabilities"), certificateId: one("church_tax_certificates"),
    prayerRequestId: one("church_prayer_requests"), testimonyId: one("church_testimonies"),
  };
  const filler = {
    name: "Walls test", title: "Walls test", fullName: "Walls Test", firstName: "Walls", lastName: "Test", amount: 100, total: 100, baseSalary: 1000,
    date: "2026-11-10", startsOn: "2026-11-10", startsAt: "2026-11-10T08:00:00+02:00", endsAt: "2026-11-10T10:00:00+02:00", notes: "walls", description: "walls",
    reason: "walls", email: "walls@test.local", phone: "0710000000", quantity: 1, version: 1, status: "ACTIVE", message: "walls", body: "walls", items: [],
  };
  const query = new URLSearchParams(Object.fromEntries(Object.entries(ids).filter(([, v]) => typeof v === "string"))).toString();
  const seen = new Set();
  const calls = [];
  for (const r of routes) {
    if (r.path.includes(":") || SKIP_PATH.test(r.path)) continue;
    const read = kind === "read" && r.method === "GET";
    const write = kind === "write" && ["POST", "PUT", "PATCH"].includes(r.method);
    if (!read && !write) continue;
    const key = `${r.method} ${r.path}`;
    if (seen.has(key)) continue;
    seen.add(key);
    calls.push(read ? { method: "GET", path: r.path, url: `${r.path}?${query}` } : { method: r.method, path: r.path, url: r.path, body: { ...filler, ...ids } });
  }
  return { calls, askedIds: Object.values(ids).flat().filter(Boolean) };
}

/** Runs calls as each role; returns every answer with the text around any mention of Church A. */
export async function runCalls(base, calls, tokens, roles, { churchA, nameA, askedIds = [], concurrency = 6 } = {}) {
  const queue = [];
  for (const c of calls) for (const role of roles) if (tokens[role]) queue.push([c, role]);
  const out = [];
  let i = 0;
  await Promise.all(Array.from({ length: concurrency }, async () => {
    while (i < queue.length) {
      const [c, role] = queue[i++];
      const headers = { Authorization: `Bearer ${tokens[role]}`, "Content-Type": "application/json" };
      const body = c.method === "GET" || c.method === "DELETE" ? undefined : JSON.stringify(c.body || {});
      let status = 0;
      let text = "";
      try {
        const res = await fetch(base + c.url, { method: c.method, headers, body, redirect: "manual" });
        status = res.status;
        text = (await res.text()).slice(0, 300000);
      } catch (err) {
        text = String(err?.message || err);
      }
      const marks = [churchA, nameA, c.askedId, ...askedIds].filter((m) => m && m.length > 8);
      const ctx = [];
      for (const m of marks) {
        let at = text.indexOf(m);
        for (let n = 0; at >= 0 && n < 4; n++, at = text.indexOf(m, at + 1)) ctx.push(text.slice(Math.max(0, at - 90), at + m.length + 30));
      }
      out.push({ role, method: c.method, path: c.path, url: c.url, askedId: c.askedId, status, ctx: ctx.slice(0, 12) });
    }
  }));
  return out;
}

/**
 * The leaks among the answers: a 2xx from a non-public route that still mentions Church A once the ids the caller
 * itself sent are taken out ("fundId":"<A id>" echoed in filters is not a leak).
 */
export function leaks(answers, { churchA, nameA, askedIds = [] }) {
  const found = new Map();
  for (const a of answers) {
    if (a.status < 200 || a.status >= 300 || !a.ctx.length || PUBLIC_PATH.test(a.path)) continue;
    const text = a.ctx.join(" ¦ ").replace(/"[A-Za-z]*(Id|Pk|Ids|Pks)"\s*:\s*(\[[^\]]*\]|"[^"]*")/g, "");
    const hit = text.includes(churchA) || text.includes(nameA) || [a.askedId, ...askedIds].some((x) => x && x.length > 8 && text.includes(x));
    if (!hit || BY_DESIGN.some((d) => d.path.test(a.path) && d.text.test(text))) continue;
    const key = `${a.method} ${a.path}`;
    if (!found.has(key)) found.set(key, { ...a, text: text.slice(0, 240) });
  }
  return [...found.values()];
}
