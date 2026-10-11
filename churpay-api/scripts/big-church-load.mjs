// Local-only load check for a big church (see scripts/big-church-seed notes in docs). Never point this at production:
// it refuses any host but localhost and any database whose name does not end in _test.
//   ALLOW_LOCAL_LOAD=1 DATABASE_URL=postgresql://localhost:5432/churpay_load_test node scripts/big-church-load.mjs
const base = new URL(process.env.LOAD_BASE_URL || "http://localhost:4011");
const dbUrl = new URL(process.env.DATABASE_URL || "http://invalid");
if (process.env.ALLOW_LOCAL_LOAD !== "1" || !["localhost", "127.0.0.1"].includes(base.hostname) || !["localhost", "127.0.0.1"].includes(dbUrl.hostname) || !dbUrl.pathname.endsWith("_test")) {
  throw new Error("Local only: set ALLOW_LOCAL_LOAD=1, a localhost LOAD_BASE_URL and a localhost *_test DATABASE_URL.");
}
const { signUserToken } = await import("../src/auth.js");
const { db } = await import("../src/db.js");
const CHURCH = process.env.LOAD_CHURCH_ID || "bb9aff20-f3d6-49d3-becc-7ada24fcc347";
// crowd sizes: LOAD_CROWD members open the app and check in, LOAD_SIGNINS of them sign in (defaults: a 3,000 church)
const CROWD = Number(process.env.LOAD_CROWD || 600);
const SIGNINS = Math.min(CROWD, Number(process.env.LOAD_SIGNINS || 300));
const admin = await db.one("select id from members where church_id=$1 and role='admin' order by created_at limit 1", [CHURCH]);
const members = await db.any("select id, email from members where church_id=$1 and member_id like 'LT%' order by member_id limit $2", [CHURCH, CROWD]);
const service = await db.oneOrNone("select id from church_services where church_id=$1 and service_date = current_date order by created_at desc limit 1", [CHURCH]);
const adminToken = await signUserToken({ id: admin.id });

const pct = (a, p) => Math.round(a[Math.min(a.length - 1, Math.ceil(a.length * p) - 1)]);
async function hit(path, { token, method = "GET", body } = {}) {
  const t = performance.now();
  let status = 0;
  try {
    const r = await fetch(new URL(path, base), { method, headers: { ...(token ? { authorization: `Bearer ${token}` } : {}), ...(body ? { "content-type": "application/json" } : {}) }, body: body ? JSON.stringify(body) : undefined });
    status = r.status; await r.arrayBuffer();
  } catch { status = -1; }
  return { ms: performance.now() - t, status };
}
async function burst(name, jobs, concurrency) {
  let i = 0; const ms = [], codes = {}; const t0 = performance.now();
  await Promise.all(Array.from({ length: concurrency }, async () => { while (i < jobs.length) { const r = await jobs[i++](); ms.push(r.ms); codes[r.status] = (codes[r.status] || 0) + 1; } }));
  ms.sort((a, b) => a - b); const secs = (performance.now() - t0) / 1000;
  return { name, requests: jobs.length, concurrency, seconds: +secs.toFixed(1), perSecond: +(jobs.length / secs).toFixed(1), p50: pct(ms, 0.5), p95: pct(ms, 0.95), max: Math.round(ms.at(-1)), codes };
}

const year = new Date().getFullYear();
const portal = ["/api/admin/dashboard/totals", "/api/admin/dashboard/transactions/recent", "/api/admin/dashboard/payment-alerts", "/api/admin/operations/insights", "/api/admin/operations/attendance", "/api/admin/members?limit=50", "/api/admin/members?limit=50&search=khumalo", "/api/admin/church-life/member-profiles?limit=50", "/api/admin/church-life/member-profiles?limit=50&offset=2500", "/api/admin/households/workspace", "/api/admin/church-life/services", "/api/admin/church-life/check-ins/live", "/api/admin/church-life/followups", "/api/admin/church-life/groups", "/api/admin/statements/summary", `/api/admin/reports/annual-summary?year=${year}`, "/api/admin/reports/digital-growth", "/api/admin/section18a/certificates", "/api/admin/payouts", "/api/admin/pledges", "/api/admin/expenses", "/api/admin/assets", "/api/admin/cash-givings", "/api/admin/church-life/broadcast-audiences", "/api/admin/operations/reliability/summary"];
const out = { portalPages: [], bursts: [] };
for (const p of portal) {
  const cold = await hit(p, { token: adminToken }); const warm = []; for (let k = 0; k < 3; k++) warm.push((await hit(p, { token: adminToken })).ms);
  out.portalPages.push({ path: p, status: cold.status, coldMs: Math.round(cold.ms), warmMs: Math.round(Math.min(...warm)) });
}
out.portalPages.sort((a, b) => b.coldMs - a.coldMs);

// Launch Sunday: different members sign in from one address, 30 at a time.
out.bursts.push(await burst(`sign-in rush (${SIGNINS} members, one address)`, members.slice(0, SIGNINS).map((m) => () => hit("/api/auth/login/member", { method: "POST", body: { identifier: m.email, password: "LoadTest#2026" } })), 30));
// The app opening for 600 members at once.
const tokens = await Promise.all(members.map((m) => signUserToken({ id: m.id })));
const appPaths = ["/api/auth/me", "/api/funds", "/api/payment-intents/pricing-preview?amount=500", "/api/church-life/services"];
out.bursts.push(await burst(`app open (${members.length} members × 4 calls)`, tokens.flatMap((t) => appPaths.map((p) => () => hit(p, { token: t }))), 60));
// Arrival: 600 members check in to the service within a few minutes.
if (service) out.bursts.push(await burst(`check-in rush (${members.length} members)`, tokens.map((t) => () => hit("/api/church-life/check-ins", { token: t, method: "POST", body: { serviceId: service.id, method: "QR" } })), 40));
// The admin watching the dashboard while all of that happens.
out.bursts.push(await burst("portal under load (dashboard ×200)", Array.from({ length: 200 }, (_, k) => () => hit(portal[k % 6], { token: adminToken })), 10));
console.log(JSON.stringify(out, null, 1));
await db.$pool?.end?.();
process.exit(0);
