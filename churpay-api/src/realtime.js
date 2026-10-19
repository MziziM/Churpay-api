// Live updates (founder 2026-10-08: "can we make crm and owner to be in real time"). Database triggers announce each
// change on the churpay_live channel (migrations/20261008_1900__live_updates.sql); this process listens on one
// connection of its own and hands each announcement to the portals that are open on it (GET /api/super/stream). An
// announcement carries table and ids only; the page then refetches through its normal, access-checked routes.
import { createListenClient } from "./db.js";

export const LIVE_CHANNEL = "churpay_live";
const subscribers = new Set();
let client = null;
let starting = null;
let retryTimer = null;
let retryMs = 5000;
let failures = 0;
let dropped = false;
// a dropped connection (read ECONNRESET when the database or network closes it) is routine and reconnects in 5 s,
// so it is a warning; the owner is alerted only when listening keeps failing (2026-10-11)
const ALERT_AFTER_FAILURES = 3;

// who may hear about which table: a rep only about their own churches and their own notifications
const STAFF_TABLES = {
  ACCOUNTANT: new Set(["transactions", "church_subscription_invoices", "church_payouts"]),
  HR: new Set(["team_expense_claims", "team_leave", "company_incidents", "team_time_entries", "team_extra_hours"]),
};
const SALES_LEAD_TABLES = new Set(["sales_leads", "sales_activities", "sales_proposals"]);
export function visibleTo(ev, role, email) {
  if (!ev || !ev.t) return false;
  const me = String(email || "").toLowerCase();
  if (role === "OWNER" || role === "SUPPORT" || role === "STANDBY") return true;
  if (role === "SALES") {
    if (SALES_LEAD_TABLES.has(ev.t)) return Boolean(me) && (ev.o === me || ev.po === me);
    if (ev.t === "sales_notifications") return Boolean(me) && ev.r === me;
    return false;
  }
  return Boolean(STAFF_TABLES[role]?.has(ev.t));
}

function scheduleRetry() {
  if (retryTimer || !subscribers.size) return;
  // a read-only standby database refuses LISTEN: back off to every 5 minutes instead of trying every 5 seconds
  retryTimer = setTimeout(() => { retryTimer = null; start().catch(() => {}); }, retryMs);
  retryMs = Math.min(retryMs * 2, 300000);
  retryTimer.unref?.();
}

async function start() {
  if (client) return client;
  if (starting) return starting;
  starting = (async () => {
    const c = createListenClient();
    c.on("notification", (msg) => {
      if (msg.channel !== LIVE_CHANNEL) return;
      let ev; try { ev = JSON.parse(msg.payload); } catch { return; }
      for (const fn of subscribers) { try { fn(ev); } catch { /* one page never stops the others */ } }
    });
    const drop = () => { if (client === c) client = null; c.removeAllListeners("notification"); c.end().catch(() => {}); scheduleRetry(); };
    c.on("error", (err) => { console.warn("[realtime] connection dropped, reconnecting", err?.message || err); dropped = true; drop(); });
    c.on("end", () => { if (client === c) { client = null; scheduleRetry(); } });
    try {
      await c.connect();
      await c.query(`listen ${LIVE_CHANNEL}`);
    } catch (err) { c.end().catch(() => {}); throw err; }
    client = c; retryMs = 5000;
    if (failures || dropped) console.log("[realtime] listening again");
    failures = 0; dropped = false;
    return c;
  })().catch((err) => {
    failures += 1;
    const msg = err?.message || err;
    if (failures === ALERT_AFTER_FAILURES) console.error("[realtime] could not listen (pages fall back to their own refresh)", msg);
    else if (failures < ALERT_AFTER_FAILURES) console.warn("[realtime] could not listen yet, retrying", msg);
    scheduleRetry(); return null;
  }).finally(() => { starting = null; });
  return starting;
}

// the listener starts with the first open page, so the worker process and tests never open it
export function subscribe(fn) {
  subscribers.add(fn);
  start().catch(() => {});
  return () => { subscribers.delete(fn); };
}
export function liveStatus() { return { listening: Boolean(client), subscribers: subscribers.size }; }
