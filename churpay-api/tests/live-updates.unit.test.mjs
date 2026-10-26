import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// db.js insists on a connection string at import; nothing here connects
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { visibleTo } = await import("../src/realtime.js");

test("live updates: a rep hears only about their own churches and notifications; staff only about their part (2026-10-08)", () => {
  const lead = { t: "sales_leads", lead: "x", o: "sine@churpay.com", po: "sine@churpay.com" };
  assert.equal(visibleTo(lead, "OWNER", "super@churpay.com"), true);
  assert.equal(visibleTo(lead, "SALES", "sine@churpay.com"), true);
  assert.equal(visibleTo(lead, "SALES", "other@churpay.com"), false);
  assert.equal(visibleTo({ ...lead, o: "other@churpay.com" }, "SALES", "sine@churpay.com"), true, "a church taken from them: they see it leave");
  assert.equal(visibleTo({ t: "sales_leads", o: null, po: null }, "SALES", "sine@churpay.com"), false, "unassigned churches are the owner's");
  assert.equal(visibleTo({ t: "sales_notifications", r: "sine@churpay.com" }, "SALES", "sine@churpay.com"), true);
  assert.equal(visibleTo({ t: "transactions" }, "SALES", "sine@churpay.com"), false);
  assert.equal(visibleTo({ t: "transactions" }, "ACCOUNTANT", "a@x"), true);
  assert.equal(visibleTo({ t: "sales_leads", o: "a@x" }, "ACCOUNTANT", "a@x"), false);
  assert.equal(visibleTo({ t: "team_leave" }, "HR", "h@x"), true);
  assert.equal(visibleTo({ t: "app_error_events" }, "STANDBY", "s@x"), true);
  assert.equal(visibleTo(null, "OWNER", ""), false);
});

test("live updates: triggers never break the write, carry ids only, and the stream is never compressed or buffered", async () => {
  const sql = await readFile(new URL("../migrations/20261008_1900__live_updates.sql", import.meta.url), "utf8");
  assert.match(sql, /exception when others then null;/);
  assert.match(sql, /json_build_object\('t', TG_TABLE_NAME, 'op', left\(TG_OP, 1\), 'id', rec\.id, 'lead', lead, 'o', o, 'po', po, 'r', r\)/);
  for (const t of ["sales_leads", "sales_activities", "sales_notifications", "transactions", "app_error_events"]) assert.ok(sql.includes(`['${t}',`), t);
  const stream = await readFile(new URL("../src/routes.super-stream.js", import.meta.url), "utf8");
  assert.match(stream, /"X-Accel-Buffering": "no"/);
  assert.match(stream, /HEARTBEAT_MS = 20000/, "nginx closes a quiet proxy after 65 s");
  assert.match(stream, /requireSuperRole\("OWNER", "SUPPORT", "SALES", "ACCOUNTANT", "HR", "STANDBY"\)/);
  const index = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(index, /if \(req\.path === "\/api\/super\/stream"\) return false;/);
  const live = await readFile(new URL("../public/super/live.js", import.meta.url), "utf8");
  assert.match(live, /Authorization:'Bearer '\+token\(\)/, "the sign-in travels in a header, never in the address");
  assert.doesNotMatch(live, /stream\?token=/);
});

test("a fixed error or bounce leaves an open owner portal by itself (founder 2026-10-26)", async () => {
  const sql = await readFile(new URL("../migrations/20261026_1700__live_alerts.sql", import.meta.url), "utf8");
  assert.match(sql, /\['app_error_events', 'insert or update of resolved_at'\]/);
  assert.match(sql, /\['email_bounces', 'insert or update of resolved_at'\]/);
  const html = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(html, /PORTAL_TABLES=\{[^}]*app_error_events:1,email_bounces:1/);
});
