import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

test("support has a clock (2026-10-09): first answer recorded, church told, a day's wait is red on Today", async () => {
  const sql = await readFile(new URL("../migrations/20261009_0900__support_clock.sql", import.meta.url), "utf8");
  assert.match(sql, /add column if not exists first_response_at timestamptz/);
  assert.match(sql, /author <> 'Church administrator'/, "backfilled from Churpay's replies, not the church's own");
  const cont = await readFile(new URL("../src/routes.support-continuity.js", import.meta.url), "utf8");
  assert.match(cont, /first_response_at=coalesce\(first_response_at, now\(\)\)/);
  assert.match(cont, /title: "We have your question"/);
  assert.match(cont, /title: "Churpay answered your question"/);
  assert.match(cont, /sendWhatsApp: false/, "support notices go in-app and by email, never as a WhatsApp unit");
  const sup = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(sup, /if \(status !== "OPEN"\) sets\.push\("first_response_at = coalesce\(first_response_at, now\(\)\)"\)/);
  assert.match(sup, /as "waitingSince"/);
  assert.match(sup, /waitingHours: row\.waitingSince \? Math\.round/);
  const today = await readFile(new URL("../src/routes.super-today.js", import.meta.url), "utf8");
  assert.match(today, /first_response_at is null and created_at < now\(\) - interval '24 hours'/);
  assert.match(today, /add\("late", "tickets-late"/);
});
