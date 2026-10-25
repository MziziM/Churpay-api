// A church whose online giving is paused is told in writing, and told again when it is back on (founder 2026-10-25:
// 'paused the church because of this email but no written email' — Raise Tabernacle was paused with no email).
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("the paused and back-on emails say why, what still works and what to do", async () => {
  const { buildChurchGivingNotice } = await import("../src/church-giving-notice.js");
  const paused = buildChurchGivingNotice({ kind: "PAUSED", churchName: "Raise Tabernacle", reason: "Paystack could not pay your gifts into the church's bank account." });
  assert.equal(paused.subject, "Online giving is paused for Raise Tabernacle");
  const text = `${paused.text}\n${paused.html}`;
  assert.match(text, /Paystack could not pay your gifts into the church's bank account\./);
  assert.match(text, /Cash records, check-in, the app and the admin portal/);
  assert.match(text, /Gifts already made are safe/);
  assert.match(text, /bank letter or stamped statement/);
  const back = buildChurchGivingNotice({ kind: "RESUMED", churchName: "Raise Tabernacle" });
  assert.equal(back.subject, "Online giving is back on for Raise Tabernacle");
});

test("pausing emails the church, a paused church can be emailed again, and reconnecting says it is back on", async () => {
  const src = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  const pause = src.slice(src.indexOf('router.post("/churches/:churchId/paystack/disconnect"'), src.indexOf('router.post("/churches/:churchId/paystack/pause-notice"'));
  assert.match(pause, /sendChurchGivingNotice\(req, \{ churchId, churchName: church\.name, kind: "PAUSED"/);
  assert.match(src, /router\.post\("\/churches\/:churchId\/paystack\/pause-notice", requireSuperOwner/);
  assert.match(src, /wasPaused && paystackStatus\?\.connected \? await sendChurchGivingNotice\(req, \{ churchId, churchName: church\.name, kind: "RESUMED" \}\)/);
  assert.match(src, /lower\(coalesce\(m\.role, ''\)\) in \('admin', 'pastor'\)/);
  const ui = await readFile(new URL("../public/super/app.js", import.meta.url), "utf8");
  assert.match(ui, /el\.pauseNoticeChurchBtn\.hidden = !isPaused;/);
  const html = await readFile(new URL("../public/super/index.html", import.meta.url), "utf8");
  assert.match(html, /id="pauseNoticeChurchBtn"[^>]*hidden>Email the church why</);
});
