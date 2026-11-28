// Fixes from the 27–28 November 2026 test round (founder: "fix the seven"). The numbers are the findings in
// output/test-round-2026-11-28/findings.md. Real requests for each are in tests/working-lock/flows.mjs.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { claimOnce, repeatKey } from "../src/repeat-guard.js";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

/** A stand-in for the repeat_guards table. */
function fakeDb() {
  const rows = new Map();
  return {
    rows,
    async none(sql, params = []) {
      if (/^update repeat_guards/.test(sql)) { const r = rows.get(params[0]); if (r) r.result_id = params[1]; }
      else if (/^delete from repeat_guards where guard_key = \$1 and result_id is null/.test(sql)) { if (rows.get(params[0])?.result_id == null) rows.delete(params[0]); }
    },
    async oneOrNone(sql, params = []) {
      if (/^insert into repeat_guards/.test(sql)) { if (rows.has(params[0])) return null; rows.set(params[0], { result_id: null }); return { guard_key: params[0] }; }
      if (/^select result_id/.test(sql)) return rows.get(params[0]) || null;
      return null;
    },
  };
}

// 22: a broadcast went out twice on a double click
test("the second identical request is a repeat and gets the first one's result", async () => {
  const db = fakeDb();
  const parts = ["church-1", "user-1", "ALL_MEMBERS", "", "Title", "Body", "IN_APP", ""];
  const first = await claimOnce(db, "broadcast", parts);
  const second = await claimOnce(db, "broadcast", parts, { wait: async () => {} });
  assert.equal(first.first, true);
  assert.equal(second.first, false);
  await first.done("11111111-1111-4111-8111-111111111111");
  assert.equal(await second.result(), "11111111-1111-4111-8111-111111111111");
  assert.equal((await claimOnce(db, "broadcast", [...parts.slice(0, 4), "Another title", ...parts.slice(5)])).first, true, "different words are a different send");
  assert.equal((await claimOnce(db, "broadcast", ["church-2", ...parts.slice(1)])).first, true, "another church is a different send");
  assert.notEqual(repeatKey("a", ["ab", "c"]), repeatKey("a", ["a", "bc"]), "parts do not run together");
});

test("a send that failed before saving anything frees the claim, and a missing table never blocks a send", async () => {
  const db = fakeDb();
  const first = await claimOnce(db, "broadcast", ["x"]);
  await first.release();
  assert.equal((await claimOnce(db, "broadcast", ["x"])).first, true);
  const broken = { none: async () => { const e = new Error("no table"); e.code = "42P01"; throw e; }, oneOrNone: async () => null };
  assert.equal((await claimOnce(broken, "broadcast", ["x"])).first, true);
});

test("the broadcast route claims the send, answers a repeat with the first broadcast, and frees the claim on failure", () => {
  const main = read("src/routes.payments.js");
  assert.match(main, /sendClaim = await claimOnce\(db, "broadcast", \[churchId, req\.user\?\.id, segmentKey,/);
  assert.match(main, /if \(!sendClaim\.first\) \{\s+const firstId = await sendClaim\.result\(\);[\s\S]{0,300}if \(existing\) return answerAlreadySent\(existing\);\s+return res\.status\(409\)/);
  assert.match(main, /await sendClaim\.done\(broadcastRow\.id\);/);
  assert.match(main, /if \(sendClaim\?\.first\) await sendClaim\.release\(\);/);
  assert.match(read("migrations/20261128_0900__repeat_guards.sql"), /create table if not exists repeat_guards/);
});

// 21: a member who switched WhatsApp off in the app still got WhatsApp if they once said yes at the visitor desk
test("the member's own WhatsApp switch wins over a yes kept on the church's profile of them", () => {
  const router = read("src/messaging-router.js");
  assert.match(router, /case when mmc\.member_id is not null then mmc\.whatsapp_opt_in else coalesce\(p\.whatsapp_consent, false\) end\) as "whatsappConsent"/);
  assert.doesNotMatch(router, /whatsapp_consent, false\) or coalesce\(mmc\.whatsapp_opt_in/);
  const visiting = read("src/visiting-members.js");
  assert.match(visiting, /coalesce\(\(select whatsapp_opt_in from member_message_consent[^)]*\),\s+\(select whatsapp_consent from church_member_profiles/);
});
