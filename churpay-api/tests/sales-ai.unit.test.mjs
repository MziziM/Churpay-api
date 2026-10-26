import assert from "node:assert/strict";
import test from "node:test";
import { readFile } from "node:fs/promises";

// AI in the CRM (founder 2026-10-19: 'build all'). db.js wants a connection string at import; nothing here queries it.
process.env.DATABASE_URL = process.env.DATABASE_URL || "postgres://user:pass@127.0.0.1:5432/never";
const ai = await import("../src/sales-ai.js");

const fakeDb = (rows = {}) => ({
  calls: [],
  async one(sql) { this.calls.push(sql); if (/count\(\*\)::int as n from chur_ai_usage/.test(sql)) return { n: rows.used || 0 }; if (/from sales_leads l left join sales_reps/.test(sql)) return rows.lead; return {}; },
  async any(sql) { this.calls.push(sql); if (/sales_lead_contacts/.test(sql)) return []; if (/from sales_activities a left join/.test(sql)) return rows.acts || []; return []; },
  async none(sql) { this.calls.push(sql); },
  async oneOrNone() { return null; },
});
const lead = { id: "l1", church_name: "Grace Chapel", contact_name: "Pastor Mokoena", stage: "CONTACTED", source: "REFERRAL", rep: "Sarah Khumalo" };
const reply = (obj) => async () => ({ ok: true, json: async () => ({ model: "m", usage: {}, output: [{ type: "message", content: [{ type: "output_text", text: JSON.stringify(obj) }] }] }) });
const env = { OPENAI_API_KEY: "test" };

test("church time to an instant: 10:00 SAST is 08:00 UTC; nonsense is null", () => {
  assert.equal(ai.sastToIso("2026-11-04T10:00"), "2026-11-04T08:00:00.000Z");
  assert.equal(ai.sastToIso("Thursday"), null);
});

test("call notes: the AI's reading is kept to the CRM's own choices", async () => {
  const db = fakeDb({ lead });
  const prev = process.env.OPENAI_API_KEY; process.env.OPENAI_API_KEY = "test";
  try {
    const s = await ai.readCallNote(db, { leadId: "l1", words: "pastor wants demo on the 4th at 10, 220 members", actor: "sarah@x", fetchImpl: reply({ action: "Demo booked", note: "Wants a demo.", nextStep: "Demo", nextStepAt: "2026-11-04T10:00", promising: true, sizeBand: "MEDIUM", interest: "WHATEVER", unsure: null }) });
    assert.equal(s.action, "Demo booked");
    assert.equal(s.nextStepAt, "2026-11-04T08:00:00.000Z");
    assert.equal(s.sizeBand, "MEDIUM");
    assert.equal(s.interest, null, "an answer outside the list is dropped");
    assert.ok(db.calls.some((q) => /chur_ai_usage/.test(q)), "the day's limit is checked");
  } finally { process.env.OPENAI_API_KEY = prev; }
});

test("the daily limit stops a person at 300 a day; switched off it does nothing", async () => {
  await assert.rejects(ai.askModel(fakeDb({ used: 300 }), { instructions: "x", input: "y", surface: "crm_note", actor: "sarah@x", env, fetchImpl: reply({}) }), /300 times today/);
  await assert.rejects(ai.askModel(fakeDb(), { instructions: "x", input: "y", surface: "crm_note", env: { OPENAI_API_KEY: "k", SALES_AI_OFF: "1" } }), /not switched on/);
});

test("the pipeline lines carry what a question needs, one church a line", () => {
  const [line] = ai.pipelineLines([{ church_name: "Zion", rep: "Sarah", stage: "DEMO", town: "Pimville", city: "Soweto", province: "Gauteng", source: "RESEARCH", created_at: "2026-09-01", demo_at: "2026-09-12", last_activity_at: "2026-10-01", promising_at: "2026-10-02" }]);
  assert.match(line, /^Zion \| Sarah \| DEMO \| Pimville\/Soweto\/Gauteng/);
  assert.match(line, /demo 2026-09-12/);
  assert.match(line, /marked promising/);
});

test("the routes keep the CRM's rules: a rep reaches only their churches, the AI never sends or saves by itself", async () => {
  const src = await readFile(new URL("../src/routes.super-sales-ai.js", import.meta.url), "utf8");
  for (const route of ["/ai/note", "/ai/message", "/ai/read"]) assert.match(src, new RegExp(route.replace(/\//g, "\\/") + `[\\s\\S]{0,260}loadLead\\(req`), `${route} checks the lead is theirs`);
  assert.match(src, /const briefOf = async \(req, force\) => \{\s*const lead = await loadLead\(req/, "the brief checks the lead is theirs");
  assert.match(src, /scope\(req, params\)/, "Ask reads only the churches this person can see");
  assert.match(src, /isRep\(req\) \? actor\(req\)/, "a rep's coaching is their own");
  assert.doesNotMatch(src, /sendWhatsApp|sendEmail|\/email/, "no message leaves from the AI routes");
  const lib = await readFile(new URL("../src/sales-ai.js", import.meta.url), "utf8");
  assert.doesNotMatch(lib, /from members|church_household|transactions/, "members' data never goes to the AI");
  assert.match(lib, /recordChurAiUsage/, "every answer is counted in the owner's AI usage");
});

test("a passing OpenAI fault is tried once more, the reason is logged, and opening a lead never fails on the AI", async () => {
  const { askModel } = await import("../src/sales-ai.js");
  const env = { SALES_AI_ENABLED: "true", OPENAI_API_KEY: "test" };
  const fakeDb = { one: async () => ({ n: 0 }), none: async () => {} };
  let calls = 0;
  const flaky = async () => { calls += 1; return calls === 1
    ? { ok: false, status: 500, json: async () => ({ error: { type: "server_error", message: "upstream" } }) }
    : { ok: true, status: 200, json: async () => ({ status: "completed", output: [{ type: "message", content: [{ type: "output_text", text: "Call Pastor Mokoena." }] }] }) }; };
  const logged = []; const errors = []; const keep = console.error; const keepWarn = console.warn;
  console.error = (m) => errors.push(String(m)); console.warn = (m) => logged.push(String(m));
  try {
    const out = await askModel(fakeDb, { instructions: "x", input: "y", surface: "crm_brief", fetchImpl: flaky, env });
    assert.equal(errors.length, 0, "a first try the retry fixed is a warning, not an owner alert (2026-10-26)");
    assert.equal(out, "Call Pastor Mokoena."); assert.equal(calls, 2);
    assert.match(logged.join("\n"), /\[sales-ai\] crm_brief attempt 1: 502 The AI could not answer right now\. · OpenAI 500 server_error upstream/);
  } finally { console.error = keep; console.warn = keepWarn; }
  const routes = await readFile(new URL("../src/routes.super-sales-ai.js", import.meta.url), "utf8");
  assert.match(routes, /if \(force\) throw e;\n\s+return \{ brief: row\.ai_brief, at: row\.ai_brief_at, empty: !row\.ai_brief, stale: true/);
});
