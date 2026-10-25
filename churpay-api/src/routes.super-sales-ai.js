// The CRM's AI routes (founder 2026-10-19: 'build all'). Mounted inside the sales router so every one uses its rules:
// a rep reaches only their own churches (loadLead / scope), the owner all of them. The helpers live in sales-ai.js.
import { repReview } from "./sales-rep-review.js";
import { salesAiOn, readCallNote, writeBrief, writeMessage, readReply, askPipeline, writeCoaching, rateWarmth, transcribeVoice, PURPOSES, LANGUAGES } from "./sales-ai.js";

const SIGNUP_LINK = /^https:\/\/churpay\.com\/onboarding\?rep=[A-Za-z0-9_-]{2,40}$/;

export function mountSalesAi(router, { db, requireSales, wrap, failure, loadLead, loadActor, actor, isRep, scope }) {
  const on = () => { if (!salesAiOn()) throw failure(503, "The CRM's AI is not switched on."); };

  router.get("/sales/ai/status", requireSales, wrap(async (_req, res) => {
    res.json({ on: salesAiOn(), purposes: Object.keys(PURPOSES), languages: LANGUAGES });
  }));

  // 1 call notes: the suggestion only; the rep saves it through the usual entry form
  router.post("/sales/leads/:leadId/ai/note", requireSales, wrap(async (req, res) => {
    on(); await loadActor(req);
    const lead = await loadLead(req, req.params.leadId);
    res.json({ suggestion: await readCallNote(db, { leadId: lead.id, words: req.body?.words, actor: actor(req) }) });
  }));

  // 2 brief: the saved one, written again when the church has news since (or when asked)
  const briefOf = async (req, force) => {
    const lead = await loadLead(req, req.params.leadId);
    const row = await db.one(`select ai_brief, ai_brief_at, last_activity_at from sales_leads where id = $1`, [lead.id]);
    const stale = !row.ai_brief || (row.last_activity_at && row.ai_brief_at && new Date(row.last_activity_at) > new Date(row.ai_brief_at));
    if ((force || stale) && salesAiOn()) {
      try { return await writeBrief(db, { leadId: lead.id, actor: actor(req) }); }
      catch (e) {
        // opening a lead never fails on the AI: the brief it already has, marked as older (the reason is in the log)
        if (force) throw e;
        return { brief: row.ai_brief, at: row.ai_brief_at, empty: !row.ai_brief, stale: true, aiError: e?.message || "The AI could not answer right now." };
      }
    }
    return { brief: row.ai_brief, at: row.ai_brief_at, empty: !row.ai_brief };
  };
  router.get("/sales/leads/:leadId/ai/brief", requireSales, wrap(async (req, res) => { await loadActor(req); res.json(await briefOf(req, false)); }));
  router.post("/sales/leads/:leadId/ai/brief", requireSales, wrap(async (req, res) => { on(); await loadActor(req); res.json(await briefOf(req, true)); }));

  // 3 message: a draft for the rep to read, change and send themselves
  router.post("/sales/leads/:leadId/ai/message", requireSales, wrap(async (req, res) => {
    on(); const me = await loadActor(req);
    const lead = await loadLead(req, req.params.leadId);
    const b = req.body || {};
    const link = SIGNUP_LINK.test(String(b.signupLink || "")) ? String(b.signupLink) : null;
    res.json(await writeMessage(db, { leadId: lead.id, channel: b.channel === "EMAIL" ? "EMAIL" : "WHATSAPP", purpose: String(b.purpose || "follow"),
      language: String(b.language || "en"), extra: b.extra, repName: me?.fullName || "", signupLink: link, actor: actor(req) }));
  }));

  // 4 reply: what the church's answer means, kept on the entry
  router.post("/sales/leads/:leadId/activities/:activityId/ai/read", requireSales, wrap(async (req, res) => {
    on(); await loadActor(req);
    const lead = await loadLead(req, req.params.leadId);
    res.json({ read: await readReply(db, { activityId: req.params.activityId, leadId: lead.id, actor: actor(req) }) });
  }));

  // 5 ask: from the churches this person can see
  router.post("/sales/ai/ask", requireSales, wrap(async (req, res) => {
    on(); await loadActor(req);
    const params = []; const scopeSql = scope(req, params);
    res.json(await askPipeline(db, { question: req.body?.question, scopeSql, params, actor: actor(req), isRep: isRep(req) }));
  }));

  // 8 voice to text: the rep speaks after a call, the words go in the note box (founder 2026-10-25)
  router.post("/sales/leads/:leadId/ai/transcribe", requireSales, wrap(async (req, res) => {
    await loadActor(req);
    const lead = await loadLead(req, req.params.leadId);
    res.json(await transcribeVoice(db, { audio: req.body?.audio, actor: actor(req), churchNames: [lead.churchName].filter(Boolean) }));
  }));
  // the rep review (founder 2026-10-25): the numbers and CHUR AI reading them. A rep sees only their own; the owner any
  // rep or the whole team, with each rep's main figures side by side
  const reviewRep = (req) => (isRep(req) ? actor(req) : (String(req.query.rep || req.body?.rep || "").trim().toLowerCase() || null));
  router.get("/sales/ai/review", requireSales, wrap(async (req, res) => {
    await loadActor(req);
    res.json(await repReview(db, { periodKey: String(req.query.period || ""), repEmail: reviewRep(req) }));
  }));
  router.post("/sales/ai/review", requireSales, wrap(async (req, res) => {
    on(); await loadActor(req);
    res.json(await repReview(db, { periodKey: String(req.body?.period || ""), repEmail: reviewRep(req), write: true, actor: actor(req) }));
  }));
  // 6 coaching: a rep sees their own; the owner the team's or one rep's
  const coachingRep = (req) => (isRep(req) ? actor(req) : (String(req.query.rep || req.body?.rep || "").trim().toLowerCase() || null));
  router.get("/sales/ai/coaching", requireSales, wrap(async (req, res) => {
    await loadActor(req);
    const month = String(req.query.month || "");
    const rep = coachingRep(req);
    const row = await db.oneOrNone(`select data, created_at from sales_ai_reports where month = $1 and coalesce(rep_email, '') = coalesce($2, '')`, [month, rep]);
    res.json(row ? { ...row.data, at: row.created_at } : { empty: true });
  }));
  router.post("/sales/ai/coaching", requireSales, wrap(async (req, res) => {
    on(); await loadActor(req);
    res.json(await writeCoaching(db, { month: String(req.body?.month || ""), repEmail: coachingRep(req), actor: actor(req) }));
  }));

  // 7 warmth: after a person logs something with words in it, the notes get their say in the score (in the background)
  return function warmAfterEntry(req, leadId, note) {
    if (!salesAiOn() || !String(note || "").trim()) return;
    rateWarmth(db, { leadId, actor: actor(req) }).catch((e) => console.error("[sales-ai] warmth", e?.message || e));
  };
}
