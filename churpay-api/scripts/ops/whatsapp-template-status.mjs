#!/usr/bin/env node
// READ-ONLY. Has Meta approved our WhatsApp templates? For each template Churpay knows, this asks Twilio:
//   - is there a template registered under that name (churpay_<key>_…), and what does Meta say about it
//     (approved, pending, rejected with the reason);
//   - is its ID in TWILIO_CONTENT_SIDS_JSON on this server, which is what makes Churpay use it.
// It creates nothing, submits nothing and changes nothing. No secret is printed.
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/whatsapp-template-status.mjs"
//   … whatsapp-template-status.mjs --only=visitor_thanks_warm,visitor_invite_warm,visitor_second_invite,visitor_welcome_back
import twilio from "twilio";
import { WHATSAPP_CONTENT_TEMPLATE_BODIES } from "../../src/messaging-twilio.js";

const sid = process.env.TWILIO_ACCOUNT_SID;
const token = process.env.TWILIO_AUTH_TOKEN;
if (!sid || !token) { console.error("TWILIO_ACCOUNT_SID / TWILIO_AUTH_TOKEN missing: run with --env-file=/etc/churpay/churpay-api.env"); process.exit(2); }
const onlyArg = (process.argv.find((a) => a.startsWith("--only=")) || "").slice(7);
const only = onlyArg ? onlyArg.split(",").map((k) => k.trim()).filter(Boolean) : null;
let inUse = {};
try { inUse = JSON.parse(process.env.TWILIO_CONTENT_SIDS_JSON || "{}") || {}; } catch { inUse = {}; }

const client = twilio(sid, token);
const listed = await client.content.v1.contents.list({ limit: 1000 });
// A registration is this template when its name says so (churpay_<key>…) or, since most registrations carry no name
// at Twilio (2026-11-23: 94 listed, 3 named), when its words are exactly this template's words.
const bodyOf = (c) => String(c?.types?.["twilio/text"]?.body || c?.types?.["twilio/text"]?.Body || "").trim();
const isTemplate = (c, key) => { const n = String(c?.friendlyName || ""); const words = String(WHATSAPP_CONTENT_TEMPLATE_BODIES[key] || "").trim(); return n === "churpay_" + key || n.startsWith("churpay_" + key + "_") || (!!words && bodyOf(c) === words); };
const all = listed;
console.log(`Twilio lists ${listed.length} templates.\n`);
async function approvalOf(contentSid) {
  try {
    const a = await client.content.v1.contents(contentSid).approvalFetch().fetch();
    const w = a?.whatsapp && typeof a.whatsapp === "object" ? a.whatsapp : {};
    return { status: String(w.status || w.approval_status || "unknown").toLowerCase(), reason: w.rejection_reason || w.rejectionReason || "", category: w.category || "" };
  } catch (err) {
    return { status: "not submitted", reason: "", category: "" };
  }
}
const keys = (only || Object.keys(WHATSAPP_CONTENT_TEMPLATE_BODIES)).filter((k) => WHATSAPP_CONTENT_TEMPLATE_BODIES[k] || (only && only.includes(k)));
const tally = {};
const inUseTally = {};
for (const key of keys) {
  // every registration of this template, newest first (a rejected one may have been made again)
  const found = all.filter((c) => isTemplate(c, key)).sort((a, b) => new Date(b.dateCreated) - new Date(a.dateCreated));
  const used = String(inUse[key] || "");
  if (!found.length && !used) { console.log(`${key}\n   Twilio's list has no registration with this template's name or words: it has not been sent to Meta.\n`); tally["not sent"] = (tally["not sent"] || 0) + 1; continue; }
  const list = found.length ? found : [{ sid: used, friendlyName: "(ID from this server's settings)", dateCreated: null }];
  console.log(key);
  let headline = "";
  if (found.length > 3) console.log(`   ${found.length} registrations with these words; the newest 3:`);
  for (const c of list.slice(0, 3)) {
    const a = await approvalOf(c.sid);
    const made = c.dateCreated ? new Date(c.dateCreated).toLocaleDateString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", year: "numeric" }) : "-";
    const mark = c.sid === used ? "IN USE by Churpay" : "not in use";
    console.log(`   ${a.status.toUpperCase()}${a.category ? " · " + a.category : ""} · made ${made} · ${mark}${a.reason ? "\n      Meta's reason: " + String(a.reason).slice(0, 300) : ""}`);
    if (!headline) headline = a.status;
  }
  if (used && !list.slice(0, 3).some((c) => c.sid === used)) {
    // the registration Churpay really sends with is an older one, or one with other words: say what Meta says of IT
    const a = await approvalOf(used);
    let words = "", made = "-";
    try { const c = await client.content.v1.contents(used).fetch(); words = bodyOf(c); made = c.dateCreated ? new Date(c.dateCreated).toLocaleDateString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "short", year: "numeric" }) : "-"; } catch { words = ""; }
    const same = words && words === String(WHATSAPP_CONTENT_TEMPLATE_BODIES[key] || "").trim();
    console.log(`   ${a.status.toUpperCase()}${a.category ? " · " + a.category : ""} · made ${made} · IN USE by Churpay${words ? (same ? "" : " · its words differ from the words in Churpay's code") : " · Twilio does not know this ID"}`);
    inUseTally[a.status] = (inUseTally[a.status] || 0) + 1;
  } else if (used) { const hit = list.find((c) => c.sid === used); if (hit) { const a = await approvalOf(used); inUseTally[a.status] = (inUseTally[a.status] || 0) + 1; } }
  if (!used) console.log("   Its ID is not in this server's settings yet: Churpay sends the older wording until it is added.");
  console.log("");
  tally[headline] = (tally[headline] || 0) + 1;
}
console.log(Object.entries(tally).map(([k, n]) => `${n} ${k}`).join(" · "));
console.log("The ones Churpay sends with: " + (Object.entries(inUseTally).map(([k, n]) => `${n} ${k}`).join(" · ") || "none"));
process.exit(0);
