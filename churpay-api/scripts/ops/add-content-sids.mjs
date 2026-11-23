#!/usr/bin/env node
// Tells this server to use WhatsApp templates that were registered at Twilio after it was set up. Churpay sends a
// template only when its ID is in TWILIO_CONTENT_SIDS_JSON in the server's settings file; a template sent to Meta
// later (the four warm visitor messages, 2026-11-23) is not there until this adds it.
//
// For each template named, it asks Twilio for the newest registration (churpay_<key>_…) and puts that ID in the
// settings file beside the ones already there. Nothing is typed by hand. It never removes or changes another
// template's ID, backs the file up first, and prints no secret.
//
// Dry run by default: it shows what it would add. Add --apply to write the file. Then reload the API so it reads it.
// Run it on each server (churpay-jnb, then churpay-jnb-standby):
//
//   ssh churpay-jnb "cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env scripts/ops/add-content-sids.mjs --only=visitor_thanks_warm,visitor_invite_warm,visitor_second_invite,visitor_welcome_back"
//   … add-content-sids.mjs --only=… --apply && pm2 reload churpay-api --update-env
import { readFileSync, writeFileSync, copyFileSync, accessSync, constants } from "node:fs";
import twilio from "twilio";
import { WHATSAPP_CONTENT_TEMPLATE_BODIES } from "../../src/messaging-twilio.js";

const FILE = process.env.CHURPAY_ENV_FILE || "/etc/churpay/churpay-api.env";
const apply = process.argv.includes("--apply");
// --set=key=HX…,key2=HX… gives the IDs outright (as the registering command printed them) when Twilio's list does not
// show a registration yet; each ID is checked with Twilio and must belong to that template.
const given = Object.fromEntries(((process.argv.find((a) => a.startsWith("--set=")) || "").slice(6)).split(",").map((p) => p.trim()).filter(Boolean).map((p) => p.split("=")));
for (const [k, v] of Object.entries(given)) { if (!/^[a-z0-9_]+$/.test(k) || !/^HX[0-9a-f]{32}$/i.test(String(v || ""))) { console.error(`--set needs template=ID pairs; "${k}" is not one.`); process.exit(2); } }
const only = [...new Set(((process.argv.find((a) => a.startsWith("--only=")) || "").slice(7)).split(",").map((k) => k.trim()).filter(Boolean).concat(Object.keys(given)))];
if (!only.length) { console.error("Name the templates: --only=key1,key2 (or --set=key=ID,…)"); process.exit(2); }
if (only.some((k) => !/^[a-z0-9_]+$/.test(k))) { console.error("A template name has only small letters, numbers and _."); process.exit(2); }
const sid = process.env.TWILIO_ACCOUNT_SID, token = process.env.TWILIO_AUTH_TOKEN;
if (!sid || !token) { console.error("TWILIO_ACCOUNT_SID / TWILIO_AUTH_TOKEN missing: run with --env-file=/etc/churpay/churpay-api.env"); process.exit(2); }

let text;
try { text = readFileSync(FILE, "utf8"); } catch { console.error(`Can't read ${FILE} as this user. Run the same command with "sudo node" in place of "node".`); process.exit(2); }
const line = /^TWILIO_CONTENT_SIDS_JSON=(.*)$/m.exec(text);
let quote = "", map = {};
if (line) {
  let raw = line[1].trim();
  if ((raw.startsWith("'") && raw.endsWith("'")) || (raw.startsWith('"') && raw.endsWith('"'))) { quote = raw[0]; raw = raw.slice(1, -1); }
  if (quote === '"') raw = raw.replace(/\\"/g, '"');
  try { map = JSON.parse(raw || "{}"); } catch { console.error("TWILIO_CONTENT_SIDS_JSON in the settings file is not valid JSON. Nothing changed."); process.exit(1); }
} else quote = "'";

const client = twilio(sid, token);
const listed = await client.content.v1.contents.list({ limit: 1000 });
// A registration is this template when its name says so (churpay_<key>…) or, since most registrations carry no name
// at Twilio (2026-11-23: 94 listed, 3 named), when its words are exactly this template's words.
const bodyOf = (c) => String(c?.types?.["twilio/text"]?.body || c?.types?.["twilio/text"]?.Body || "").trim();
const isTemplate = (c, key) => { const n = String(c?.friendlyName || ""); const words = String(WHATSAPP_CONTENT_TEMPLATE_BODIES[key] || "").trim(); return n === "churpay_" + key || n.startsWith("churpay_" + key + "_") || (!!words && bodyOf(c) === words); };
const all = listed;
console.log(`Twilio lists ${listed.length} templates.\n`);
const next = { ...map };
let adding = 0;
for (const key of only) {
  let found = all.filter((c) => isTemplate(c, key)).sort((a, b) => new Date(b.dateCreated) - new Date(a.dateCreated))[0];
  if (given[key]) {
    // an ID given outright: Twilio must know it, and it must be this template
    try { const c = await client.content.v1.contents(given[key]).fetch(); if (!isTemplate(c, key)) { console.log(`${key}: that ID's words at Twilio are not this template's words ("${bodyOf(c).slice(0, 60)}…"). Left out.`); continue; } found = c; }
    catch (err) { console.log(`${key}: Twilio does not know that ID (${String(err?.message || err).slice(0, 80)}). Left out.`); continue; }
  }
  if (!found) {
    console.log(`${key}: Twilio's list has no registration with this template's name or words. Left out.`); continue;
  }
  if (map[key] === found.sid) { console.log(`${key}: this server already has it.`); continue; }
  console.log(`${key}: ${map[key] ? "replaces an older registration" : "new on this server"} (${apply ? "added" : "would be added"}).`);
  next[key] = found.sid; adding += 1;
}
if (!adding) { console.log("\nNothing to add."); process.exit(0); }
if (!apply) { console.log(`\n${adding} would be added to ${FILE}. Nothing was changed: add --apply to write it.`); process.exit(0); }
try { accessSync(FILE, constants.W_OK); } catch { console.error(`\nCan't write ${FILE} as this user. Run the same command with "sudo node" in place of "node". Nothing changed.`); process.exit(2); }
let json = JSON.stringify(next);
if (quote === '"') json = json.replace(/"/g, '\\"');
const newLine = `TWILIO_CONTENT_SIDS_JSON=${quote}${json}${quote}`;
const backup = `${FILE}.bak-${new Date().toISOString().replace(/[-:TZ.]/g, "").slice(0, 14)}`;
copyFileSync(FILE, backup);
writeFileSync(FILE, line ? text.replace(/^TWILIO_CONTENT_SIDS_JSON=.*$/m, () => newLine) : text.replace(/\n?$/, "\n" + newLine + "\n"));
console.log(`\n${adding} added. ${Object.keys(next).length} templates are in ${FILE} now (it had ${Object.keys(map).length}). Backup: ${backup}`);
console.log("Reload the API so it reads them: pm2 reload churpay-api --update-env");
process.exit(0);
