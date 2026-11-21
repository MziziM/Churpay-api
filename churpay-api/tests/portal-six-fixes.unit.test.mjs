// Founder 2026-11-20, after the check of every portal flow: "do all 6".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");
const portal = read("public/admin/beta-app.js");

test("1. a follow-up has an owner and a result", () => {
  // Assign beside Close; nobody yet is said plainly
  assert.match(portal, /\{label:\(row\.assignedMemberName \|\| row\.assignedToName\) \? 'Reassign' : 'Assign', action:'followup-assign', id:row\.id, hidden:closed\}/);
  assert.match(portal, /row\.ownerName \|\| 'Nobody yet'/);
  // Close asks what happened; an answer is required and is kept at the top of the notes
  assert.match(portal, /closeFollowup:\{ title:'Close follow-up'[\s\S]{0,260}\{label:'What happened\?', name:'outcome', type:'select'[\s\S]{0,700}required:true\}/);
  assert.match(portal, /var result = 'Result: ' \+ outcome \+ '\.'/);
  assert.doesNotMatch(portal, /betaConfirm\('Close this follow-up\?'/);
  // the person it is given to is told, also when it is given after it was created
  const api = read("src/routes.payments.js");
  assert.match(api, /String\(assignedMemberId\) !== String\(current\.assignedMemberId \|\| ""\)[\s\S]{0,400}title: "A follow-up is yours"/);
  // and the church's admins and pastors are told when new visitors' follow-ups open
  const jobs = read("src/church-growth-jobs.js"); // (it opens the database when loaded, so its words are read from the file)
  assert.match(jobs, /title: n === 1 \? "A new visitor to follow up" : `\$\{n\} new visitors to follow up`/);
  assert.match(jobs, /"Give the follow-up to someone under People, Follow-ups\."/);
  assert.match(jobs, /if \(firstTimeRows\.length\) await notifyNewVisitorFollowups\(churchId, firstTimeRows\.length\)/);
  assert.match(jobs, /lower\(coalesce\(role, 'member'\)\) in \('admin', 'owner', 'pastor'\)/);
});

test("2. no page is in two places", () => {
  const html = read("public/admin/beta.html");
  const people = html.slice(html.indexOf('<section class="panel" data-panel="people">'), html.indexOf('data-section-page="members"'));
  assert.deepEqual([...people.matchAll(/qa-label">([^<]+)</g)].map((m) => m[1]), ["Members", "Visitors", "Children", "Follow-ups", "Households"]);
  // Care points to the one follow-ups list instead of repeating it
  assert.match(portal, /followupsLink\.setAttribute\('data-go-panel','people'\); followupsLink\.setAttribute\('data-go-section','Follow-ups'\)/);
  assert.doesNotMatch(portal, /appendPageSubhead\(card, 'Care follow-ups', ''\)/);
});

test("3. Run auto follow-ups is no longer a button (it runs every day by itself)", () => {
  assert.match(portal, /render:renderFollowupsPage, actions:\['createFollowup'\] \}/);
  assert.match(portal, /render:renderCarePage, actions:\['createFollowup'\] \}/);
  assert.doesNotMatch(portal, /actions:\[[^\]]*'runAutoFollowups'/);
  assert.doesNotMatch(portal, /Run auto follow-ups to open cases/);
});

test("4. Add member saves with a name and a phone or an email", () => {
  const form = portal.slice(portal.indexOf("      addMember:{"), portal.indexOf("      editMemberProfile:{"));
  assert.deepEqual([...form.matchAll(/\{label:'([^']+)'[^}]*required:true\}/g)].map((m) => m[1]), ["Full name", "Country"]);
  assert.match(portal, /if\(!phone && !email\) throw new Error\('Phone or email is required\.'\);/);
  assert.doesNotMatch(portal, /requirePayload\(payload, '(dateOfBirth|occupation|emergencyContactName|emergencyContactPhone|emergencyContactRelation)'/);
});

test("5. words a church knows", () => {
  for (const gone of ["'Member ref'", "'Donor mode'", "Cash coverage", "Start recurring setup", "Connect Paystack subaccount", "'Bank code'", "Verify Paystack bank account", "Login shortcuts", "Illustration palette", "Provider template", "Reconciliation incident", "{label:'Outbox'", "'Under the hood'", "Limit per rule*"]) {
    assert.ok(!portal.includes(gone), gone);
  }
  for (const now of ["{label:'Who gave', name:'donorMode'", "{label:'Cash counted from', name:'coverageStart'", "cta:'Start recurring giving'", "title:'Check the bank account'", "{label:'Picture colours', name:'illustrationPalette'", "{label:'WhatsApp template'", "{label:'Payment to check'", "{label:'Message waiting'", "'Technical details'"]) {
    assert.ok(portal.includes(now), now);
  }
  // the bank is picked from a list, fetched before the form opens
  assert.match(portal, /\(action === 'connectPaystack' \|\| action === 'verifyPaystackAccount'\) && !arrayOf\(live\.paystackBanks\)\.length && !\(options && options\.banksTried\)/);
  const sunset = read("public/admin/beta-sunset.js");
  assert.ok(sunset.includes("'Paid by'") && !sunset.includes("'Rail'") && !sunset.includes("Rails members") && !sunset.includes("'Under the hood'"));
});

test("6. People, Visitors has Add visitor", () => {
  assert.match(portal, /render:renderVisitorsPage, actions:\['addVisitor','editMemberProfile','exportMembers'\] \}/);
  assert.match(portal, /addVisitor:\{ title:'Add visitor', detail:'', cta:'Add visitor'/);
  assert.match(portal, /addVisitor:function\(payload\)\{\s+return liveActionHandlers\.checkInVisitor\(payload\)/);
});
