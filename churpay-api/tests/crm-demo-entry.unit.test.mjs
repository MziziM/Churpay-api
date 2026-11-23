// Founder 2026-11-23: "how can we visualise it without making like text in and in coorparate action buttons?" ->
// "show me with our ui/ux" -> "build it". A finished demo shows as its parts in the church's "What happened" list.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const crm = read("public/super/sales-crm.js");
// the reader is plain browser code with no dependencies: lift it out and run it
const src = crm.slice(crm.indexOf("  function parseDemoNote(note, loggedAt){"), crm.indexOf("  function daysUntil(date){"));
const parseDemoNote = new Function(src + "; return parseDemoNote;")();

test("the saved line is read back into its parts", () => {
  const d = parseDemoNote("Demo done · With the pastor and the leadership team · Questions: Can they use church life and not giving? · Leaning to not sure yet · Decision by Thursday, 26 November · Met with the leadership and they loved the system.", "2026-11-21T08:24:00Z");
  assert.equal(d.attendees, "the pastor and the leadership team");
  assert.equal(d.questions, "Can they use church life and not giving?");
  assert.equal(d.leaning, "Not sure yet");
  assert.equal(d.decisionText, "Thursday, 26 November");
  assert.equal(d.decisionAt.getFullYear(), 2026);
  assert.equal(d.decisionAt.getMonth(), 10);
  assert.equal(d.decisionAt.getDate(), 26);
  assert.equal(d.words, "Met with the leadership and they loved the system.");
});

test("every part is optional, the rep's words keep their own dots, and other notes are left alone", () => {
  // exactly what Sine logged: no attendees, no questions
  const sine = parseDemoNote("Demo done · Leaning to not sure yet · Decision by Thursday, 26 November · Met with the leadership · they loved it", "2026-11-21T08:24:00Z");
  assert.equal(sine.attendees, "");
  assert.equal(sine.leaning, "Not sure yet");
  assert.equal(sine.words, "Met with the leadership · they loved it");
  const bare = parseDemoNote("Demo done", "2026-11-21T08:24:00Z");
  assert.deepEqual([bare.leaning, bare.decisionAt, bare.words], ["", null, ""]);
  const plan = parseDemoNote("Demo done · Leaning to Growth", "2026-11-21T08:24:00Z");
  assert.equal(plan.leaning, "Growth");
  // a decision in January, logged in December, is next year's January
  assert.equal(parseDemoNote("Demo done · Decision by Friday, 8 January", "2026-12-20T08:00:00Z").decisionAt.getFullYear(), 2027);
  assert.equal(parseDemoNote("Demo booked for Thursday", "2026-11-21T08:24:00Z"), null);
  assert.equal(parseDemoNote("Demo done well, they loved it", "2026-11-21T08:24:00Z"), null);
});

test("the entry shows the days left as the big figure and carries the next moves as buttons", () => {
  assert.match(crm, /var demo=a\.kind==='DEMO'\?parseDemoNote\(a\.note,a\.createdAt\):null;/);
  assert.match(crm, /\[\['Leaning',demo\.leaning\],\['In the meeting',demo\.attendees\],\['Their questions',demo\.questions\]\]\.filter/);
  assert.match(crm, /if\(left<0\) big\.classList\.add\('is-late'\);/);
  // the buttons open the CRM's own logging forms, only on the newest demo of a church still being worked
  assert.match(crm, /if\(newestDemo===a&&!closed\(lead\)\)\{/);
  assert.match(crm, /gb\.addEventListener\('click',function\(\)\{ logActivity\(lead,x\[0\],x\[1\],x\[2\]\); \}\);/);
  // what the server writes is unchanged: the same line reps and the morning email already read
  assert.match(read("src/routes.super-sales.js"), /note = \["Demo done", \.\.\.parts, note\]\.filter\(Boolean\)\.join\(" · "\)/);
});

test("CRM, Activity shows a finished demo as the same pieces", () => {
  assert.match(crm, /function demoPieces\(demo\)\{/);
  assert.match(crm, /var dn=e\.kind==='DEMO'\?parseDemoNote\(e\.note,e\.at\):null;/);
  assert.match(crm, /demoPieces\(dn\)\.forEach\(function\(n\)\{ step\.appendChild\(n\); \}\); if\(dn\.words\) step\.appendChild\(make\('small','',dn\.words\)\);/);
  // any other note on that tab is shown as it was written
  assert.match(crm, /else if\(e\.note\) step\.appendChild\(make\('small','',e\.note\)\);/);
});

test("the newest demo of each church on Activity carries Call them, WhatsApp and Add a note", () => {
  // and never on a church already won or lost
  assert.match(crm, /if\(e\.leadId&&!demoShown\[e\.leadId\]&&e\.stage!=='WON'&&e\.stage!=='LOST'\)\{ demoShown\[e\.leadId\]=true;/);
  assert.match(read("src/sales-team-activity.js"), /l\.id as "leadId", l\.church_name as "churchName", l\.stage, l\.area,/);
  assert.match(crm, /openLead\(e\.leadId,\{log:\[x\[0\],x\[1\],x\[2\]\]\}\);/);
});
