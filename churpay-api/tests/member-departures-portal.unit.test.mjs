// Founder 2026-12-03: "i want to add deceased and left church button on members and tab". The church portal side:
// the two buttons on a member (never a visitor), the pop-up that says what Churpay will do and then reports it, and
// People › Deceased & left with the way back to members.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const portal = fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");
const fn = (name) => {
  const at = portal.indexOf(`function ${name}(`);
  assert.ok(at > 0, `${name} is missing`);
  return portal.slice(at, portal.indexOf("\n    }\n", at));
};

test("Deceased and Left church sit behind More on a member's record page, never on a visitor, and not in the table row", () => {
  // the table row's opened More stays as it was: two more buttons there broke every column's words in half
  const row = fn("renderPersonActionButtons");
  assert.doesNotMatch(row, /action:'deceased'|action:'left-church'/);
  const record = fn("showBetaPersonDetail");
  // behind More, so the record's action row is no wider on a phone than before
  assert.match(record, /\{label:'Deceased', action:'deceased', id:key, cls:'ghost', more:true, hidden:isVisitor\}/);
  assert.match(record, /\{label:'Left church', action:'left-church', id:key, cls:'ghost', more:true, hidden:isVisitor\}/);
  // the existing actions keep their words and their order
  assert.match(record, /\{label:'Edit profile', action:'edit', id:key\},\n\s+\{label:isVisitor \? 'Mark as member' : 'Mark as visitor'/);
  const handler = fn("handleBetaPersonAction");
  assert.match(handler, /action === 'deceased' \|\| action === 'left-church'\)\{ openBetaDepartureModal\(key, action === 'deceased' \? 'DECEASED' : 'LEFT'\)/);
  assert.match(handler, /if\(action === 'return-member'\) return returnBetaPersonToMembers\(key, button\);/);
});

test("the pop-up asks for the date and a note, says what Churpay will do, and closes only on ×, Cancel, save or Esc", () => {
  const modal = fn("openBetaDepartureModal");
  assert.match(modal, /if\(profileIsVisitor\(row\)\)/);
  for (const words of ["Date of passing", "Date left", "Note (optional)", "Where to (optional)", "Their giving record and 18A certificates stay.", "They keep their app login.", "Mark as deceased", "Mark as left"]) {
    assert.ok(modal.includes(words), `"${words}" is in the pop-up`);
  }
  assert.match(modal, /maxlength="200"/);
  assert.match(modal, /value="' \+ today \+ '"/, "the date starts on today");
  assert.match(modal, /'sunset-modal-backdrop'/, "the portal's centred pop-up");
  assert.match(modal, /<div class="rows" data-departure-plan><div>Loading…<\/div><\/div>/, "a skeleton while the preview loads");
  assert.match(modal, /\/departure-preview'\)/);
  assert.match(modal, /method:'POST', body:body/);
  // nothing closes it but ×, Cancel, the main button or Esc
  assert.match(modal, /ev\.target\.closest\('\[data-departure-close\]'\)/);
  assert.doesNotMatch(modal, /ev\.target === wrap/);
  assert.match(fn("departureEsc"), /ev\.key === 'Escape'/);
  // a refusal is said in the pop-up and what was typed stays
  assert.match(modal, /showError\(err && err\.message \? err\.message : 'Could not save\. Try again\.'\)/);
  const plan = fn("departurePlanRows");
  for (const words of ["Stop messages and birthday wishes", "Stop this church\u2019s messages", "Sign them out of the app", "Take them off rosters and follow-ups"]) assert.ok(plan.includes(words), words);
  assert.match(plan, /deceased && p && p\.appUser/, "signing out is said only for a deceased member who uses the app");
});

test("Churpay reports what it did, and names a recurring gift it could not cancel", () => {
  const report = fn("departureReport");
  assert.match(report, /' marked as deceased' : ' marked as left'/);
  assert.match(report, /' cancelled'/);
  assert.match(report, /' closed'/);
  assert.match(report, /g\.ok === false/);
  assert.match(report, /Could not cancel /);
  assert.match(fn("departureGiftWords"), /toLowerCase\(\)/);
  // connect groups (founder 2026-12-03, "end connect group too"): named, and a group left without a leader is called out
  assert.match(report, /'out of ' \+ arrayOf\(done\.groupsLeft\)/);
  assert.match(report, /needs a new leader/);
  assert.match(report, /Church Life › Groups/);
});

test("People › Deceased & left lists them with search and pager; each opens with Return to members", () => {
  assert.match(portal, /'deceased-and-left':\{ title:'Deceased & left', detail:'', render:renderDepartedPage \}/);
  assert.match(portal, /'deceased-and-left':\['members'\]/);
  assert.match(portal, /peopleTabs\.insertBefore\(departedTab, peopleTabs\.querySelector\('\[data-section="migration"\]'\)\)/);
  const page = fn("renderDepartedPage");
  assert.match(page, /'\/api\/admin\/people\/departed' \+ buildQuery\(\{ search:state\.search, limit:state\.limit, offset:state\.offset \}\)/);
  assert.match(page, /'Nobody marked as deceased or left the church\.'/);
  assert.match(page, /statusNode\(\{ label:departureKindWord\(row\.kind\), cls:'muted' \}\)/);
  assert.match(page, /make\('div','','Loading…'\)/);
  const person = fn("showBetaDepartedPerson");
  assert.match(person, /\{label:'Return to members', action:'return-member', id:key\}/);
  assert.doesNotMatch(person, /Edit profile/);
  const back = fn("returnBetaPersonToMembers");
  assert.match(back, /'Return ' \+ label \+ ' to members\? Cancelled recurring gifts do not restart\.'/);
  assert.match(back, /method:'DELETE'/);
});
