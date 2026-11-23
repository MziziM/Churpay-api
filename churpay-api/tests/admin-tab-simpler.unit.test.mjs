// Founder 2026-11-23: "admin tab how can make it more simple for churches show me ?" then "build it" and "add your
// suggestion". Admin went from ten pills to six; Access from ten blocks to three lists. Every action is kept.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const html = read("public/admin/beta.html");
const app = read("public/admin/beta-app.js");
const sunset = read("public/admin/beta-sunset.js");

function pills(label) {
  const start = html.indexOf('aria-label="' + label + '"');
  const end = html.indexOf('<div class="grp', start);
  return [...html.slice(start, end).matchAll(/<span class="qa-label">([^<]+)<\/span>/g)].map((m) => m[1]);
}

test("Admin has six pills, Network a seventh only for a church in a network", () => {
  assert.deepEqual(pills("Admin sections"), ["Church", "Access", "Payments", "Messaging", "Plan", "Network", "Support"]);
  // "do we still need more stiing if we have six pills?" (founder 2026-11-23): no pill folds the others away any more
  assert.doesNotMatch(html, /data-admin-more/);
  assert.doesNotMatch(app, /admin-lite|admin-more/);
  assert.doesNotMatch(read("public/admin/beta-sunset.css"), /admin-lite|admin-more/);
  assert.match(app, /if\(panelName === 'admin' && sectionKey === 'network' && !betaInNetwork\(\)\) return false;/);
  assert.match(app, /function betaInNetwork\(\)\{ var n = live\.networks \|\| \{\}; return !!\(n\.headOf \|\| arrayOf\(n\.memberOf\)\.length \|\| arrayOf\(n\.invites\)\.length\); \}/);
  // a church not in one can still start one, from Church › More
  assert.match(app, /'church-profile':\{ title:'Church',[^\n]*'createNetwork'\] \}/);
});

test("Projects sits with Funds in Finance, Church Jobs in Church Life, and both keep their plan and role rules", () => {
  assert.ok(pills("Finance sections").includes("Projects"));
  assert.ok(pills("Church Life sections").includes("Church Jobs"));
  const giving = app.slice(app.indexOf("    var sectionPageDetails = {"), app.indexOf("      people:{", app.indexOf("    var sectionPageDetails = {")));
  assert.match(giving, /projects:\{ title:'Projects',[^\n]*render:renderProjectsPage, actions:\['createProject'\] \}/);
  assert.match(app, /'church-jobs':\{ title:'Church Jobs',[^\n]*render:renderJobsPage, actions:\['createJob'\] \}/);
  assert.match(app, /funds:\['finance','funds'\],\n        projects:\['projects'\],/);
  assert.match(app, /broadcasts:\['communications'\],\n        'church-jobs':\['jobs'\],/);
  // someone whose only access is Projects or Jobs still reaches the tab it lives in now
  assert.match(app, /if\(panelName === 'giving'\) return betaHasPortalAccess\(betaFinanceAccessTabs\) \|\| betaHasPortalAccess\(\['projects'\]\)/);
  assert.match(app, /if\(panelName === 'life'\) return betaHasPortalAccess\(\['operations','communications','jobs','forms'\]\)/); // Forms too, since 2026-11-23
  // Church Jobs was on every plan as an Admin pill; it stays on Starter
  assert.match(app, /BETA_STARTER_LIFE_SECTIONS = \['attendance','services','calendar','check-in','care','prayer','church-jobs'\]/);
  assert.match(sunset, /\['funds', 'Funds', \[\['funds', 'Funds'\], \['projects', 'Projects'\]\]\]/);
  assert.match(sunset, /\['church-jobs', 'Church Jobs', \[\]\]/);
  assert.match(sunset, /'giving:projects': subProjects, 'life:church-jobs': subJobs/);
  assert.match(sunset, /subwrap\('giving:projects'/);
  assert.match(sunset, /subwrap\('life:church-jobs'/);
});

test("old links, bookmarks and buttons that name a moved or renamed pill still land on it", () => {
  const block = app.slice(app.indexOf("var BETA_MOVED_SECTIONS = {"), app.indexOf("function betaSectionAlias("));
  const moved = new Function("return " + block.slice(block.indexOf("{"), block.lastIndexOf("}") + 1))();
  assert.deepEqual(moved["admin|projects"], ["giving", "projects"]);
  assert.deepEqual(moved["admin|church jobs"], ["life", "church-jobs"]);
  assert.deepEqual(moved["admin|church-jobs"], ["life", "church-jobs"]);
  assert.deepEqual(moved["admin|branding"], ["admin", "church-profile"]);
  assert.deepEqual(moved["admin|church profile"], ["admin", "church-profile"]);
  assert.deepEqual(moved["admin|subscription"], ["admin", "subscription"]);
  // the three places a pill is found by name: the address bar, the portal's jumps, the new look's jumps
  assert.match(app, /var movedTo = m\[2\] \? betaSectionAlias\(m\[1\], m\[2\]\) : null; if\(movedTo\)\{ m\[1\] = movedTo\[0\]; m\[2\] = movedTo\[1\]; \}/);
  assert.match(app, /function jumpToSection\(tabKey, subLabel\)\{\n      var movedTo = subLabel \? betaSectionAlias\(tabKey, subLabel\) : null;/);
  assert.match(sunset, /var moved = window\.betaSectionAlias \? window\.betaSectionAlias\(panelName, label\) : null;/);
  assert.doesNotMatch(sunset, /'admin', 'Projects'\)/);
  assert.doesNotMatch(sunset, /'admin', 'Church Jobs'\)/);
});

test("Access is three lists: People, Devices, Ushers and counters", () => {
  const page = app.slice(app.indexOf("    function renderAccessPage(card){"), app.indexOf("    function paletteWord(key){"));
  const heads = [...page.matchAll(/appendPageSubhead\(card, '([^']+)'/g)].map((m) => m[1]);
  assert.deepEqual(heads, ["People", "Devices", "Ushers and counters"]);
  // "People and ushers and counters uses old ui/ux" (founder 2026-11-23): title, search and list are one block
  assert.match(page, /var peopleStrip = make\('div','inline-page-actions access-strip'\); card\.appendChild\(peopleStrip\);/);
  assert.match(page, /var counterStrip = make\('div','inline-page-actions access-strip'\); card\.appendChild\(counterStrip\);/);
  assert.match(page, /counterStrip\.appendChild\(counterForm\);/);
  // a block with a search stays even when its list is empty, or nobody could be added
  assert.equal((page.match(/classList\.add\('keep-block'\)/g) || []).length, 2);
  assert.match(read("public/admin/beta-sunset.css"), /\.page-subhead\.keep-block \+ \.inline-page-actions:not\(#_\)\{display:flex!important\}/);
  // no summary tiles, and the whole church is no longer listed with a Save on every line
  assert.doesNotMatch(page, /renderMiniCard\(/);
  assert.doesNotMatch(page, /renderDirectoryPage\(/);
  assert.doesNotMatch(sunset, /'admin:users'/);
  assert.doesNotMatch(app, /function renderChurchLogins\(/);
  // the figures are one line under the title
  assert.match(page, /var figures = make\('p','sub access-figures',''\);/);
  // one line for each church login and each person with a role, with every button the old lists had
  for (const action of ["church-login-on", "church-login-handover", "church-login-access", "church-login-email", "church-login-email-cancel", "church-login-link", "church-login-off", "church-login-move", "staff-branches-edit"]) {
    assert.ok(page.includes("action:'" + action + "'"), action);
  }
  assert.match(page, /\{label:'Change role', action:'access-role', id:row\.memberPk, hidden:self\}/);
  assert.match(page, /row\.accessHost\.replaceChildren\(staffRoleEditor\(row, function\(\)\{ loadLiveData\(\); \}\)\);/);
  // anyone else is found by searching, and gets the same role list
  assert.match(page, /giveInput\.placeholder = 'Give someone access: name, member ID, phone or email';/);
  assert.match(page, /renderStaffRoleTable\(giveFound, arrayOf\(data && data\.profiles\), function\(\)\{ loadLiveData\(\); \}\);/);
  // what each role can do is closed until asked for
  assert.match(page, /var rolesHost = make\('div',''\); rolesHost\.hidden = true;/);
  // devices and ushers keep their buttons
  for (const action of ["device-reset", "device-delete", "counter-pin-set", "counter-pin-remove"]) assert.ok(page.includes("action:'" + action + "'"), action);
  // the header keeps its forms
  assert.match(app, /users:\{ title:'Access',[^\n]*actions:\['addChurchLogin','saveDeviceAccount','saveKioskLanguage','saveAccountantAccess','updateMyAccount'\] \}/);
});

test("Your account opens from your name, with passkeys", () => {
  assert.match(app, /window\.betaOpenMyAccount = function\(\)\{/);
  const fn = app.slice(app.indexOf("window.betaOpenMyAccount = function(){"), app.indexOf("    function paletteWord(key){"));
  assert.match(fn, /openActionPage\('updateMyAccount'/);
  assert.match(fn, /ChurpayPasskeys\.mount\(pkHost, \{ token: live\.token \}\);/);
  assert.match(sunset, /data-admin-account><i class="ti ti-user"><\/i> Your account<\/button>/);
  // only offered to someone who has the Admin tab
  assert.match(sunset, /\$\('\[data-admin-account\]', top\)\.hidden = !adminNav \|\| adminNav\.hidden;/);
});

test("Church: the cards that repeated other pills are gone; only an unfinished setup checklist shows", () => {
  const fn = sunset.slice(sunset.indexOf("  function adminOverview() {"), sunset.indexOf("Sub-frames copied from the lock"));
  assert.match(fn, /if \(!stillOpen\.length\) return '<div class="sunset-overview is-empty" data-sunset="admin"><\/div>';/);
  for (const gone of ["'Branding'", "'Access'", "'Subscription'", "'Recent activity'"]) assert.ok(!fn.includes("card('', " + gone), gone);
  assert.doesNotMatch(fn, /bricks\(/); // a figure, never a bar (2026-11-18)
  assert.match(read("public/admin/beta-sunset.css"), /\.sunset-overview\.is-empty\{display:none!important\}/);
  const page = app.slice(app.indexOf("    function renderChurchProfilePage(card){"), app.indexOf("    function staffRoleWord(role){"));
  assert.match(page, /\{label:'Picture colours', value:paletteWord\(/);
  assert.match(page, /\{label:'Sign-in screen buttons', value:/);
  assert.doesNotMatch(page, /appendProfileActions\(/);
});

test("the staff list gives each person's title, so an associate pastor shows as one", () => {
  assert.match(read("src/routes.payments.js"), /m\.device_mode as "deviceMode", m\.staff_title as "staffTitle",/);
});

// Founder 2026-11-23, of the Service times pop-up: "still uses old ui/ux".
test("Service times: one line a service, the portal's own buttons, no line explaining the form", () => {
  const fn = app.slice(app.indexOf("    function renderBetaServiceScheduleField(form){"), app.indexOf("list.appendChild(row);", app.indexOf("    function renderBetaServiceScheduleField(form){")));
  assert.match(fn, /make\('button','btn ghost beta-service-schedule__add','Add service'\)/);
  assert.match(fn, /make\('button','btn ghost danger beta-service-schedule__remove','Remove'\)/);
  assert.doesNotMatch(fn, /Automated service records and reminders will use these times/);
  const css = read("public/admin/beta-sunset.css");
  assert.match(css, /\.beta-service-schedule__row\{display:grid;grid-template-columns:minmax\(0,2\.2fr\) minmax\(0,1fr\) minmax\(0,1fr\) minmax\(0,1\.1fr\) auto;/);
});

// Founder 2026-11-23, of "Your app link" on the Church page: "this part also".
test("Your app link is one line of a list: the link, then Copy link and Copy WhatsApp message", () => {
  const fn = app.slice(app.indexOf("    function appendChurchAppLink(card, church){"), app.indexOf("    function appendLogoPreview("));
  assert.match(fn, /appendPageSubhead\(card, 'Your app link'/);
  assert.match(fn, /appendGeneratedTable\(card, \[\n        \{label:'Link'/);
  assert.match(fn, /\{label:'Copy link', action:'app-link-copy', id:'link'\}, \{label:'Copy WhatsApp message', action:'app-link-invite', id:'invite'\}/);
  assert.doesNotMatch(fn, /profile-action-row/);
});

// Founder 2026-11-23: "fix the logo bloc to use new ui … can you check if other uses the old ui/ux in admin tab".
test("the logo, Paystack's Disconnect and the invoices each sit in a titled block", () => {
  const logo = app.slice(app.indexOf("    function appendLogoPreview(card, church, actionLabel){"), app.indexOf("    function renderNetworkPage(card){"));
  assert.match(logo, /appendPageSubhead\(card, 'Logo', ''\);/);
  assert.match(logo, /\{label:'Status', render:function\(\)\{ return logoUrl \? 'Uploaded' : 'Missing'; \}\}/);
  assert.doesNotMatch(logo, /brand-preview-card|Use Change logo to paste/);
  const pay = app.slice(app.indexOf("    function renderPaymentsPage(card){"), app.indexOf("appendPageSubhead(card, 'Giving options'"));
  assert.match(pay, /appendPageSubhead\(card, 'Paystack settlement', ''\);\n[^\n]*\n      if\(paystack\.connected\)\{\n        var bar = make\('div','inline-page-actions block-strip'\);/);
  assert.match(app, /appendPageSubhead\(card, 'Invoice history', ''\);/);
  assert.doesNotMatch(app, /make\('h4','','Invoice history'\)/);
});

// Founder 2026-11-23, of Support › Technical details (webhook rows, payment checks, message ids): "remove".
test("Support shows the church its requests, readiness reviews and audit log, not Churpay's plumbing", () => {
  const page = app.slice(app.indexOf("    function renderSupportPage(card){"), app.indexOf("    function ", app.indexOf("    function renderSupportPage(card){") + 20));
  assert.match(page, /appendPageSubhead\(card, 'Audit log'/);
  for (const gone of ["Technical details", "Webhook event", "Payment to check", "Message waiting", "Delivery event", "Push device", "shortJson("]) assert.ok(!page.includes(gone), gone);
  const sub = sunset.slice(sunset.indexOf("  function subSupport() {"), sunset.indexOf("  var FIELD_TYPES"));
  assert.match(sub, /card\('', 'Talk to Churpay'/);
  assert.doesNotMatch(sub, /'Technical details'/);
});

// Founder 2026-11-23, with a screenshot of the app link line tinted pale blue: "light blue selector please remove coz
// is not our ui/ux … the blue on the link".
// Then: "the hover color we dont need please remove it as it not part of our ui/ux".
test("a line in a list does not change colour under the mouse, and the page has no blue line around it", () => {
  const css = read("public/admin/beta-sunset.css");
  const tables = read("public/admin/beta-tables.css");
  for (const sheet of [css, tables]) assert.doesNotMatch(sheet, /tr[^{}]*:hover td[^{}]*\{[^}]*(background|box-shadow:inset)/);
  assert.match(css, /\.panel\[tabindex\]:focus,\.panel\[tabindex\]:focus-visible\{outline:none!important\}/);
});

// Founder 2026-11-23, with a screenshot of the menu under the name: "those grey blocks are using [old] ui/ux".
test("the menu under your name is the More menu's piece: plain lines on a white card, no grey bordered blocks", () => {
  const css = read("public/admin/beta-sunset.css");
  const pop = css.slice(css.indexOf(".admin-acct-pop{"), css.indexOf(".admin-acct-pop button:hover"));
  assert.match(pop, /\.admin-acct-pop button\{all:unset;box-sizing:border-box;display:flex;align-items:center;gap:10px;cursor:pointer;padding:10px 12px;border-radius:12px;font:400 14\.5px/);
  assert.doesNotMatch(pop, /button\{[^}]*(background:var\(--page\)|border:1px solid)/);
  assert.match(pop, /border-radius:18px;box-shadow:0 18px 40px rgba\(18,21,20,\.12\);padding:6px/);
});

// Founder 2026-11-23, circling Home's month close card and "Church Life this week": "the circled uses old ui/ux".
test("Home: the month close is a figure and rows, and Church Life's figures are the white tile", () => {
  const css = read("public/admin/beta-sunset.css");
  for (const gone of ["nl-segs", "nl-stages", "nl-now"]) { assert.ok(!sunset.includes(gone), gone); assert.ok(!css.includes(gone), gone); }
  assert.match(sunset, /row\('ob-coins', close\.now, 'Now · step ' \+ \(close\.nowIdx \+ 1\) \+ ' of ' \+ close\.steps\.length, 'wait', 'Open', go\('giving', 'Overview'\)\)/);
  assert.match(sunset, /'Still to come', 'off', 'Next'\)/);
  assert.doesNotMatch(css, /\.kpis\.two div\{background:var\(--page\)/);
  assert.match(css, /\.kpis>div\{border:1px solid var\(--line\);border-radius:14px;padding:12px 14px;background:var\(--card\)\}/);
});

// Founder 2026-11-23, with a member's profile: "we still see gaps and grey blocks please all those things in admin portal".
test("no grey block inside a card, and a title joins its list on a record page", () => {
  const css = read("public/admin/beta-sunset.css");
  assert.match(css, /\.sum\{background:transparent;border-radius:0;padding:0;margin:10px 0 0\}/);
  assert.match(css, /:is\(\.card,\.beta-detail-body\) > \.page-subhead \+ \.page-table-wrap:not\(#_\)\{margin-top:-12px!important\}/);
  assert.match(css, /\.tiles6 \.tile\{background:var\(--card\);border:1px solid var\(--line\);/);
  assert.match(css, /\.plan-lines \.pl\{[^}]*background:var\(--card\);border:1px solid var\(--line\);/);
  for (const grey of [".sum{background:var(--page)", ".tiles6 .tile{background:var(--page)", ".kpis.two div{background:var(--page)"]) assert.ok(!css.includes(grey), grey);
});

// Founder 2026-11-23: "Church Life this week the numbers are no straightly aligned".
test("Church Life's four numbers sit on one line whatever the length of their labels", () => {
  const css = read("public/admin/beta-sunset.css");
  assert.match(css, /\.kpis\.two\{display:grid;grid-template-columns:repeat\(4,minmax\(0,1fr\)\);/);
  assert.match(css, /\.kpis\.two>div\{display:flex;flex-direction:column;justify-content:space-between;gap:6px\}/);
  assert.match(css, /\.kpis\.two b\{margin:auto 0 0\}/);
});
