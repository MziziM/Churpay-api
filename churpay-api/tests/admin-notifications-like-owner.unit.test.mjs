// Founder 2026-11-21: "notifcation is admin portal must be like in owner portal".
// The owner portal's notifications are a wide pop-up in the middle with a line per notification, "New" and the time on
// the right, and Mark all read; opening a line marks it read. The church portal had a small corner list with a
// "Mark read" button on every item and the notification's code name under it.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");
const html = read("public/admin/beta.html");
const app = read("public/admin/beta-app.js");
const render = app.slice(app.indexOf("function renderNotificationDigest(){"), app.indexOf("function forgetNotificationFeeds(){"));

test("it is the portal's own centred pop-up, with the list in a card of lines", () => {
  assert.match(html, /<div id="notificationDigest" class="beta-modal-backdrop beta-form-backdrop notif-backdrop" hidden/);
  assert.match(html, /<div class="beta-modal beta-form-modal notif-modal" role="dialog" aria-modal="true" aria-labelledby="notificationDigestTitle">/);
  assert.match(html, /<button id="notificationDigestClose" class="beta-form-modal__close" type="button" aria-label="Close">/);
  assert.match(html, /<button id="notificationDigestMarkAll" class="btn ghost" type="button">Mark all read<\/button>/);
  assert.match(html, /<section class="card"><div id="notificationDigestList" class="rows"><\/div><\/section>/);
  assert.doesNotMatch(html, /<aside id="notificationDigest"/);
});

test("a line is the drawing, the title, the words, and New with the time; no code name and no button on each line", () => {
  assert.match(render, /make\('em','stw ' \+ \(isUnread \? 'new' : 'off'\), \(isUnread \? 'New' \+ \(when \? ' · ' : ''\) : ''\) \+ when\)/);
  assert.match(render, /if\(isUnread\) row\.classList\.add\('is-unread'\);/);
  assert.doesNotMatch(render, /labelize\(item\.type/);
  assert.doesNotMatch(render, /'Mark read'/);
  assert.match(render, /list\.appendChild\(line\('ob-bell', 'Nothing yet', ''\)\);/);
});

test("opening a line marks it read and shows it in the window; its page is one button away", () => {
  assert.match(render, /notificationOpenId = String\(item\.id \|\| ''\);\s+if\(isUnread && item\.id\) markNotificationRead\(item\.id\); else renderNotificationDigest\(\);/);
  assert.match(render, /pageBtn\.onclick = function\(\)\{ notificationOpenId = ''; closeNotificationDigest\(\); jumpToSection\(detail\.page\.tab, detail\.page\.sub\); \};/);
  assert.match(app, /type\.indexOf\('VISITOR_FOLLOWUPS'\) === 0 \|\| type\.indexOf\('FOLLOWUP_'\) === 0\) return \{ tab:'people', sub:'Follow-ups' \};/);
  assert.match(app, /type\.indexOf\('MEMBER_LIMIT'\) === 0\) return \{ tab:'admin', sub:'Subscription' \};/);
});

test("it opens and closes like a pop-up, and a click outside does not close it", () => {
  assert.match(app, /document\.body\.classList\.add\('beta-form-modal-open'\);\s+var closeBtn = document\.getElementById\('notificationDigestClose'\); if\(closeBtn\) closeBtn\.focus\(\);/);
  assert.match(app, /panel\.hidden = true;\s+if\(!document\.getElementById\('betaFormModal'\)\) document\.body\.classList\.remove\('beta-form-modal-open'\);/);
  // nothing listens for a click on the backdrop
  assert.doesNotMatch(app, /notificationDigest'\)\.addEventListener\('click', *function\(e\)\{ *if\(e\.target === /);
  const css = read("public/admin/beta-sunset.css");
  assert.match(css, /\.notif-backdrop\[hidden\]\{display:none!important\}/);
  assert.match(css, /\.notif-body \.rows>div\.is-unread>\.stw\{font-weight:600;color:var\(--ink\)\}/);
});
