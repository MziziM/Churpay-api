import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

const betaHtml = (fs.readFileSync(new URL("../public/admin/beta.html", import.meta.url), "utf8") + fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));

test("Beta applies portal tab and subscription access before rendering", () => {
  assert.match(betaHtml, /portalAccess:\{ allowedTabs:\[\], loaded:false/);
  assert.match(betaHtml, /allowedTabs:arrayOf\(portalSettingsData\.allowedTabs\)/);
  assert.match(betaHtml, /function betaMainPanelAllowed\(panelName\)/);
  assert.match(betaHtml, /function betaSectionTierAllowed\(panelName, sectionKey\)/);
  assert.match(betaHtml, /function betaSectionVisible\(panelName, sectionKey\)/);
  assert.match(betaHtml, /function applyBetaAccessVisibility\(\)/);
  assert.match(betaHtml, /applyBetaAccessVisibility\(\);\s*renderAllLive\(\);/);
});

test("Beta blocks direct navigation and actions outside portal access", () => {
  assert.match(betaHtml, /function betaActionAllowed\(action\)/);
  assert.match(betaHtml, /if\(!betaActionAllowed\(action\)\)/);
  assert.match(betaHtml, /if\(!betaMainPanelAllowed\(tab\)\)/);
  assert.match(betaHtml, /if\(!betaSectionVisible\(panelName, requestedKey\)\)/);
});

test("Beta notifications use the server feed and keep the header badge as a red dot", () => {
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/notifications\/unread-count'/);
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/notifications' \+ buildQuery\(\{ limit:20, offset:0 \}\)/);
  assert.match(betaHtml, /apiRequest\('\/api\/notifications\/' \+ encodeURIComponent\(id\) \+ '\/read'/);
  assert.match(betaHtml, /apiRequest\('\/api\/notifications\/read-all'/);
  assert.match(betaHtml, /dot\.textContent = ''/);
  assert.doesNotMatch(betaHtml, /churpay\.admin\.notificationReads/);
});

test("Beta exposes the Classic finance lifecycle controls", () => {
  assert.match(betaHtml, /payouts:\['dashboard','transactions','statements'\]/);
  assert.match(betaHtml, /budget:\['dashboard','transactions','statements'\]/);
  assert.match(betaHtml, /Pledges are a Church\+ finance feature/);
  assert.match(betaHtml, /action:'expense-edit'/);
  assert.match(betaHtml, /action:'expense-receipt'/);
  assert.match(betaHtml, /\/api\/admin\/expenses\/' \+ encodeURIComponent\(expenseId\) \+ '\/receipts'/);
  assert.match(betaHtml, /<span class="qa-label">Pledges<\/span>/);
  assert.match(betaHtml, /function renderPledgesPage\(card\)/);
  assert.match(betaHtml, /apiRequest\('\/api\/admin\/pledges'/);
  assert.match(betaHtml, /action:'certificate-email'/);
  assert.match(betaHtml, /action:'certificate-reissue'/);
  assert.match(betaHtml, /action:'certificate-void'/);
  assert.match(betaHtml, /\/api\/admin\/payroll\/tax-certificates\/generate/);
});

test("Beta exposes deep church-life, forms, and project lifecycle controls", () => {
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/admin\/church-life\/children-household'/);
  assert.match(betaHtml, /action:'child-profile-edit'/);
  assert.match(betaHtml, /children-household\/walk-ins\/' \+ encodeURIComponent/);
  assert.match(betaHtml, /action:'group-delete'/);
  assert.match(betaHtml, /action:'form-edit'/);
  assert.match(betaHtml, /method:formId \? 'PATCH' : 'POST'/);
  assert.match(betaHtml, /action:'project-archive'/);
  assert.match(betaHtml, /action:'shop-item-edit'/);
  assert.match(betaHtml, /\/api\/admin\/project-items\/' \+ encodeURIComponent\(itemId\)/);
});

test("Beta exposes secondary Classic finance maintenance and reporting controls", () => {
  assert.match(betaHtml, /action:'asset-edit'/);
  assert.match(betaHtml, /action:'liability-edit'/);
  assert.match(betaHtml, /action:'payroll-employee-edit'/);
  assert.match(betaHtml, /action:'fund-edit'/);
  assert.match(betaHtml, /action:'payout-details'/);
  assert.match(betaHtml, /\/api\/admin\/reports\/annual-summary/);
  assert.match(betaHtml, /\/api\/admin\/section18a\/it3d\/export\.psv/);
  assert.match(betaHtml, /method:assetId \? 'PATCH' : 'POST'/);
  assert.match(betaHtml, /method:liabilityId \? 'PATCH' : 'POST'/);
  assert.match(betaHtml, /method:employeeId \? 'PATCH' : 'POST'/);
});

test("Beta exposes the remaining Classic operations and setup workflows", () => {
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/admin\/operations\/overview'/);
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/admin\/church-life\/check-ins\/live'/);
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/admin\/cash-deposits\/count-candidates'/);
  assert.match(betaHtml, /cashCountIds:cashCountIds/);
  assert.match(betaHtml, /action:'counter-pin-set'/);
  assert.match(betaHtml, /\/api\/admin\/members\/' \+ encodeURIComponent\(id\) \+ '\/counter-pin'/);
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/admin\/payroll\/member-options'/);
  assert.match(betaHtml, /action:'payroll-member-add'/);
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/admin\/church-life\/children-message-delivery'/);
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/push-tokens\/me'/);
  assert.match(betaHtml, /(?:safeOptionalRequest|workspaceRequest)\('\/api\/churches\/paystack\/status'/);
});

test("Beta People attendance chart uses attendance records rather than member join dates", () => {
  assert.match(betaHtml, /chartRows\.map\(function\(row\)\{ return formatDateShort\(attendanceRowDate\(row\)\); \}\)/);
  assert.match(betaHtml, /chartRows\.map\(function\(row\)\{ return attendanceRowTotal\(row\); \}\)/);
  assert.doesNotMatch(betaHtml, /line\('cpPplAttend', gKeys\.length/);
});
