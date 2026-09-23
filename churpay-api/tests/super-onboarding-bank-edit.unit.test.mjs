import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Founder 2026-09-23: in the classic owner portal an application's bank details could be typed or corrected before
// confirming (Verify) and approving; the new owner portal hid that. It is back, on the review and in Edit details.
const html = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");

test("the application review always offers the bank details, beside Verify", () => {
  assert.match(html, /var editBank=make\('button','btn ghost',bankAccounts\.length\?'Edit bank details':'Add bank details'\);/);
  assert.match(html, /editBank\.setAttribute\('data-super-onb-action','edit-onb-bank'\);/);
  assert.match(html, /\} else if\(action==='edit-onb-bank'\)\{\n\s*await editOnboardingBankAccounts\(id\);/);
  const edit = html.slice(html.indexOf("async function editOnboardingBankAccounts"), html.indexOf("async function verifyOnboardingBankAccount"));
  assert.match(edit, /fields:bankAccountFields\(existing\)/);
  assert.match(edit, /apiRequest\('\/api\/super\/church-onboarding\/'\+encodeURIComponent\(id\),\{method:'PATCH',body:\{bankAccounts:accounts\}\}\)/);
});

test("Edit details carries the bank section, and only re-saves accounts that changed (a re-save undoes Verify)", () => {
  const edit = html.slice(html.indexOf("async function editOnboardingDetail"), html.indexOf("async function editOnboardingBankAccounts"));
  assert.match(edit, /\]\.concat\(bankAccountFields\(arrayOf\(request\.bankAccounts\)\)\)/);
  assert.match(edit, /bankFieldKeys\(payload\)\.forEach\(function\(k\)\{ delete payload\[k\]; \}\);/);
  assert.match(edit, /if\(editedBanks\.length && bankAccountsChanged\(existingBanks, editedBanks\)\) payload\.bankAccounts=editedBanks;/);
});
