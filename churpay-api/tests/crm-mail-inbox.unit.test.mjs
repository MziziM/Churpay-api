import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
process.env.GMAIL_CRM_MAILBOX = "crm@churpay.com";
const { replyAddressFor, leadIdFromAddresses, fromEmail, stripQuoted, addressedToAlias, mailboxUser } = await import("../src/crm-mail-inbox.js");

test("church replies into the CRM (2026-10-09): the plus-address names the church, the sender is the fallback", () => {
  const id = "cda9e3d2-e967-4f77-9262-69443aa98eb7";
  assert.equal(replyAddressFor(id), `crm+${id}@churpay.com`);
  assert.equal(leadIdFromAddresses([`Churpay <crm+${id}@churpay.com>`]), id);
  assert.equal(leadIdFromAddresses(["crm@churpay.com"]), null);
  assert.equal(leadIdFromAddresses([`crm+${id}@other.com`]), null, "another domain never matches");
  assert.equal(fromEmail("Pastor K <Pastor.K@Church.org>"), "pastor.k@church.org");
  assert.equal(stripQuoted("Yes, Tuesday works.\n\nOn Thu, 9 Oct 2026 Sine wrote:\n> Can we meet Tuesday?"), "Yes, Tuesday works.");
  // an alias on the owner's own mailbox: only mail to crm@ or crm+…@ is touched
  assert.equal(addressedToAlias([`crm+${id}@churpay.com`]), true);
  assert.equal(addressedToAlias(["Churpay <crm@churpay.com>"]), true);
  assert.equal(addressedToAlias(["mzwakhe@churpay.com"]), false);
  assert.equal(addressedToAlias(["scrm@churpay.com"]), false);
  process.env.GMAIL_CRM_USER = "mzwakhe@churpay.com"; assert.equal(mailboxUser(), "mzwakhe@churpay.com"); delete process.env.GMAIL_CRM_USER;
});

test("the rep's outbound email now carries the CRM reply-to, and the inbox runs only when configured", async () => {
  const sales = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(sales, /replyTo: replyAddressFor\(lead\.id\) \|\| me\.email/);
  const idx = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(idx, /!process\.env\.GMAIL_CRM_SERVICE_ACCOUNT_BASE64\) return;/);
  const inbox = await readFile(new URL("../src/crm-mail-inbox.js", import.meta.url), "utf8");
  assert.match(inbox, /scope: SCOPE/);
  assert.match(inbox, /gmail\.modify/);
  assert.match(inbox, /addLabelIds: \[labelId\]/, "a filed message is labelled so it is never filed twice");
});
