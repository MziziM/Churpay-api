// The CRM mail check runs every 5 minutes and re-reads unfiled mail, so a busy moment at Google is no alert; three in a
// row is, and a real refusal is at once (2026-11-05: one "Gmail messages?q=…" failure emailed the owner).
import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_test";
const { privateKey } = crypto.generateKeyPairSync("rsa", { modulusLength: 2048, privateKeyEncoding: { type: "pkcs8", format: "pem" }, publicKeyEncoding: { type: "spki", format: "pem" } });
process.env.GMAIL_CRM_SERVICE_ACCOUNT_BASE64 = Buffer.from(JSON.stringify({ client_email: "crm@test.iam.gserviceaccount.com", private_key: privateKey })).toString("base64");
process.env.GMAIL_CRM_MAILBOX = "crm@churpay.test";
const { runCrmMailInbox } = await import("../src/crm-mail-inbox.js");

test("a busy Gmail warns twice, then alerts; a refusal alerts at once", async (t) => {
  let gmailStatus = 503;
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url) => String(url).includes("oauth2.googleapis.com")
    ? new Response(JSON.stringify({ access_token: "tok", expires_in: 3600 }), { status: 200 })
    : new Response(JSON.stringify({ error: { message: gmailStatus === 503 ? "The service is currently unavailable." : "Invalid query" } }), { status: gmailStatus });
  const logged = { error: 0, warn: 0 };
  const realError = console.error, realWarn = console.warn;
  console.error = () => { logged.error += 1; }; console.warn = () => { logged.warn += 1; };
  t.after(() => { globalThis.fetch = realFetch; console.error = realError; console.warn = realWarn; });

  for (let i = 0; i < 2; i += 1) assert.match((await runCrmMailInbox()).error, /currently unavailable/);
  assert.deepEqual(logged, { error: 0, warn: 2 }, "two busy runs only warn");
  await runCrmMailInbox();
  assert.deepEqual(logged, { error: 1, warn: 2 }, "the third in a row is an alert");
  gmailStatus = 400;
  await runCrmMailInbox();
  assert.equal(logged.error, 2, "a real refusal alerts straight away");
});
