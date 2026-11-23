// Founder 2026-11-23, with a screenshot: Thabiso got "Hi Sipho, Grace Church received your gift of 10" after his R10
// cash gift was confirmed ("why people get wrong names and churches?"). The same had reached the founder on 2026-11-04.
// "Sipho" and "Grace Church" are the sample words the template was approved with: WhatsApp shows them wherever a
// message is sent with no value for that place.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");

test("the WhatsApp copy of a notification is queued with the values worked out for the template", () => {
  const src = read("src/notifications.js");
  assert.match(src, /data: whatsappContext\?\.payload\?\.data && typeof whatsappContext\.payload\.data === "object" \? whatsappContext\.payload\.data : payload\.data,\n    channel: "WHATSAPP",/);
  // and those values are the member's first name, the church's name and the amount as money
  const wa = read("src/whatsapp-delivery.js");
  assert.match(wa, /if \(!normalize\(data\.firstName\)\) data\.firstName = firstName\(member\.fullName\);/);
  assert.match(wa, /if \(!normalize\(data\.churchName\)\) data\.churchName = normalize\(settings\.churchName\) \|\| "your church";/);
});

test("a template with a place left empty is not sent", async () => {
  const { missingTemplateValues } = await import("../src/messaging-twilio.js");
  // what went to Thabiso: only the amount, as a bare number
  assert.deepEqual(missingTemplateValues("giving_receipt", { amount: "10" }), ["firstName", "churchName"]);
  assert.deepEqual(missingTemplateValues("giving_receipt", { firstName: "Thabiso", churchName: " ", amount: "R10.00" }), ["churchName"]);
  assert.deepEqual(missingTemplateValues("giving_receipt", { firstName: "Thabiso", churchName: "The Great Commission Church of Christ", amount: "R10.00" }), []);
  assert.deepEqual(missingTemplateValues("otp_code", {}), []);
  const src = read("src/messaging-twilio.js");
  const send = src.slice(src.indexOf("export async function sendWhatsAppContentViaTwilio"), src.indexOf("export async function sendViaTwilio"));
  // checked before the message is handed to Twilio
  assert.ok(send.indexOf("if (missing.length) return failure(") > 0 && send.indexOf("if (missing.length) return failure(") < send.indexOf("client().messages.create("));
});

test("a row queued before the fix is filled in by the worker before it goes", () => {
  const wa = read("src/whatsapp-delivery.js");
  assert.match(wa, /if \(context\?\.churchId && context\?\.memberId && \(!normalize\(data\.firstName\) \|\| !normalize\(data\.churchName\)\)\) \{/);
  assert.match(wa, /if \(member\) data = enrichPayloadForTemplate\(\{ payload: \{ \.\.\.payload, data \}, member, settings, templateKey \}\)\.data;/);
});
