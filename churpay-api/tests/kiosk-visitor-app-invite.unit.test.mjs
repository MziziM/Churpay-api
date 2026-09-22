import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import {
  MESSAGE_TEMPLATE_BODIES,
  TEMPLATE_CONVERSATION_TYPES,
  WHATSAPP_CONTENT_TEMPLATE_BODIES,
} from "../src/messaging-twilio.js";
import { fitSmsBody } from "../src/messaging-bulksms.js";

const routes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const app = await readFile(new URL("../../App.js", import.meta.url), "utf8");
const apiClient = await readFile(new URL("../../src/api.js", import.meta.url), "utf8");

function renderTemplate(body, vars) {
  return String(body).replace(/\{\{([a-zA-Z0-9_]+)\}\}/g, (_match, key) => String(vars[key] ?? ""));
}

test("the visitor app invite is a marketing template that carries the link", () => {
  assert.equal(TEMPLATE_CONVERSATION_TYPES.visitor_welcome_app, "MARKETING");
  assert.match(MESSAGE_TEMPLATE_BODIES.visitor_welcome_app, /\{\{link\}\}/);
  assert.match(WHATSAPP_CONTENT_TEMPLATE_BODIES.visitor_welcome_app, /\{\{link\}\}/);
});

test("the link survives the 160-character SMS cut at the caps the sender applies", () => {
  // SMS drivers truncate at 160 and the link is last, so the worst case the sender can produce must still fit.
  const body = renderTemplate(MESSAGE_TEMPLATE_BODIES.visitor_welcome_app, {
    firstName: "N".repeat(20),
    churchName: "C".repeat(40),
    link: "https://churpay.com/app",
  });
  assert.ok(body.length <= 160, `SMS body is ${body.length} characters`);
  assert.equal(fitSmsBody(body).endsWith("https://churpay.com/app"), true);
});

test("the sender caps the two free-text parts the template depends on", () => {
  const helper = routes.slice(routes.indexOf("async function sendVisitorAppInvite"), routes.indexOf("async function upsertNewConvertFollowup"));
  assert.match(helper, /\.slice\(0, 20\) \|\| "Friend"/);
  assert.match(helper, /churchName: String\(church\?\.name \|\| "your church"\)\.trim\(\)\.slice\(0, 40\)/);
});

test("only a visitor who was asked at the desk, and left a phone, gets the invite", () => {
  const route = routes.slice(
    routes.indexOf('"/admin/church-life/check-ins/usher"'),
    routes.indexOf('"/admin/church-life/check-ins/members"')
  );
  assert.match(route, /toBoolean\(req\.body\?\.visitorAppInvite\) === true/);
  assert.match(route, /if \(visitorMode && visitorAppInvite && visitorCreatedNow && !row\.idempotent\)/);
  assert.match(routes, /if \(!String\(member\?\.phone \|\| ""\)\.trim\(\)\) return \{ sent: false, reason: "NO_PHONE"/);
});

test("the invite records WhatsApp consent and prefers WhatsApp with an SMS fallback", () => {
  const helper = routes.slice(routes.indexOf("async function sendVisitorAppInvite"), routes.indexOf("async function upsertNewConvertFollowup"));
  assert.match(helper, /consentSource: "kiosk_visitor_checkin"/);
  assert.match(helper, /const whatsAppReady = Boolean\(resolveTwilioContentSid\("visitor_welcome_app"\)\);/);
  assert.match(helper, /preferredChannels: whatsAppReady \? \["WHATSAPP", "SMS"\] : \["SMS"\],/);
  assert.match(helper, /templateKey: "visitor_welcome_app"/);
});

test("the kiosk asks before it sends, and only once a phone is typed", () => {
  assert.match(app, /const \[visitorAppInvite, setVisitorAppInvite\] = useState\(false\);/);
  assert.match(app, /Send them the Churpay app link/);
  assert.match(app, /visitorAppInvite: visitorMode && visitorAppInvite && visitorPhoneValue \? true : undefined,/);
  assert.match(apiClient, /body\.visitorWhatsappConsent = true;/);
});
