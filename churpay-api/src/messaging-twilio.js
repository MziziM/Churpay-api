import twilio from "twilio";

export const TEMPLATE_CONVERSATION_TYPES = Object.freeze({
  service_reminder: "MARKETING",
  cash_record_reminder: "MARKETING",
  sunday_checkin_reminder: "MARKETING",
  event_invite: "MARKETING",
  event_ticket: "UTILITY",
  visitor_welcome: "MARKETING",
  visitor_welcome_app: "MARKETING",
  visitor_sunday_invite: "MARKETING",
  // the warm wording, and two more messages (founder 2026-11-21: "add more automatic messages ... warmly and humanly")
  visitor_thanks_warm: "MARKETING",
  visitor_invite_warm: "MARKETING",
  visitor_second_invite: "MARKETING",
  visitor_welcome_back: "MARKETING",
  // a member who usually comes and missed two Sundays (founder 2026-11-24: "we missed you personal texted")
  member_missed_you: "MARKETING",
  pastor_month: "MARKETING", // Meta approved it as MARKETING (2026-10-21), so it is counted and charged as one
  visiting_checkin_ask: "UTILITY",
  giving_receipt: "UTILITY",
  prayer_reply: "UTILITY",
  checkin_confirm: "UTILITY",
  pickup_collected: "UTILITY",
  pickup_collected_notice: "UTILITY",
  pickup_ready: "UTILITY",
  pickup_code: "UTILITY",
  otp_code: "AUTH",
  sales_pipeline_reminder: "UTILITY",
  // Service plans: someone was put on a Sunday team (founder 2026-09-27)
  serving_scheduled: "UTILITY",
  // A pastor's own diary: the evening before and an hour before an engagement (founder 2026-09-29)
  pastor_diary_reminder: "UTILITY",
});

export const KNOWN_MESSAGE_TEMPLATE_KEYS = Object.freeze(Object.keys(TEMPLATE_CONVERSATION_TYPES));

export const MESSAGE_TEMPLATE_BODIES = Object.freeze({
  service_reminder:
    "Hi {{firstName}}, this is a reminder from {{churchName}}. {{serviceName}} is coming up soon. Please open ChurPay for the latest service details.",
  cash_record_reminder:
    "Hi {{firstName}}, giving cash tomorrow at {{churchName}}? Record it in ChurPay after the service so it is counted.",
  sunday_checkin_reminder:
    "Hi {{firstName}}, {{serviceName}} is today at {{churchName}}. Check in on ChurPay when you arrive, or send an apology in the app.",
  event_invite:
    "Hi {{firstName}}, {{churchName}} invites you to {{eventName}}. Please open ChurPay to view the event details and register if you can attend.",
  event_ticket:
    "Hi {{firstName}}, your registration for {{eventName}} at {{churchName}} is confirmed. Your ticket code is {{ticketCode}}. Please show this code at the door.",
  visitor_welcome: "Hi {{firstName}}, thank you for visiting {{churchName}}. We are glad you joined us.",
  // the invite before the next Sunday, sent only to visitors who said yes at the desk (founder 2026-10-19); needs Meta's approval
  visitor_sunday_invite: "Hi {{firstName}}, it was good to have you at {{churchName}}. We would love to see you again this Sunday at {{serviceTime}}. Reply STOP to stop these messages.",
  // Founder 2026-11-21: "add more automatic messages and the messages be warmly and humanly instead of being just plain
  // and personal". Four messages in a person's voice, each needing Meta's approval; until a warm one is approved the
  // plain one above goes instead, and the two new messages are not planned at all. None asks for money. Each starts
  // and ends on words, not a variable (Meta's rule).
  visitor_thanks_warm: "Hi {{firstName}}, it is all of us at {{churchName}}. Thank you for worshipping with us. It really was good to have you in the house, and we hope you felt at home. You are always welcome here. Reply STOP to stop these messages.",
  visitor_invite_warm: "Hi {{firstName}}, we have been thinking about you since you visited {{churchName}}. We meet again this Sunday at {{serviceTime}} and we would love to have you with us. Come as you are, we will keep a seat for you. Reply STOP to stop these messages.",
  // two weeks after the first invite, only if they have not come back; it is the last invite
  visitor_second_invite: "Hi {{firstName}}, it is {{churchName}} again. We have not forgotten you, and we wanted you to know the door is always open. We are together this Sunday at {{serviceTime}}, and seeing you would make our day. Reply STOP to stop these messages.",
  // the morning after they come a second time
  visitor_welcome_back: "Hi {{firstName}}, seeing you back at {{churchName}} made our day. Thank you for coming again. We are so glad you are here, and we hope this is starting to feel like home. Reply STOP to stop these messages.",
  member_missed_you: "Hi {{firstName}}, we missed you at {{churchName}} these past two Sundays, and we wanted you to know you are thought of. We hope all is well with you and your family. Your seat is waiting, and it would be so good to see you again. Reply STOP to stop these messages.",
  // the Pastor's month on the 1st, to pastors and main admins (founder 2026-10-21); needs Meta's approval
  pastor_month: "Hi {{firstName}}, {{churchName}} in {{month}}: giving {{giving}}, {{attendance}} a Sunday, {{people}} people. The full report is in your email and under Reports in the admin portal.",
  // The link is last, and SMS drivers cut at 160 characters, so the sender caps firstName and churchName to keep it.
  visitor_welcome_app:
    "Hi {{firstName}}, thanks for visiting {{churchName}}. Get the Churpay app to give and check in: {{link}}",
  // A kiosk at another church asked whether this person is the one checking in. Deliberately no link and no detail:
  // the answer happens in the app, and anyone who was not there can ignore it without anything being shared.
  visiting_checkin_ask:
    "Hi {{firstName}}, {{churchName}} is checking you in as a visitor. Open Churpay and tap Yes if this is you.",
  giving_receipt: "Hi {{firstName}}, {{churchName}} received your gift of {{amount}}. Thank you.",
  prayer_reply:
    "Hi {{firstName}}, {{churchName}} has replied to your prayer request in ChurPay. Please open the app to read the reply and continue the conversation.",
  checkin_confirm: "Hi {{firstName}}, your {{churchName}} check-in is confirmed.",
  pickup_collected:
    "Hi {{firstName}}, ChurPay confirms {{childName}} was picked up from {{churchName}} by {{collectorName}}. Time: {{pickupTime}}.",
  pickup_collected_notice:
    "Hi {{firstName}}, this is a ChurPay child safety notice. {{childName}} has been picked up from the kids desk by {{collectorName}} at {{pickupTime}}. If this was not expected, please contact your church immediately.",
  pickup_ready: "Hi {{firstName}}, your child pickup QR is ready in ChurPay. Open the app and show it at the kids desk.",
  pickup_code: "Hi {{firstName}}, your ChurPay pickup code is {{pickupCode}}. Show it at the kids desk.",
  otp_code: "Your ChurPay code is {{code}}.",
  // Churpay's own sales team, from the morning digest (SMS only)
  sales_pipeline_reminder: "Hi {{firstName}}, Churpay sales: {{summary}}. Open your pipeline: {{link}}",
  // SMS is cut at 160: the sender caps firstName (20) and teamName (30), so the worst case is ~145.
  serving_scheduled: "Hi {{firstName}}, you are serving on {{teamName}} on {{serviceDate}}. Open Churpay to accept or decline.",
  // SMS is cut at 160: the sender caps firstName (20) and summary (85).
  pastor_diary_reminder: "Hi {{firstName}}, your Churpay diary: {{summary}}. Open Churpay for details.",
});

export const WHATSAPP_CONTENT_TEMPLATE_BODIES = Object.freeze({
  ...MESSAGE_TEMPLATE_BODIES,
  service_reminder:
    "Hi {{firstName}}, this is a service reminder from {{churchName}}. The upcoming service is {{serviceName}}. Please open ChurPay before you arrive to confirm the latest service time, venue notes, check-in details, and any updates from your church team.",
  cash_record_reminder:
    "Hi {{firstName}}, this is a giving record reminder from {{churchName}}. If you give cash at church, please record it in ChurPay after the service so your church can reconcile giving safely and keep your records accurate.",
  sunday_checkin_reminder:
    "Hi {{firstName}}, this is a Sunday check-in reminder from {{churchName}}. The service listed for today is {{serviceName}}. Please open ChurPay when you arrive to check in, or send an apology in the app if you cannot attend.",
  event_invite:
    "Hi {{firstName}}, here is an invitation from {{churchName}}. You are invited to the church event called {{eventName}}. Please open ChurPay to view the event details, confirm your registration, and check any updates before the event.",
  event_ticket:
    "Hi {{firstName}}, your registration for {{eventName}} at {{churchName}} is confirmed. Please open ChurPay to view your ticket and check-in details for this event.",
  prayer_reply:
    "Hi {{firstName}}, your church team at {{churchName}} has replied to your prayer request in ChurPay. Please open the app to read the response, continue the conversation, and let the team know how they can keep praying with you.",
  visiting_checkin_ask:
    "Hi {{firstName}}, {{churchName}} is checking you in as a visitor at their service today. Open Churpay and tap Yes if this is you. If it was not you, ignore this message and nothing about you is shared.",
  visitor_welcome_app:
    "Hi {{firstName}}, thank you for visiting {{churchName}}. You asked us at the welcome desk to send you the Churpay app. Download it here: {{link}}. In the app you can give to {{churchName}}, check in on a Sunday, keep every receipt, and see what is on at church.",
  pickup_collected:
    "Hi {{firstName}}, ChurPay confirms that {{childName}} was picked up from {{churchName}} by {{collectorName}}. The recorded pickup time is {{pickupTime}}. If this was unexpected, please contact your church team immediately.",
  pickup_collected_notice:
    "Hi {{firstName}}, this is a ChurPay child safety notice from {{churchName}}. {{childName}} was picked up from the kids desk by {{collectorName}} at {{pickupTime}}. If this was not expected, please contact your church immediately.",
  pickup_ready:
    "Hi {{firstName}}, your child pickup pass is ready. Show the QR pass already created in ChurPay at the kids desk so the team can confirm pickup safely.",
  pickup_code:
    "Hi {{firstName}}, your child pickup pass is ready. Show the QR pass already created in ChurPay at the kids desk so the team can confirm pickup safely.",
  // Meta rejected the SMS wording here twice on 2026-09-22: first as too many variables for its length, then because
  // it ended on {{link}} — a WhatsApp template may not start or end with a variable. The link now sits mid-sentence.
  // The SMS body keeps the short wording, and its trailing link, because SMS is billed by length and has no such rule.
  sales_pipeline_reminder:
    "Hi {{firstName}}, here is your Churpay sales pipeline for today. {{summary}}. Open {{link}} to see which leads are waiting on you, log the visits and calls you make, and keep your commission statement current.",
  serving_scheduled:
    "Hi {{firstName}}, {{churchName}} has asked you to serve on the {{teamName}} team at {{serviceName}} on {{serviceDate}}. Please open ChurPay to accept or decline, so your team leader knows who is coming and can plan the service with you.",
  // Starts and ends on words, not a variable (Meta's rule).
  pastor_diary_reminder:
    "Hi {{firstName}}, this is a reminder from your Churpay diary at {{churchName}}. {{summary}}. Open the Churpay pastors app to see the details, change the time or cancel it.",
});

const SMS_TEMPLATES = MESSAGE_TEMPLATE_BODIES;

function extractTemplateVariableKeys(body) {
  const found = new Set();
  String(body || "").replace(/\{\{([a-zA-Z0-9_]+)\}\}/g, (_match, key) => {
    found.add(key);
    return _match;
  });
  return [...found];
}

const WHATSAPP_CONTENT_VARIABLE_KEYS = Object.freeze(
  Object.fromEntries(
    Object.entries(WHATSAPP_CONTENT_TEMPLATE_BODIES).map(([templateKey, body]) => [
      templateKey,
      extractTemplateVariableKeys(body),
    ])
  )
);

function parseContentSidMap() {
  const raw = String(process.env.TWILIO_CONTENT_SIDS_JSON || "").trim();
  if (!raw) return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch (err) {
    console.error("[messaging-twilio] invalid TWILIO_CONTENT_SIDS_JSON", err?.message || err);
    return {};
  }
}

const TEMPLATE_CONTENT_SIDS = parseContentSidMap();

function contentSidCandidates(value) {
  const raw = String(value || "").trim();
  if (!raw) return [];
  const normalized = raw.replace(/\s+/g, "_");
  const lower = normalized.toLowerCase();
  const withoutPrefix = lower.startsWith("churpay_") ? lower.slice("churpay_".length) : lower;
  return [...new Set([raw, normalized, lower, normalized.toUpperCase(), withoutPrefix])].filter(Boolean);
}

export function resolveTwilioContentSid(value) {
  const raw = String(value || "").trim();
  if (/^HX[a-f0-9]{32}$/i.test(raw)) return raw;
  for (const candidate of contentSidCandidates(raw)) {
    const sid = String(TEMPLATE_CONTENT_SIDS[candidate] || "").trim();
    if (sid) return sid;
  }
  return "";
}

function statusCallbackUrl() {
  const explicit = String(process.env.TWILIO_STATUS_CALLBACK_URL || "").trim();
  if (explicit) return explicit;
  const base = String(process.env.PUBLIC_BASE_URL || "").trim().replace(/\/+$/, "");
  return base ? `${base}/webhooks/twilio/messages` : null;
}

function client() {
  const sid = String(process.env.TWILIO_ACCOUNT_SID || "").trim();
  const token = String(process.env.TWILIO_AUTH_TOKEN || "").trim();
  if (!sid || !token) throw new Error("Twilio credentials are not configured.");
  return twilio(sid, token);
}

// Twilio takes international numbers only. A South African number typed the local way (081 056 0183, 0027…, 27…)
// becomes +27…; anything already starting with + is left as typed. (2026-10-05: the sales digest sent a rep's
// "0810560183" as is and Twilio refused it: "The 'To' number 0810560183 is not a valid phone number.")
export function normalizePhone(value) {
  const raw = String(value || "").trim();
  if (!raw) return "";
  if (raw.startsWith("whatsapp:")) return `whatsapp:${normalizePhone(raw.slice(9))}`;
  const compact = raw.replace(/[\s()\-.]/g, "");
  if (compact.startsWith("+")) return compact;
  const digits = compact.replace(/\D/g, "");
  if (/^0[1-9]\d{8}$/.test(digits)) return `+27${digits.slice(1)}`;
  if (/^0027[1-9]\d{8}$/.test(digits)) return `+${digits.slice(2)}`;
  if (/^27[1-9]\d{8}$/.test(digits)) return `+${digits}`;
  return compact;
}

function renderTemplate(template, vars = {}) {
  return String(template || "").replace(/\{\{([a-zA-Z0-9_]+)\}\}/g, (_match, key) => String(vars?.[key] ?? ""));
}

function contentVariablesForTemplate(templateKey, vars = {}) {
  if (templateKey === "otp_code") {
    const code = String(vars?.code || "").trim();
    if (!code) throw new Error("OTP code is required.");
    if (code.length >= 15) throw new Error("WhatsApp OTP code must be fewer than 15 characters.");
    return { 1: code };
  }
  const keys = WHATSAPP_CONTENT_VARIABLE_KEYS[templateKey] || [];
  if (keys.length) {
    return Object.fromEntries(
      keys
        .filter((key) => Object.prototype.hasOwnProperty.call(vars || {}, key))
        // Twilio takes text only: a number or null in any variable fails the whole message (2026-10-19)
        .map((key) => [key, String(vars[key] ?? "").trim()])
    );
  }
  return vars || {};
}

function failure(error, conversationType = null) {
  return {
    ok: false,
    providerMessageId: null,
    error: String(error?.message || error || "Message send failed"),
    conversationType,
  };
}

/** The places of a known template that have no words to go in them (the one-time code template is checked on its own). */
export function missingTemplateValues(templateKey, variables = {}) {
  if (templateKey === "otp_code") return [];
  return (WHATSAPP_CONTENT_VARIABLE_KEYS[templateKey] || []).filter((key) => !String(variables?.[key] ?? "").trim());
}

export function isKnownMessageTemplateKey(value) {
  return KNOWN_MESSAGE_TEMPLATE_KEYS.includes(String(value || "").trim());
}

export async function sendWhatsAppContentViaTwilio({ to, templateKey, contentSid, vars = {} } = {}) {
  const resolvedContentSid = resolveTwilioContentSid(contentSid) || resolveTwilioContentSid(templateKey);
  const normalizedTemplateKey = String(templateKey || "").trim();
  const conversationType = TEMPLATE_CONVERSATION_TYPES[normalizedTemplateKey] || null;
  try {
    if (!resolvedContentSid) {
      return failure(`Missing Twilio Content SID for template "${normalizedTemplateKey || contentSid || "missing"}".`, conversationType);
    }
    const from = String(process.env.TWILIO_WHATSAPP_FROM || "").trim();
    if (!from) return failure("TWILIO_WHATSAPP_FROM is not configured.", conversationType);
    const target = normalizePhone(to);
    if (!target) return failure("WhatsApp recipient phone is required.", conversationType);
    const variables = isKnownMessageTemplateKey(normalizedTemplateKey)
      ? contentVariablesForTemplate(normalizedTemplateKey, vars)
      : vars || {};
    // Every place in the template must have its own words. A place left empty is filled by WhatsApp with the sample
    // the template was approved with ("Sipho", "Grace Church"), so a real person got someone else's name and church
    // (founder 2026-11-04 and 2026-11-23). Such a message is not sent at all.
    const missing = missingTemplateValues(normalizedTemplateKey, variables);
    if (missing.length) return failure(`Not sent: the ${normalizedTemplateKey} message has no value for ${missing.join(", ")}.`, conversationType);
    const message = await client().messages.create({
      from,
      to: target.startsWith("whatsapp:") ? target : `whatsapp:${target}`,
      contentSid: resolvedContentSid,
      contentVariables: JSON.stringify(variables),
      ...(statusCallbackUrl() ? { statusCallback: statusCallbackUrl() } : {}),
    });
    return { ok: true, providerMessageId: message?.sid || null, error: null, conversationType };
  } catch (err) {
    return failure(err, conversationType);
  }
}

export async function sendViaTwilio({ channel, to, template, vars = {}, templateLanguage = "en" } = {}) {
  const normalizedChannel = String(channel || "").trim().toUpperCase();
  const templateKey = String(template || "").trim();
  const conversationType = TEMPLATE_CONVERSATION_TYPES[templateKey] || null;

  try {
    if (!isKnownMessageTemplateKey(templateKey)) {
      return failure(`Unknown messaging template: ${templateKey || "missing"}`, conversationType);
    }

    if (normalizedChannel === "WHATSAPP") {
      return sendWhatsAppContentViaTwilio({ to, templateKey, vars });
    }

    if (normalizedChannel === "SMS") {
      const from = String(process.env.TWILIO_SMS_FROM || "").trim();
      if (!from) return failure("TWILIO_SMS_FROM is not configured.", null);
      const body = renderTemplate(SMS_TEMPLATES[templateKey], vars);
      if (body.length > 160) return failure("SMS template is longer than 160 characters.", null);
      const target = normalizePhone(to);
      if (!target) return failure("SMS recipient phone is required.", null);
      const message = await client().messages.create({
        from,
        to: target,
        body,
        ...(statusCallbackUrl() ? { statusCallback: statusCallbackUrl() } : {}),
      });
      return { ok: true, providerMessageId: message?.sid || null, error: null, conversationType: null };
    }

    return failure(`Unsupported Twilio channel: ${normalizedChannel || "missing"}`, conversationType);
  } catch (err) {
    return failure(err, conversationType);
  }
}
