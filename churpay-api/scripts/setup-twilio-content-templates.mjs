#!/usr/bin/env node
import dotenv from "dotenv";
import twilio from "twilio";
import {
  MESSAGE_TEMPLATE_BODIES,
  TEMPLATE_CONVERSATION_TYPES,
} from "../src/messaging-twilio.js";

dotenv.config({ path: new URL("../.env", import.meta.url).pathname, override: false });
dotenv.config({ override: false });

const APPROVAL_CATEGORIES = Object.freeze({
  MARKETING: "MARKETING",
  UTILITY: "UTILITY",
  AUTH: "AUTHENTICATION",
  SERVICE: "UTILITY",
});

const VARIABLE_EXAMPLES = Object.freeze({
  firstName: "Sipho",
  churchName: "Grace Church",
  serviceName: "Sunday Main Service",
  eventName: "Family Day",
  amount: "R100.00",
  reply: "We are praying with you.",
  childName: "Boteng",
  collectorName: "Mzwakhe Mzizi",
  pickupTime: "31 May 2026, 10:30",
  pickupCode: "1234",
  code: "123456",
});

function getTwilioClient() {
  const sid = String(process.env.TWILIO_ACCOUNT_SID || "").trim();
  const token = String(process.env.TWILIO_AUTH_TOKEN || "").trim();
  if (!sid || !token) {
    throw new Error("TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN must be set.");
  }
  return twilio(sid, token);
}

function readCurrentSidMap() {
  try {
    const parsed = JSON.parse(String(process.env.TWILIO_CONTENT_SIDS_JSON || "{}"));
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    return {};
  }
}

function extractVariables(body) {
  const found = new Set();
  String(body || "").replace(/\{\{([a-zA-Z0-9_]+)\}\}/g, (_match, key) => {
    found.add(key);
    return _match;
  });
  return Object.fromEntries(
    [...found].map((key) => [key, VARIABLE_EXAMPLES[key] || key])
  );
}

async function listExistingByName(client) {
  const contents = await client.content.v1.contents.list({ limit: 1000 });
  const byName = new Map();
  for (const item of contents) {
    if (String(item.friendlyName || "").startsWith("churpay_")) {
      byName.set(item.friendlyName, item);
    }
  }
  return byName;
}

async function submitApproval(client, contentSid, templateKey, category) {
  try {
    const approval = await client.content.v1
      .contents(contentSid)
      .approvalCreate
      .create({
        name: `churpay_${templateKey}`,
        category,
      });
    return {
      status: approval?.status || "submitted",
      rejectionReason: approval?.rejectionReason || null,
    };
  } catch (err) {
    return {
      status: "not_submitted",
      rejectionReason: err?.message || String(err),
    };
  }
}

async function main() {
  const client = getTwilioClient();
  const existing = await listExistingByName(client);
  const currentSidMap = readCurrentSidMap();
  const sidMap = {};
  const rows = [];

  for (const [templateKey, body] of Object.entries(MESSAGE_TEMPLATE_BODIES)) {
    const conversationType = TEMPLATE_CONVERSATION_TYPES[templateKey] || "UTILITY";
    const category = APPROVAL_CATEGORIES[conversationType] || "UTILITY";
    const friendlyName = `churpay_${templateKey}`;
    let content = null;
    if (currentSidMap[templateKey]) {
      content = await client.content.v1.contents(currentSidMap[templateKey]).fetch();
    }
    if (!content) content = existing.get(friendlyName);
    let created = false;

    if (!content) {
      const types =
        conversationType === "AUTH"
          ? {
              "whatsapp/authentication": {
                body: "{{1}}",
                add_security_recommendation: true,
                code_expiration_minutes: 10,
                actions: [{ type: "COPY_CODE", copy_code_text: "Copy code" }],
              },
            }
          : {
              "twilio/text": { body },
            };
      content = await client.content.v1.contents.create({
        friendlyName,
        language: "en",
        variables: conversationType === "AUTH" ? {} : extractVariables(body),
        types,
      });
      created = true;
    }

    sidMap[templateKey] = content.sid;
    const approval = await submitApproval(client, content.sid, templateKey, category);
    rows.push({
      templateKey,
      sid: content.sid,
      category,
      created,
      approvalStatus: approval.status,
      approvalNote: approval.rejectionReason,
    });
  }

  console.log(JSON.stringify({ sidMap, rows }, null, 2));
}

main().catch((err) => {
  console.error(err?.message || err);
  process.exit(1);
});
