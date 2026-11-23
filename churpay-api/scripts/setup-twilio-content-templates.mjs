#!/usr/bin/env node
import dotenv from "dotenv";
import twilio from "twilio";
import {
  TEMPLATE_CONVERSATION_TYPES,
  WHATSAPP_CONTENT_TEMPLATE_BODIES,
} from "../src/messaging-twilio.js";

dotenv.config({ path: new URL("../.env", import.meta.url).pathname, override: false });
dotenv.config({ override: false });

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).trim().toLowerCase());
}

const SETUP_AUTH_TEMPLATES = parseBool(process.env.TWILIO_SETUP_AUTH_TEMPLATES, false);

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
  ticketCode: "CP-1234",
  code: "123456",
  link: "https://churpay.com/app",
  teamName: "Worship Team",
  summary: "Tomorrow: Wedding at 14:00 at Soweto; Hospital visit at Bara",
  serviceDate: "Sun 5 Oct",
  serviceTime: "09:00",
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

function extractVariableKeys(body) {
  const found = new Set();
  String(body || "").replace(/\{\{([a-zA-Z0-9_]+)\}\}/g, (_match, key) => {
    found.add(key);
    return _match;
  });
  return [...found];
}

function assertValidVariableKeys(templateKey, body) {
  for (const key of extractVariableKeys(body)) {
    if (key.length > 16) {
      throw new Error(`Template ${templateKey} uses variable "${key}" longer than Twilio's 16 character limit.`);
    }
  }
}

function extractVariables(body) {
  return Object.fromEntries(
    extractVariableKeys(body).map((key) => [key, VARIABLE_EXAMPLES[key] || key])
  );
}

function normalizeApprovalStatus(value) {
  return String(value || "").trim().toLowerCase();
}

function isActiveApprovalStatus(value) {
  return ["approved", "pending", "received", "in_review", "submitted"].includes(normalizeApprovalStatus(value));
}

function approvalNameFor(templateKey, contentSid) {
  const suffix = String(contentSid || "")
    .slice(-8)
    .toLowerCase()
    .replace(/[^a-z0-9_]/g, "");
  return suffix ? `churpay_${templateKey}_${suffix}` : `churpay_${templateKey}`;
}

function contentFriendlyName(templateKey) {
  const stamp = new Date().toISOString().replace(/[-:TZ.]/g, "").slice(0, 14);
  return `churpay_${templateKey}_${stamp}`;
}

function contentTypesFor(conversationType, body) {
  return conversationType === "AUTH"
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
}

async function fetchApproval(client, contentSid) {
  try {
    const approval = await client.content.v1.contents(contentSid).approvalFetch().fetch();
    const whatsapp = approval?.whatsapp && typeof approval.whatsapp === "object" ? approval.whatsapp : {};
    return {
      status: whatsapp.status || whatsapp.approval_status || "unknown",
      rejectionReason: whatsapp.rejection_reason || whatsapp.rejectionReason || null,
      category: whatsapp.category || null,
    };
  } catch (err) {
    return {
      status: "not_submitted",
      rejectionReason: err?.message || String(err),
      category: null,
    };
  }
}

async function listExistingByName(client) {
  const contents = await client.content.v1.contents.list({ limit: 1000 });
  const byName = new Map();
  for (const item of contents) {
    if (String(item.friendlyName || "").startsWith("churpay_")) {
      byName.set(item.friendlyName, item);
    }
  }
  // 2026-11-23: of 94 registrations at Twilio only 3 carried a name (the name was passed as friendlyName, which
  // Twilio's create ignores; it wants friendly_name). With no name to find them by, every run registered each missing
  // template again. The unnamed ones are found by their words instead.
  byName.everything = contents;
  return byName;
}
const wordsOf = (item) => String(item?.types?.["twilio/text"]?.body || "").trim();

function findReusableContent(existingByName, baseName, body = "") {
  const exact = existingByName.get(baseName);
  if (exact) return exact;
  const words = String(body || "").trim();
  return (
    [...new Set([...existingByName.values(), ...(existingByName.everything || [])])]
      .filter((item) => {
        const name = String(item?.friendlyName || "");
        return name === baseName || name.startsWith(`${baseName}_`) || (!!words && wordsOf(item) === words);
      })
      .sort((left, right) => {
        const leftTime = Date.parse(left?.dateUpdated || left?.dateCreated || "") || 0;
        const rightTime = Date.parse(right?.dateUpdated || right?.dateCreated || "") || 0;
        return rightTime - leftTime;
      })[0] || null
  );
}

async function submitApproval(client, contentSid, templateKey, category) {
  try {
    const approval = await client.content.v1
      .contents(contentSid)
      .approvalCreate
      .create({
        name: approvalNameFor(templateKey, contentSid),
        category,
        allow_category_change: true,
      });
    return {
      status: approval?.status || "submitted",
      rejectionReason: approval?.rejectionReason || null,
      allowCategoryChange: approval?.allowCategoryChange === true,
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

  // --only key1,key2 submits just those templates; a full run recreates any key missing from TWILIO_CONTENT_SIDS_JSON.
  const onlyArg = process.argv.find((a) => a.startsWith("--only="));
  const only = onlyArg ? new Set(onlyArg.slice(7).split(",").map((k) => k.trim()).filter(Boolean)) : null;
  for (const [templateKey, body] of Object.entries(WHATSAPP_CONTENT_TEMPLATE_BODIES)) {
    if (only && !only.has(templateKey)) continue;
    assertValidVariableKeys(templateKey, body);
    const conversationType = TEMPLATE_CONVERSATION_TYPES[templateKey] || "UTILITY";
    const category = APPROVAL_CATEGORIES[conversationType] || "UTILITY";
    const friendlyName = `churpay_${templateKey}`;

    if (conversationType === "AUTH" && !SETUP_AUTH_TEMPLATES) {
      rows.push({
        templateKey,
        sid: currentSidMap[templateKey] || null,
        category,
        created: false,
        source: "skipped_auth_template",
        previousApproval: null,
        approvalStatus: "skipped",
        approvalNote: "Set TWILIO_SETUP_AUTH_TEMPLATES=true after WhatsApp authentication template permission is enabled.",
        approvalSkipped: true,
      });
      continue;
    }

    let content = null;
    let previousApproval = null;
    let source = "missing";
    if (currentSidMap[templateKey]) {
      try {
        const mappedContent = await client.content.v1.contents(currentSidMap[templateKey]).fetch();
        previousApproval = await fetchApproval(client, mappedContent.sid);
        if (normalizeApprovalStatus(previousApproval.status) === "rejected") {
          source = "recreated_rejected_sid";
        } else {
          content = mappedContent;
          source = "current_sid";
        }
      } catch (err) {
        previousApproval = {
          status: "fetch_failed",
          rejectionReason: err?.message || String(err),
          category: null,
        };
        source = "recreated_unfetchable_sid";
      }
    }
    if (!content && !currentSidMap[templateKey]) {
      const found = findReusableContent(existing, friendlyName, conversationType === "AUTH" ? "" : body);
      if (found) {
        previousApproval = await fetchApproval(client, found.sid);
        if (normalizeApprovalStatus(previousApproval.status) === "rejected") {
          source = "recreated_rejected_existing";
        } else {
          content = found;
          source = "friendly_name";
        }
      }
    }
    if (!content && templateKey === "pickup_code" && sidMap.pickup_ready) {
      try {
        const aliasContent = await client.content.v1.contents(sidMap.pickup_ready).fetch();
        const aliasApproval = await fetchApproval(client, aliasContent.sid);
        if (isActiveApprovalStatus(aliasApproval.status)) {
          content = aliasContent;
          previousApproval = aliasApproval;
          source = "aliased_pickup_ready";
        }
      } catch {
        // Fall through and create a dedicated template if the alias is unavailable.
      }
    }
    let created = false;

    if (!content) {
      content = await client.content.v1.contents.create({
        friendly_name: contentFriendlyName(templateKey), // Twilio's own spelling; friendlyName was ignored
        language: "en",
        variables: conversationType === "AUTH" ? {} : extractVariables(body),
        types: contentTypesFor(conversationType, body),
      });
      created = true;
      source = source.startsWith("recreated_") ? source : "created_missing";
    }

    sidMap[templateKey] = content.sid;
    const approvalBefore = created ? { status: "not_submitted", rejectionReason: null, category: null } : await fetchApproval(client, content.sid);
    const approval = isActiveApprovalStatus(approvalBefore.status)
      ? { ...approvalBefore, skipped: true }
      : await submitApproval(client, content.sid, templateKey, category);
    rows.push({
      templateKey,
      sid: content.sid,
      category,
      created,
      source,
      previousApproval,
      approvalStatus: approval.status,
      approvalNote: approval.rejectionReason,
      approvalSkipped: approval.skipped === true,
    });
  }

  console.log(JSON.stringify({ sidMap, rows }, null, 2));
}

main().catch((err) => {
  console.error(err?.message || err);
  process.exit(1);
});
