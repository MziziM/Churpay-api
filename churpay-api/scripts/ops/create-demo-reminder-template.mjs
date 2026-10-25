// The WhatsApp reminder the day before a demo (founder 2026-10-25: 'yes build them all'): made once in Twilio with a
// Yes and a Move button, then sent to Meta for approval as UTILITY. The CRM finds it by its name, so no server setting
// is needed; reminders wait until Meta approves it. Running it again only shows where it stands.
//
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/create-demo-reminder-template.mjs            (shows only)
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/create-demo-reminder-template.mjs --apply    (creates + submits)
import { DEMO_REMINDER_TEMPLATE, DEMO_REMINDER_BODY, DEMO_YES, DEMO_MOVE } from "../../src/sales-rep-tools.js";

const apply = process.argv.includes("--apply");
const sid = String(process.env.TWILIO_ACCOUNT_SID || "").trim();
const token = String(process.env.TWILIO_AUTH_TOKEN || "").trim();
if (!sid || !token) { console.error("TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN are needed."); process.exit(2); }
const auth = { Authorization: `Basic ${Buffer.from(`${sid}:${token}`).toString("base64")}` };
const api = async (path, opts = {}) => {
  const res = await fetch(`https://content.twilio.com/v1${path}`, { ...opts, headers: { ...auth, ...(opts.body ? { "Content-Type": "application/json" } : {}) } });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(`${res.status} ${data?.message || JSON.stringify(data).slice(0, 300)}`);
  return data;
};

const list = await api("/Content?PageSize=200");
let content = (list.contents || []).find((c) => c.friendly_name === DEMO_REMINDER_TEMPLATE);
if (!content) {
  console.log(`${apply ? "Creating" : "Would create"} ${DEMO_REMINDER_TEMPLATE}: "${DEMO_REMINDER_BODY}" with buttons "Yes, see you then" and "Please move it"`);
  if (!apply) process.exit(0);
  content = await api("/Content", { method: "POST", body: JSON.stringify({
    friendly_name: DEMO_REMINDER_TEMPLATE,
    language: "en",
    variables: { 1: "Pastor", 2: "Grace Family Church", 3: "13:00", 4: "Sine" },
    types: {
      "twilio/quick-reply": { body: DEMO_REMINDER_BODY, actions: [{ title: "Yes, see you then", id: DEMO_YES }, { title: "Please move it", id: DEMO_MOVE }] },
      "twilio/text": { body: DEMO_REMINDER_BODY },
    },
  }) });
  console.log("Created", content.sid);
}
const approval = await api(`/Content/${content.sid}/ApprovalRequests`).catch(() => ({}));
const status = approval?.whatsapp?.status || "not submitted";
console.log(`${DEMO_REMINDER_TEMPLATE} ${content.sid}: WhatsApp approval ${status}`);
if (status === "not submitted" || status === "unsubmitted") {
  if (!apply) { console.log("Add --apply to send it to Meta for approval."); process.exit(0); }
  const sent = await api(`/Content/${content.sid}/ApprovalRequests/whatsapp`, { method: "POST", body: JSON.stringify({ name: DEMO_REMINDER_TEMPLATE, category: "UTILITY" }) });
  console.log("Sent to Meta:", sent?.status || "submitted", "· category UTILITY");
}
process.exit(0);
