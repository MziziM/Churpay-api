function normalize(value) {
  return String(value || "").trim();
}

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function resolveMailMode() {
  const explicit = normalize(process.env.MAIL_DELIVERY_MODE).toLowerCase();
  if (explicit) return explicit;
  if (normalize(process.env.RESEND_API_KEY)) return "resend";
  if (normalize(process.env.EMAIL_WEBHOOK_URL)) return "webhook";
  return "log";
}

function mailFromAddress() {
  const value = normalize(process.env.MAIL_FROM);
  return value || "Churpay <no-reply@churpay.com>";
}

// "Sine at Churpay <no-reply@churpay.com>": a person writing through Churpay, with replies going to them
function fromWithName(fromName) {
  const base = mailFromAddress();
  if (!fromName) return base;
  const address = (/<([^>]+)>/.exec(base) || [null, base])[1];
  return `${String(fromName).replace(/[<>"]/g, "").slice(0, 60)} at Churpay <${address}>`;
}

async function sendByResend({ to, subject, html, text, idempotencyKey, replyTo, fromName, attachments }) {
  const apiKey = normalize(process.env.RESEND_API_KEY);
  if (!apiKey) throw new Error("RESEND_API_KEY is missing");

  const response = await fetch("https://api.resend.com/emails", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${apiKey}`,
      "Content-Type": "application/json",
      ...(idempotencyKey ? { "Idempotency-Key": idempotencyKey } : {}),
    },
    body: JSON.stringify({
      from: fromWithName(fromName),
      to: [to],
      subject,
      html,
      text,
      ...(replyTo ? { reply_to: [replyTo] } : {}),
      // files such as a payslip PDF: [{ filename, content: Buffer }] (2026-10-14)
      ...(Array.isArray(attachments) && attachments.length
        ? { attachments: attachments.map((a) => ({ filename: a.filename, content: Buffer.isBuffer(a.content) ? a.content.toString("base64") : String(a.content || "") })) }
        : {}),
    }),
  });

  const raw = await response.text().catch(() => "");
  if (!response.ok) {
    throw new Error(`Resend email failed: ${response.status} ${raw}`);
  }
  return { ok: true, provider: "resend", detail: raw || "ok" };
}

async function sendByWebhook({ to, subject, html, text }) {
  const url = normalize(process.env.EMAIL_WEBHOOK_URL);
  if (!url) throw new Error("EMAIL_WEBHOOK_URL is missing");

  const response = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      from: mailFromAddress(),
      to,
      subject,
      html,
      text,
    }),
  });

  const raw = await response.text().catch(() => "");
  if (!response.ok) {
    throw new Error(`Webhook email failed: ${response.status} ${raw}`);
  }
  return { ok: true, provider: "webhook", detail: raw || "ok" };
}

async function sendByLog({ to, subject, text }) {
  console.log("[email/log]", {
    to,
    subject,
    text,
  });
  return { ok: true, provider: "log", detail: "logged" };
}

// Addresses on domains reserved for tests (RFC 2606/6761: example.com, .test, .invalid, …) can never receive mail,
// and Resend rejects them with a 422 that shows up as an error alert. Test records and smoke rows use them, so they
// are logged instead of sent.
export function isReservedTestAddress(email) {
  const domain = normalize(email).toLowerCase().split("@").pop() || "";
  return /(^|\.)example\.(com|net|org)$/.test(domain) || /\.(test|example|invalid|localhost)$/.test(domain) || domain === "localhost";
}

export async function sendEmail({ to, subject, html, text, idempotencyKey, replyTo = null, fromName = null, attachments = null }) {
  const recipient = normalize(to).toLowerCase();
  if (!recipient) throw new Error("Email recipient is required");
  const emailSubject = normalize(subject);
  if (!emailSubject) throw new Error("Email subject is required");

  if (isReservedTestAddress(recipient)) {
    console.log("[email] test address, not sent:", { to: recipient, subject: emailSubject });
    return { ok: true, provider: "log", detail: "test address, not sent" };
  }

  const mode = resolveMailMode();
  const mustDeliver = parseBool(process.env.EMAIL_DELIVERY_REQUIRED, false);

  try {
    if (mode === "resend") return await sendByResend({ to: recipient, subject: emailSubject, html, text, idempotencyKey, replyTo, fromName, attachments });
    if (mode === "webhook") return await sendByWebhook({ to: recipient, subject: emailSubject, html, text });
    return await sendByLog({ to: recipient, subject: emailSubject, html, text });
  } catch (err) {
    if (mustDeliver) throw err;
    console.error("[email] delivery failed, falling back to log:", err?.message || err);
    return await sendByLog({ to: recipient, subject: emailSubject, html, text });
  }
}
