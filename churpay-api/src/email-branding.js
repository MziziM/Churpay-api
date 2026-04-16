const BRAND = Object.freeze({
  background: "#0A0A0A",
  card: "#141414",
  elevated: "#1A1A1A",
  ink: "#E8E8E8",
  teal: "#0ba896",
  tealDeep: "#0BA896",
  focus: "rgba(11,168,150,0.15)",
  border: "#1E1E1E",
  muted: "rgba(255,255,255,0.45)",
  amber: "#b45309",
});

function normalize(value) {
  return String(value || "").trim();
}

function escapeHtml(value) {
  return String(value == null ? "" : value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

export function normalizeWebBaseUrl(value) {
  const base = normalize(value) || "https://churpay.com";
  return base.replace(/\/+$/, "");
}

export function formatEmailDateTime(value) {
  const date = new Date(String(value || ""));
  if (!Number.isFinite(date.getTime())) return "";
  try {
    return new Intl.DateTimeFormat("en-ZA", {
      dateStyle: "medium",
      timeStyle: "short",
      timeZone: "Africa/Johannesburg",
    }).format(date);
  } catch (_err) {
    return date.toISOString();
  }
}

function normalizeRows(rows = []) {
  return (Array.isArray(rows) ? rows : [])
    .map((row) => (Array.isArray(row) ? row : [row?.label, row?.value]))
    .map(([label, value]) => [normalize(label), normalize(value)])
    .filter(([label, value]) => label && value);
}

function normalizeNotes(notes = []) {
  return (Array.isArray(notes) ? notes : [notes]).map((entry) => normalize(entry)).filter(Boolean);
}

function renderDetailTable(rows = []) {
  const safeRows = normalizeRows(rows);
  if (!safeRows.length) return "";
  return `
    <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:separate;border-spacing:0;margin-top:18px;border:1px solid ${BRAND.border};border-radius:20px;overflow:hidden;background:${BRAND.card};">
      ${safeRows
        .map(
          ([label, value], index) => `
            <tr>
              <td style="padding:12px 14px;color:${BRAND.muted};font-size:13px;width:38%;border-bottom:${index === safeRows.length - 1 ? "0" : `1px solid ${BRAND.border}`};">${escapeHtml(
                label
              )}</td>
              <td style="padding:12px 14px;color:#E8E8E8;font-size:13px;font-weight:700;border-bottom:${
                index === safeRows.length - 1 ? "0" : `1px solid ${BRAND.border}`
              };">${escapeHtml(value)}</td>
            </tr>
          `
        )
        .join("")}
    </table>
  `;
}

function renderNotes(notes = []) {
  const safeNotes = normalizeNotes(notes);
  if (!safeNotes.length) return "";
  return `
    <div style="margin-top:18px;padding:14px 16px;background:${BRAND.elevated};border:1px solid ${BRAND.border};border-radius:20px;">
      ${safeNotes
        .map((entry) => `<p style="margin:0 0 8px;color:${BRAND.muted};font-size:13px;line-height:1.7;">${escapeHtml(entry)}</p>`)
        .join("")}
    </div>
  `;
}

function renderShell({
  headline,
  intro,
  statusPill = "",
  accent = BRAND.teal,
  bodyHtml = "",
  actionLabel = "",
  actionUrl = "",
  webBaseUrl = "https://churpay.com",
  footerText = "Churpay Operating System for Modern Churches",
}) {
  const base = normalizeWebBaseUrl(webBaseUrl);
  const logoUrl =
    normalize(process.env.CHURPAY_EMAIL_LOGO_URL) ||
    `${base}/assets/brand/churpay-logo-light.png?v=20260416dark`;
  return `
<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <link rel="preconnect" href="https://fonts.googleapis.com" />
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;600;800&family=Syne:wght@800&display=swap" rel="stylesheet" />
  </head>
  <body style="margin:0;padding:0;background:${BRAND.background};font-family:Inter,-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;color:${BRAND.ink};">
    <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="padding:32px 12px;background:${BRAND.background};">
      <tr>
        <td align="center">
          <table role="presentation" cellpadding="0" cellspacing="0" width="640" style="max-width:640px;width:100%;background:${BRAND.card};border:1px solid ${BRAND.border};border-radius:28px;overflow:hidden;box-shadow:0 18px 44px rgba(0,0,0,0.3);">
            <tr>
              <td style="padding:28px 28px 22px;background:${escapeHtml(accent)};">
                <table role="presentation" cellpadding="0" cellspacing="0" width="100%">
                  <tr>
                    <td align="left">
                      <img src="${escapeHtml(logoUrl)}" alt="Churpay" style="display:block;height:48px;width:auto;" />
                    </td>
                  </tr>
                </table>
                <div style="margin-top:24px;max-width:420px;">
                  ${normalize(statusPill)
                    ? `<div style="display:inline-block;padding:7px 12px;border-radius:999px;background:rgba(255,255,255,0.08);color:#ffffff;font-size:11px;font-weight:800;letter-spacing:.08em;text-transform:uppercase;border:1px solid rgba(255,255,255,0.08);">${escapeHtml(
                        statusPill
                      )}</div>`
                    : ""}
                  <h2 style="margin:16px 0 10px;font-size:34px;line-height:1.02;color:#ffffff;font-weight:800;letter-spacing:-0.03em;font-family:Syne,Inter,'Segoe UI',sans-serif;">${escapeHtml(
                    headline
                  )}</h2>
                  <p style="margin:0;color:rgba(255,255,255,0.72);font-size:15px;line-height:1.75;">${escapeHtml(intro)}</p>
                </div>
              </td>
            </tr>
            <tr>
              <td style="padding:24px 28px 14px;">
                <div style="background:${BRAND.elevated};border:1px solid ${BRAND.border};border-radius:24px;padding:22px 22px 20px;">
                  <p style="margin:0;color:rgba(255,255,255,0.5);font-size:14px;line-height:1.75;">Everything you need is below.</p>
                  ${bodyHtml}
                  ${
                    normalize(actionLabel) && normalize(actionUrl)
                      ? `<p style="margin:22px 0 0;">
                          <a href="${escapeHtml(actionUrl)}" style="display:inline-block;padding:14px 20px;background:${BRAND.teal};color:#FFFFFF;text-decoration:none;border-radius:999px;font-size:13px;font-weight:800;letter-spacing:.01em;">${escapeHtml(
                            actionLabel
                          )}</a>
                        </p>`
                      : ""
                  }
                </div>
                <div style="padding:18px 2px 8px;">
                  <p style="margin:0;color:rgba(255,255,255,0.3);font-size:12px;line-height:1.7;">
                    ${escapeHtml(footerText)}
                  </p>
                  <p style="margin:8px 0 0;color:rgba(255,255,255,0.3);font-size:12px;line-height:1.7;">
                    Need help? Reply to this email or contact <a href="mailto:support@churpay.com" style="color:${BRAND.teal};text-decoration:none;font-weight:700;">support@churpay.com</a>.
                  </p>
                </div>
              </td>
            </tr>
          </table>
        </td>
      </tr>
    </table>
  </body>
</html>
`;
}

function buildTextBody({ recipientName = "", intro = "", code = "", details = [], notes = [], actionLabel = "", actionUrl = "" }) {
  const lines = [];
  const safeName = normalize(recipientName);
  if (safeName) lines.push(`Hi ${safeName},`);
  if (intro) lines.push("", intro);
  if (code) lines.push("", "Code:", code);
  for (const [label, value] of normalizeRows(details)) {
    lines.push(`${label}: ${value}`);
  }
  const safeNotes = normalizeNotes(notes);
  if (safeNotes.length) {
    lines.push("");
    for (const note of safeNotes) lines.push(note);
  }
  if (normalize(actionLabel) && normalize(actionUrl)) {
    lines.push("", `${actionLabel}:`, normalize(actionUrl));
  }
  return lines.filter((line, idx, arr) => !(line === "" && arr[idx - 1] === "")).join("\n");
}

export function buildBrandedCodeEmail({
  subject = "Churpay security code",
  recipientName = "",
  headline = "Your Security Code",
  intro = "Use this code to continue.",
  code = "",
  expiresAt = "",
  statusPill = "SECURE CODE",
  details = [],
  notes = [],
  actionLabel = "",
  actionUrl = "",
  accent = BRAND.teal,
  webBaseUrl = "https://churpay.com",
}) {
  const safeCode = normalize(code);
  const expiryLabel = formatEmailDateTime(expiresAt);
  const detailRows = [...normalizeRows(details)];
  if (expiryLabel) detailRows.push(["Expires", expiryLabel]);

  const bodyHtml = [
    safeCode
      ? `<div style="margin-top:18px;padding:18px 18px;border:1px solid ${BRAND.border};background:${BRAND.focus};border-radius:20px;">
           <p style="margin:0 0 8px;color:${BRAND.teal};font-size:11px;font-weight:800;letter-spacing:.1em;text-transform:uppercase;">Verification code</p>
           <p style="margin:0;font-size:30px;line-height:1.05;font-weight:800;letter-spacing:5px;color:#FFFFFF;font-family:Syne,Inter,'Segoe UI',sans-serif;">${escapeHtml(safeCode)}</p>
         </div>`
      : "",
    renderDetailTable(detailRows),
    renderNotes(notes),
  ]
    .filter(Boolean)
    .join("");

  return {
    subject: normalize(subject) || "Churpay security code",
    text: buildTextBody({
      recipientName,
      intro,
      code: safeCode,
      details: detailRows,
      notes,
      actionLabel,
      actionUrl,
    }),
    html: renderShell({
      headline,
      intro,
      statusPill,
      accent,
      bodyHtml,
      actionLabel,
      actionUrl,
      webBaseUrl,
    }),
  };
}

export function buildBrandedInfoEmail({
  subject = "Churpay update",
  recipientName = "",
  headline = "Update",
  intro = "",
  statusPill = "",
  details = [],
  notes = [],
  extraText = [],
  extraHtml = "",
  actionLabel = "",
  actionUrl = "",
  accent = BRAND.teal,
  webBaseUrl = "https://churpay.com",
}) {
  const detailRows = normalizeRows(details);
  const extraTextLines = (Array.isArray(extraText) ? extraText : [extraText]).map((entry) => normalize(entry)).filter(Boolean);
  const extraBodyHtml = normalize(extraHtml) ? `<div style="margin-top:16px;">${extraHtml}</div>` : "";
  const bodyHtml = [renderDetailTable(detailRows), renderNotes(notes), extraBodyHtml].filter(Boolean).join("");
  const baseText = buildTextBody({
    recipientName,
    intro,
    details: detailRows,
    notes,
    actionLabel,
    actionUrl,
  });

  return {
    subject: normalize(subject) || "Churpay update",
    text: [baseText, ...extraTextLines].filter(Boolean).join("\n"),
    html: renderShell({
      headline,
      intro,
      statusPill,
      accent,
      bodyHtml,
      actionLabel,
      actionUrl,
      webBaseUrl,
    }),
  };
}
