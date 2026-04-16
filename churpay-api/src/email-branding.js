const BRAND = Object.freeze({
  navy: "#0f172a",
  teal: "#0f766e",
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
    <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;margin-top:16px;">
      ${safeRows
        .map(
          ([label, value]) => `
            <tr>
              <td style="padding:7px 0;color:#64748b;font-size:13px;width:38%;">${escapeHtml(label)}</td>
              <td style="padding:7px 0;color:#0f172a;font-size:13px;font-weight:600;">${escapeHtml(value)}</td>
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
    <div style="margin-top:16px;padding:12px 14px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:12px;">
      ${safeNotes.map((entry) => `<p style="margin:0 0 6px;color:#334155;font-size:13px;line-height:1.6;">${escapeHtml(entry)}</p>`).join("")}
    </div>
  `;
}

function renderShell({
  headline,
  intro,
  statusPill = "",
  accent = BRAND.navy,
  bodyHtml = "",
  actionLabel = "",
  actionUrl = "",
  webBaseUrl = "https://churpay.com",
  footerText = "ChurPay Operating System for Modern Churches",
}) {
  const base = normalizeWebBaseUrl(webBaseUrl);
  const logoUrl =
    normalize(process.env.CHURPAY_EMAIL_LOGO_URL) ||
    `${base}/assets/brand/churpay-logo-500x250.png?v=20260216f`;
  return `
<!doctype html>
<html>
  <body style="margin:0;padding:0;background:#f3f7fb;font-family:Inter,Segoe UI,Arial,sans-serif;color:#0f172a;">
    <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="padding:28px 12px;">
      <tr>
        <td align="center">
          <table role="presentation" cellpadding="0" cellspacing="0" width="640" style="max-width:640px;width:100%;background:#ffffff;border:1px solid #dbe3ee;border-radius:18px;overflow:hidden;">
            <tr>
              <td style="padding:20px 24px;background:${escapeHtml(accent)};">
                <img src="${escapeHtml(logoUrl)}" alt="Churpay" style="display:block;height:30px;width:auto;" />
              </td>
            </tr>
            <tr>
              <td style="padding:24px;">
                ${
                  normalize(statusPill)
                    ? `<div style="display:inline-block;padding:6px 12px;border-radius:999px;background:#e6f7f9;color:#0f766e;font-size:12px;font-weight:700;letter-spacing:.02em;">${escapeHtml(
                        statusPill
                      )}</div>`
                    : ""
                }
                <h2 style="margin:14px 0 8px;font-size:26px;line-height:1.2;color:#0f172a;">${escapeHtml(headline)}</h2>
                <p style="margin:0;color:#475569;font-size:14px;line-height:1.7;">${escapeHtml(intro)}</p>
                ${bodyHtml}
                ${
                  normalize(actionLabel) && normalize(actionUrl)
                    ? `<p style="margin:20px 0 0;">
                        <a href="${escapeHtml(actionUrl)}" style="display:inline-block;padding:12px 18px;background:#0f766e;color:#ffffff;text-decoration:none;border-radius:999px;font-size:13px;font-weight:700;">${escapeHtml(
                          actionLabel
                        )}</a>
                      </p>`
                    : ""
                }
              </td>
            </tr>
            <tr>
              <td style="padding:0 24px 20px;color:#64748b;font-size:12px;line-height:1.6;">
                ${escapeHtml(footerText)}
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
  subject = "ChurPay security code",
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
  accent = BRAND.navy,
  webBaseUrl = "https://churpay.com",
}) {
  const safeCode = normalize(code);
  const expiryLabel = formatEmailDateTime(expiresAt);
  const detailRows = [...normalizeRows(details)];
  if (expiryLabel) detailRows.push(["Expires", expiryLabel]);

  const bodyHtml = [
    safeCode
      ? `<div style="margin-top:16px;padding:14px 16px;border:1px solid #cfe6ea;background:#f4fbfd;border-radius:14px;">
           <p style="margin:0 0 6px;color:#0f766e;font-size:12px;font-weight:700;letter-spacing:.08em;text-transform:uppercase;">Verification code</p>
           <p style="margin:0;font-size:28px;line-height:1.1;font-weight:800;letter-spacing:4px;color:#0f172a;">${escapeHtml(safeCode)}</p>
         </div>`
      : "",
    renderDetailTable(detailRows),
    renderNotes(notes),
  ]
    .filter(Boolean)
    .join("");

  return {
    subject: normalize(subject) || "ChurPay security code",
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
  subject = "ChurPay update",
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
  accent = BRAND.navy,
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
    subject: normalize(subject) || "ChurPay update",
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
