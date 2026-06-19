const BRAND = Object.freeze({
  background: "#FFFFFF",
  wrap: "#F5F7F4",
  card: "#FFFFFF",
  elevated: "#F7F8F5",
  border: "#E4E6E1",
  text: "#111111",
  muted: "#6B716B",
  mutedStrong: "#30352F",
  teal: "#0CA896",
  tealDark: "#087F73",
  tealSoft: "#E5F5F2",
  red: "#c0392b",
  ink: "#111111",
  amber: "#b45309",
});

const EMAIL_LOGO_URL = "https://api.churpay.com/assets/brand/churpay-brandheader.png?v=20260510email4";
const EMAIL_LOGO_LIGHT_URL = "https://api.churpay.com/assets/brand/churpay-brandheader-light.png?v=20260510email4";
const FONT_BODY = "\"Codec Pro\", CodecPro, -apple-system, BlinkMacSystemFont, \"Segoe UI\", Arial, sans-serif";
const FONT_DISPLAY = "\"Codec Pro\", CodecPro, -apple-system, BlinkMacSystemFont, \"Segoe UI\", Arial, sans-serif";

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

function formatExpiryLabel(value) {
  const date = new Date(String(value || ""));
  if (!Number.isFinite(date.getTime())) return "";
  const diffMs = date.getTime() - Date.now();
  if (diffMs <= 0) return "Expired";
  const minutes = Math.max(1, Math.round(diffMs / 60000));
  if (minutes < 60) return `Expires in ${minutes} minute${minutes === 1 ? "" : "s"}`;
  return `Expires ${formatEmailDateTime(value)}`;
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

function resolveAccent(accent) {
  const safeAccent = normalize(accent).toLowerCase();
  if (safeAccent === BRAND.red.toLowerCase() || safeAccent === "red" || safeAccent.includes("c0392b")) return BRAND.red;
  if (safeAccent === BRAND.ink.toLowerCase() || safeAccent === "ink" || safeAccent === "black" || safeAccent.includes("111111") || safeAccent.includes("000000")) return BRAND.ink;
  if (safeAccent === BRAND.amber.toLowerCase() || safeAccent === "amber" || safeAccent.includes("b45309")) return BRAND.amber;
  return BRAND.teal;
}

function renderLogo() {
  return `
    <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;">
      <tr>
        <td style="padding:0;text-align:center;">
          <img src="${EMAIL_LOGO_URL}" alt="Churpay" width="240" height="50" class="light-logo" style="display:block;width:240px;max-width:100%;height:auto;border:0;outline:none;text-decoration:none;margin:0 auto;" />
          <img src="${EMAIL_LOGO_LIGHT_URL}" alt="Churpay" width="240" height="50" class="dark-logo" style="display:none;width:240px;max-width:100%;height:auto;border:0;outline:none;text-decoration:none;margin:0 auto;" />
        </td>
      </tr>
    </table>
  `;
}

function renderDetailTable(rows = []) {
  const safeRows = normalizeRows(rows);
  if (!safeRows.length) return "";
  return `
    <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;font-family:${FONT_BODY};font-size:13px;margin:0 0 18px;">
      ${safeRows
        .map(([label, value]) => {
          const isAmount = /amount/i.test(label);
          return `
            <tr>
              <td class="email-detail-label" style="padding:7px 0;width:42%;color:${BRAND.muted};font-weight:600;${isAmount ? "font-size:15px;" : ""}">
                ${escapeHtml(label)}
              </td>
              <td class="email-detail-value" style="padding:7px 0;text-align:right;color:${isAmount ? BRAND.tealDark : BRAND.text};font-weight:${isAmount ? "800" : "700"};${isAmount ? `font-family:${FONT_DISPLAY};font-size:18px;` : ""}">
                ${escapeHtml(value)}
              </td>
            </tr>
          `;
        })
        .join("")}
    </table>
  `;
}

function renderNotes(notes = []) {
  const safeNotes = normalizeNotes(notes);
  return safeNotes
    .map(
      (entry) => `
        <p class="email-note" style="font-family:${FONT_BODY};font-size:13px;color:${BRAND.mutedStrong};line-height:1.55;margin:0 0 18px;">
          ${escapeHtml(entry)}
        </p>
      `
    )
    .join("");
}

function renderAction(actionLabel = "", actionUrl = "", accent = BRAND.teal) {
  if (!normalize(actionLabel) || !normalize(actionUrl)) return "";
  return `
    <p style="margin:0;">
      <a href="${escapeHtml(actionUrl)}" style="display:block;text-align:center;padding:12px 24px;background:${escapeHtml(
        accent
      )};color:#ffffff;font-family:${FONT_BODY};font-weight:800;font-size:14px;border-radius:999px;text-decoration:none;margin:0 auto;max-width:280px;">
        ${escapeHtml(actionLabel)}
      </a>
    </p>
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
  footerText = "Churpay",
}) {
  const safeAccent = resolveAccent(accent);
  const actionAccent = safeAccent === BRAND.red ? BRAND.red : BRAND.tealDark;
  return `
<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <meta name="color-scheme" content="light dark" />
    <meta name="supported-color-schemes" content="light dark" />
    <style>
      @font-face { font-family: "Codec Pro"; font-style: normal; font-weight: 400; src: url("https://api.churpay.com/assets/fonts/CodecPro-Regular.ttf") format("truetype"); }
      @font-face { font-family: "Codec Pro"; font-style: normal; font-weight: 800; src: url("https://api.churpay.com/assets/fonts/CodecPro-ExtraBold.ttf") format("truetype"); }
      :root { color-scheme: light dark; supported-color-schemes: light dark; }
      body, table, td, div, p, a { font-family: ${FONT_BODY}; }
      .dark-logo { display: none !important; max-height: 0 !important; overflow: hidden !important; mso-hide: all !important; }
      .light-logo { display: block !important; }
      @media screen and (max-width: 560px) {
        .email-pad { padding-left: 20px !important; padding-right: 20px !important; }
        .email-code { font-size: 34px !important; letter-spacing: 6px !important; }
      }
      @media (prefers-color-scheme: dark) {
        .email-body, .email-shell, .email-inner, .email-pad { background: #0B0D0D !important; }
        .email-heading { color: #FFFFFF !important; }
        .email-intro, .email-note, .email-footer { color: #D8DEDA !important; }
        .email-detail-label { color: #AEB8B3 !important; }
        .email-detail-value { color: #FFFFFF !important; }
        .light-logo { display: none !important; max-height: 0 !important; overflow: hidden !important; mso-hide: all !important; }
        .dark-logo { display: block !important; max-height: none !important; overflow: visible !important; }
        .email-code {
          background: #17201E !important;
          border-color: #2C3B37 !important;
          color: #FFFFFF !important;
        }
      }
      [data-ogsc] .email-body, [data-ogsc] .email-shell, [data-ogsc] .email-inner, [data-ogsc] .email-pad { background: #0B0D0D !important; }
      [data-ogsc] .email-heading { color: #FFFFFF !important; }
      [data-ogsc] .email-intro, [data-ogsc] .email-note, [data-ogsc] .email-footer { color: #D8DEDA !important; }
      [data-ogsc] .email-detail-label { color: #AEB8B3 !important; }
      [data-ogsc] .email-detail-value { color: #FFFFFF !important; }
      [data-ogsc] .light-logo { display: none !important; max-height: 0 !important; overflow: hidden !important; mso-hide: all !important; }
      [data-ogsc] .dark-logo { display: block !important; max-height: none !important; overflow: visible !important; }
      [data-ogsb] .email-body, [data-ogsb] .email-shell, [data-ogsb] .email-inner, [data-ogsb] .email-pad { background: #0B0D0D !important; }
      [data-ogsb] .email-heading { color: #FFFFFF !important; }
      [data-ogsb] .email-intro, [data-ogsb] .email-note, [data-ogsb] .email-footer { color: #D8DEDA !important; }
      [data-ogsb] .email-detail-label { color: #AEB8B3 !important; }
      [data-ogsb] .email-detail-value { color: #FFFFFF !important; }
      [data-ogsb] .light-logo { display: none !important; max-height: 0 !important; overflow: hidden !important; mso-hide: all !important; }
      [data-ogsb] .dark-logo { display: block !important; max-height: none !important; overflow: visible !important; }
      [data-ogsc] .email-code, [data-ogsb] .email-code {
        background: #17201E !important;
        border-color: #2C3B37 !important;
        color: #FFFFFF !important;
      }
      .email-body[data-ogsc], .email-body[data-ogsb] { background: #0B0D0D !important; }
      .email-body[data-ogsc] .email-shell, .email-body[data-ogsc] .email-inner, .email-body[data-ogsc] .email-pad,
      .email-body[data-ogsb] .email-shell, .email-body[data-ogsb] .email-inner, .email-body[data-ogsb] .email-pad { background: #0B0D0D !important; }
      .email-body[data-ogsc] .light-logo, .email-body[data-ogsb] .light-logo { display: none !important; max-height: 0 !important; overflow: hidden !important; mso-hide: all !important; }
      .email-body[data-ogsc] .dark-logo, .email-body[data-ogsb] .dark-logo { display: block !important; max-height: none !important; overflow: visible !important; }
    </style>
  </head>
  <body class="email-body" style="margin:0;padding:0;background:${BRAND.background};font-family:${FONT_BODY};color:${BRAND.text};">
    <table class="email-shell" role="presentation" cellpadding="0" cellspacing="0" width="100%" bgcolor="${BRAND.background}" style="border-collapse:collapse;background:${BRAND.background};">
      <tr>
        <td align="center" style="padding:30px 14px;">
          <table class="email-inner" role="presentation" cellpadding="0" cellspacing="0" width="600" bgcolor="${BRAND.background}" style="border-collapse:collapse;max-width:600px;width:100%;background:${BRAND.background};">
            <tr>
              <td class="email-pad" style="padding:32px 34px 16px;background:${BRAND.background};text-align:center;">
                ${renderLogo()}
                <div style="display:inline-block;padding:6px 12px;border-radius:999px;font-family:${FONT_BODY};font-size:10px;font-weight:800;text-transform:uppercase;letter-spacing:0.8px;background:${BRAND.tealSoft};color:${BRAND.tealDark};margin:20px 0 12px;">
                  ${escapeHtml(statusPill)}
                </div>
                <div class="email-heading" style="font-family:${FONT_DISPLAY};font-weight:800;font-size:28px;color:${BRAND.text};letter-spacing:0;line-height:1.15;margin:0 0 8px;">
                  ${escapeHtml(headline)}
                </div>
                <div class="email-intro" style="font-family:${FONT_BODY};font-size:14px;color:${BRAND.mutedStrong};line-height:1.55;margin:0 auto;max-width:430px;">
                  ${escapeHtml(intro)}
                </div>
              </td>
            </tr>
            <tr>
              <td class="email-pad" style="padding:10px 58px 0;background:${BRAND.background};">
                ${bodyHtml}
                ${renderAction(actionLabel, actionUrl, actionAccent)}
              </td>
            </tr>
            <tr>
              <td class="email-pad email-footer" style="font-family:${FONT_BODY};text-align:center;padding:18px 34px 30px;font-size:12px;line-height:1.5;color:${BRAND.muted};background:${BRAND.background};">
                ${escapeHtml(footerText)} &middot; <a href="mailto:support@churpay.com" style="color:${BRAND.tealDark};text-decoration:none;font-weight:700;">support@churpay.com</a>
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

function buildTextBody({ recipientName = "", intro = "", code = "", codeLabel = "Code", details = [], notes = [], actionLabel = "", actionUrl = "" }) {
  const lines = [];
  const safeName = normalize(recipientName);
  if (safeName) lines.push(`Hi ${safeName},`);
  if (intro) lines.push("", intro);
  if (code) lines.push("", `${normalize(codeLabel) || "Code"}:`, code);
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
  codeLabel = "Code",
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
  const safeCodeLabel = normalize(codeLabel) || "Code";
  const expiryLabel = formatExpiryLabel(expiresAt);
  const detailRows = normalizeRows(details);
  const bodyHtml = [
    safeCode
      ? `<div style="text-align:center;padding:10px 0 20px;margin:0 0 6px;">
           <div style="font-family:${FONT_BODY};font-size:11px;font-weight:800;text-transform:uppercase;letter-spacing:0.8px;color:${BRAND.muted};margin:0 0 8px;">${escapeHtml(
             safeCodeLabel
           )}</div>
           <div class="email-code" style="font-family:${FONT_DISPLAY};font-weight:800;font-size:42px;letter-spacing:10px;color:${BRAND.text};line-height:1;">${escapeHtml(
             safeCode.split("").join(" ")
           )}</div>
           ${
             expiryLabel
               ? `<div style="font-size:12px;color:${BRAND.tealDark};font-weight:700;margin-top:8px;">${escapeHtml(expiryLabel)}</div>`
               : ""
           }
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
      codeLabel: safeCodeLabel,
      details: expiryLabel ? [...detailRows, ["Expires", formatEmailDateTime(expiresAt)]] : detailRows,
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
  const extraBodyHtml = normalize(extraHtml) ? `<div style="margin:0 0 16px;">${extraHtml}</div>` : "";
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
