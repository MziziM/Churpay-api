const BRAND = Object.freeze({
  // new look (emails and documents demo 4M92D8877bLHY6hR7mrBEQ, founder 2026-11-11): paper, a white card with a
  // hairline, ink for the one button, teal only for links; names kept so every caller still works
  background: "#F4F5F3",
  wrap: "#F4F5F3",
  card: "#FFFFFF",
  elevated: "#F4F5F3",
  border: "#E1E4E1",
  text: "#121514",
  muted: "#5B6360",
  mutedStrong: "#5B6360",
  faint: "#666E6B",
  teal: "#09A895",
  tealDark: "#067A6C",
  tealSoft: "#E3F4F1",
  action: "#121514",
  onAction: "#FFFFFF",
  artPale: "#F0F2F0",
  artPale2: "#F4F5F3",
  artDark: "#121514",
  ok: "#067A6C",
  red: "#B3261E",
  redSoft: "#FBE9E7",
  ink: "#121514",
  amber: "#121514",
  amberSoft: "#F4F5F3",
});

const ASSET_BASE = "https://api.churpay.com";
const EMAIL_LOGO_LIGHT_URL = `${ASSET_BASE}/assets/brand/churpay-wordmark-light.png?v=20260912sunset1`;
// The wordmark on its own white pill (as on the app's welcome picture). Mail apps that force their own dark mode (the new
// Outlook for Mac) darken the email but never an image, so the dark "churpay" letters stay readable; on the white card
// the pill disappears.
const EMAIL_LOGO_PILL_URL = `${ASSET_BASE}/assets/brand/churpay-wordmark-email.png?v=20260929pill`;
const EMAIL_STORE_APPLE_URL = `${ASSET_BASE}/assets/brand/store-app-store.png?v=20261117b`;
const EMAIL_STORE_PLAY_URL = `${ASSET_BASE}/assets/brand/store-google-play.png?v=20261117b`;
// Huawei AppGallery (approved 2026-11-17): the same badge shape, for phones with no Google Play
const EMAIL_STORE_HUAWEI_URL = `${ASSET_BASE}/assets/brand/store-appgallery.png?v=20261117b`;
const EMAIL_ILLUSTRATIONS = Object.freeze({
  church: `${ASSET_BASE}/assets/brand/email/nl-church.png?v=20261111`,
  coins: `${ASSET_BASE}/assets/brand/email/nl-coins.png?v=20261111`,
  cert: `${ASSET_BASE}/assets/brand/email/nl-cert.png?v=20261111`,
  people: `${ASSET_BASE}/assets/brand/email/nl-people.png?v=20261111`,
  cal: `${ASSET_BASE}/assets/brand/email/nl-cal.png?v=20261111`,
  gift: `${ASSET_BASE}/assets/brand/email/nl-gift.png?v=20261111`,
  usher: `${ASSET_BASE}/assets/brand/email/nl-greeter.png?v=20261111`,
  heart: `${ASSET_BASE}/assets/brand/email/nl-heart.png?v=20261111`,
  bank: `${ASSET_BASE}/assets/brand/email/nl-bank.png?v=20261111`,
  bell: `${ASSET_BASE}/assets/brand/email/nl-bell.png?v=20261111`,
});
// single quotes: this goes inside style="..." attributes, where a double quote ends the attribute and drops every
// style after the font (headings, buttons and colours in every email lost their styling)
const FONT_BODY = "Figtree, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Arial, sans-serif";
const FONT_DISPLAY = FONT_BODY;
const FONT_MONO = FONT_BODY; // small labels in Figtree caps (founder 2026-11-11: no IBM Plex Mono)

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

/** Accents map to the lock's status colours: teal (ok), art-dark (warning), red (failed), ink (neutral). */
function resolveAccent(accent) {
  const safeAccent = normalize(accent).toLowerCase();
  if (safeAccent === BRAND.red.toLowerCase() || safeAccent === "red" || safeAccent.includes("c0392b") || safeAccent.includes("d85a30")) return BRAND.red;
  if (safeAccent === BRAND.ink.toLowerCase() || safeAccent === "ink" || safeAccent === "black" || safeAccent.includes("111111") || safeAccent.includes("000000") || safeAccent.includes("141b22")) return BRAND.ink;
  if (safeAccent === BRAND.amber.toLowerCase() || safeAccent === "amber" || safeAccent.includes("b45309") || safeAccent.includes("c78312")) return BRAND.amber;
  return BRAND.teal;
}

/** Which illustration sits beside the headline. Callers may pass `illustration`; otherwise it is read from the accent and copy. */
function resolveIllustration(illustration, { headline = "", statusPill = "", code = "" } = {}) {
  const key = normalize(illustration).toLowerCase();
  if (EMAIL_ILLUSTRATIONS[key]) return EMAIL_ILLUSTRATIONS[key];
  if (code) return EMAIL_ILLUSTRATIONS.cert;
  const text = `${headline} ${statusPill}`.toLowerCase();
  if (/thank|gift|giving|donation|receipt/.test(text)) return EMAIL_ILLUSTRATIONS.heart;
  if (/payout|bank/.test(text)) return EMAIL_ILLUSTRATIONS.bank;
  if (/paused|reminder|still open|attention|failed|overdue/.test(text)) return EMAIL_ILLUSTRATIONS.bell;
  if (/payment|paid|cash|subscription|invoice|amount/.test(text)) return EMAIL_ILLUSTRATIONS.coins;
  if (/certificate|18a|verify|verification|password|code|security|reset/.test(text)) return EMAIL_ILLUSTRATIONS.cert;
  if (/ticket|event|register|registration|camp|check-in/.test(text)) return EMAIL_ILLUSTRATIONS.cal;
  if (/welcome|member|volunteer|team|onboard|demo|application/.test(text)) return EMAIL_ILLUSTRATIONS.people;
  return EMAIL_ILLUSTRATIONS.church;
}

function statusWordColor(accent) {
  if (accent === BRAND.red) return { color: BRAND.red, bg: "transparent" };
  return { color: BRAND.muted, bg: "transparent" };
}

function renderLogo() {
  return `
    <img src="${EMAIL_LOGO_PILL_URL}" alt="Churpay" width="157" height="44" style="display:block;width:157px;height:44px;border:0;outline:none;text-decoration:none;margin-left:-10px;" />
  `;
}

function renderDetailTable(rows = []) {
  const safeRows = normalizeRows(rows);
  if (!safeRows.length) return "";
  return `
    <table role="presentation" cellpadding="0" cellspacing="0" width="100%" class="email-rows" style="border-collapse:collapse;font-family:${FONT_BODY};margin:4px 0 18px;">
      ${safeRows
        .map(([label, value]) => `
            <tr>
              <td class="email-detail-label" style="padding:11px 12px 11px 0;border-top:1px solid ${BRAND.border};color:${BRAND.muted};font-size:14px;width:38%;vertical-align:top;">
                ${escapeHtml(label)}
              </td>
              <td class="email-detail-value" style="padding:11px 0;border-top:1px solid ${BRAND.border};color:${BRAND.text};font-weight:500;font-size:14px;font-variant-numeric:tabular-nums;">
                ${escapeHtml(value)}
              </td>
            </tr>`)
        .join("")}
    </table>
  `;
}

function renderNotes(notes = []) {
  const safeNotes = normalizeNotes(notes);
  return safeNotes
    .map(
      (entry) => `
        <p class="email-note" style="font-family:${FONT_BODY};font-size:14px;color:${BRAND.muted};line-height:1.55;margin:0 0 10px;">
          ${escapeHtml(entry)}
        </p>
      `
    )
    .join("");
}

function renderAction(actionLabel = "", actionUrl = "", accent = BRAND.action) {
  if (!normalize(actionLabel) || !normalize(actionUrl)) return "";
  const bg = accent === BRAND.red ? BRAND.red : BRAND.action;
  return `
    <table role="presentation" cellpadding="0" cellspacing="0" border="0" style="border-collapse:collapse;margin:14px 0 4px;">
      <tr>
        <td bgcolor="${bg}" style="border-radius:999px;background:${bg};">
          <a href="${escapeHtml(actionUrl)}" class="email-action" style="display:inline-block;padding:14px 26px;background:${bg};color:${BRAND.onAction};font-family:${FONT_BODY};font-weight:600;font-size:15px;border-radius:999px;text-decoration:none;">${escapeHtml(actionLabel)}</a>
        </td>
      </tr>
    </table>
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
  illustration = "",
  code = "",
  wide = false,
}) {
  // every email is the wide 760 card (founder 2026-11-17: "make all the emails wide"); it was 560 for all but the
  // owner's reports. On a phone the card is the screen's width as before.
  void wide;
  const shellWidth = 760;
  const safeAccent = resolveAccent(accent);
  const word = statusWordColor(safeAccent);
  const illo = resolveIllustration(illustration, { headline, statusPill, code });
  const pill = normalize(statusPill);
  return `
<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <meta name="color-scheme" content="light dark" />
    <meta name="supported-color-schemes" content="light dark" />
    <style>
      @font-face { font-family: "Figtree"; font-style: normal; font-weight: 300 800; src: url("${ASSET_BASE}/assets/fonts/Figtree-Variable.woff2") format("woff2"); }
      :root { color-scheme: light dark; supported-color-schemes: light dark; }
      body, table, td, div, p, a { font-family: ${FONT_BODY}; }
      .dark-logo { display: none !important; max-height: 0 !important; overflow: hidden !important; mso-hide: all !important; }
      .light-logo { display: block !important; }
      @media screen and (max-width: 560px) {
        .email-pad { padding-left: 20px !important; padding-right: 20px !important; }
        .email-code { font-size: 32px !important; letter-spacing: 6px !important; }
        .email-illo { width: 56px !important; height: 52px !important; }
      }
      @media screen and (max-width: 620px) {
        .email-tile { display: inline-block !important; width: 50% !important; box-sizing: border-box !important; }
        .email-tile-gap { display: none !important; }
      }
      @media (prefers-color-scheme: dark) {
        .email-body, .email-shell { background: #121514 !important; }
        .email-inner, .email-pad { background: #1D211F !important; border-color: #2B302E !important; }
        .email-heading, .email-detail-value { color: #F2F4F5 !important; }
        .email-intro, .email-note, .email-footer, .email-detail-label { color: #A7AEB5 !important; }
        .email-rows { background: transparent !important; }
        .email-rows td { border-color: #262A30 !important; }
        .email-panel { background: #121514 !important; }
        .email-track { background: #2B302E !important; }
        .email-code { color: #F2F4F5 !important; }
        .email-action { background: #E8ECEF !important; color: #111827 !important; }
        .light-logo { display: none !important; max-height: 0 !important; overflow: hidden !important; mso-hide: all !important; }
        .dark-logo { display: block !important; max-height: none !important; overflow: visible !important; }
      }
      [data-ogsc] .email-body, [data-ogsc] .email-shell, [data-ogsb] .email-body, [data-ogsb] .email-shell { background: #0B0C0E !important; }
      [data-ogsc] .email-inner, [data-ogsc] .email-pad, [data-ogsb] .email-inner, [data-ogsb] .email-pad { background: #141518 !important; }
      [data-ogsc] .email-heading, [data-ogsc] .email-detail-value, [data-ogsb] .email-heading, [data-ogsb] .email-detail-value { color: #F2F4F5 !important; }
      [data-ogsc] .email-intro, [data-ogsc] .email-note, [data-ogsc] .email-footer, [data-ogsc] .email-detail-label,
      [data-ogsb] .email-intro, [data-ogsb] .email-note, [data-ogsb] .email-footer, [data-ogsb] .email-detail-label { color: #A7AEB5 !important; }
      [data-ogsc] .email-rows, [data-ogsb] .email-rows { background: #1A1B1F !important; }
      [data-ogsc] .email-panel, [data-ogsb] .email-panel { background: #2A2320 !important; }
      [data-ogsc] .email-track, [data-ogsb] .email-track { background: #2B302E !important; }
      [data-ogsc] .email-action, [data-ogsb] .email-action { background: #E8ECEF !important; color: #111827 !important; }
      [data-ogsc] .light-logo, [data-ogsb] .light-logo { display: none !important; max-height: 0 !important; overflow: hidden !important; mso-hide: all !important; }
      [data-ogsc] .dark-logo, [data-ogsb] .dark-logo { display: block !important; max-height: none !important; overflow: visible !important; }
    </style>
  </head>
  <body class="email-body" style="margin:0;padding:0;background:${BRAND.background};font-family:${FONT_BODY};color:${BRAND.text};">
    <table class="email-shell" role="presentation" cellpadding="0" cellspacing="0" width="100%" bgcolor="${BRAND.background}" style="border-collapse:collapse;background:${BRAND.background};">
      <tr>
        <td align="center" style="padding:28px 14px 36px;">
          <table role="presentation" cellpadding="0" cellspacing="0" width="${shellWidth}" style="border-collapse:collapse;max-width:${shellWidth}px;width:100%;">
            <tr><td style="padding:0 4px 14px;">${renderLogo()}</td></tr>
          </table>
          <table class="email-inner" role="presentation" cellpadding="0" cellspacing="0" width="${shellWidth}" bgcolor="${BRAND.card}" style="border-collapse:separate;border-spacing:0;max-width:${shellWidth}px;width:100%;background:${BRAND.card};border:1px solid ${BRAND.border};border-radius:22px;">
            <tr>
              <td class="email-pad" style="padding:34px 34px 6px;background:${BRAND.card};border-radius:22px 22px 0 0;">
                <img class="email-illo" src="${illo}" alt="" width="64" height="64" style="display:block;width:64px;height:64px;border:0;margin:0 0 14px;" />
                ${pill ? `<div style="font-family:${FONT_MONO};font-size:12px;letter-spacing:0.08em;text-transform:uppercase;color:${word.color};margin:0 0 8px;">${escapeHtml(pill)}</div>` : ""}
                <div class="email-heading" style="font-family:${FONT_DISPLAY};font-weight:600;font-size:26px;color:${BRAND.text};letter-spacing:-0.02em;line-height:1.15;margin:0 0 10px;">
                  ${escapeHtml(headline)}
                </div>
                <div class="email-intro" style="font-family:${FONT_BODY};font-size:16px;color:${BRAND.text};line-height:1.55;margin:0;">
                  ${escapeHtml(intro)}
                </div>
              </td>
            </tr>
            <tr>
              <td class="email-pad" style="padding:16px 34px 32px;background:${BRAND.card};border-radius:0 0 22px 22px;">
                ${bodyHtml}
                ${renderAction(actionLabel, actionUrl, safeAccent)}
              </td>
            </tr>
          </table>
          <table role="presentation" cellpadding="0" cellspacing="0" width="${shellWidth}" style="border-collapse:collapse;max-width:${shellWidth}px;width:100%;">
            <tr>
              <td class="email-footer" style="font-family:${FONT_BODY};padding:14px 8px 0;font-size:12.5px;line-height:1.5;color:${BRAND.muted};">
                ${escapeHtml(footerText)} &middot; <a href="mailto:support@churpay.com" style="color:${BRAND.tealDark};text-decoration:none;font-weight:500;">support@churpay.com</a>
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
  illustration = "",
}) {
  const safeCode = normalize(code);
  const safeCodeLabel = normalize(codeLabel) || "Code";
  const expiryLabel = formatExpiryLabel(expiresAt);
  const detailRows = normalizeRows(details);
  const bodyHtml = [
    safeCode
      ? `<div class="email-panel" style="text-align:center;padding:22px 12px;margin:6px 0 16px;background:${BRAND.artPale2};border-radius:16px;">
           <div style="font-family:${FONT_MONO};font-size:12px;letter-spacing:0.08em;text-transform:uppercase;color:${BRAND.muted};margin:0 0 8px;">${escapeHtml(safeCodeLabel)}</div>
           <div class="email-code" style="font-family:${FONT_DISPLAY};font-weight:500;font-size:40px;letter-spacing:8px;color:${BRAND.text};line-height:1;font-variant-numeric:tabular-nums;">${escapeHtml(
             safeCode.split("").join(" ")
           )}</div>
           ${
             expiryLabel
               ? `<div style="font-size:12px;color:${BRAND.artDark};font-weight:500;margin-top:8px;">${escapeHtml(expiryLabel)}</div>`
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
      illustration,
      code: safeCode,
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
  // true puts extraHtml straight under the intro, above the details (the rep's sign-up figures, 2026-11-21)
  extraHtmlFirst = false,
  actionLabel = "",
  actionUrl = "",
  accent = BRAND.teal,
  webBaseUrl = "https://churpay.com",
  illustration = "",
  wide = false,
}) {
  const detailRows = normalizeRows(details);
  const extraTextLines = (Array.isArray(extraText) ? extraText : [extraText]).map((entry) => normalize(entry)).filter(Boolean);
  const extraBodyHtml = normalize(extraHtml) ? `<div style="margin:0 0 16px;">${extraHtml}</div>` : "";
  const bodyHtml = (extraHtmlFirst ? [extraBodyHtml, renderDetailTable(detailRows), renderNotes(notes)] : [renderDetailTable(detailRows), renderNotes(notes), extraBodyHtml]).filter(Boolean).join("");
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
      illustration,
      wide,
    }),
  };
}

/*
 * The rating ask to a church's pastor and admins, built like a good retail survey email: a personal figure first,
 * one big question, one picture, a warm line with their name, one sentence, five stars they can tap and one button.
 * Tapping a star opens the rating page with that star already chosen (?r=1..5).
 */
export function buildRatingAskEmail({ churchName = "your church", firstName = "", givenLabel = "", url = "", role = "" }) {
  const church = escapeHtml(churchName);
  const name = escapeHtml(normalize(firstName));
  const link = (r) => escapeHtml(r ? `${url}${url.includes("?") ? "&" : "?"}r=${r}` : url);
  const card = `${ASSET_BASE}/assets/brand/email/rating-card.png?v=20260929a`;
  const stars = [1, 2, 3, 4, 5]
    .map((r) => `<a href="${link(r)}" style="display:inline-block;text-decoration:none;font-size:34px;line-height:40px;color:#E0A93B;padding:0 3px;" title="${r} of 5">&#9733;</a>`)
    .join("");
  const figure = normalize(givenLabel)
    ? `<td align="right" style="padding:0;vertical-align:middle;font-family:${FONT_BODY};color:#FFFFFF;">
         <div style="font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:#9FDED4;font-weight:600;">Given through Churpay</div>
         <div style="font-size:26px;font-weight:700;letter-spacing:-.02em;line-height:1.15;">${escapeHtml(givenLabel)}</div>
         <div style="font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:#9FDED4;font-weight:600;">since joining</div>
       </td>`
    : "";
  const html = `<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <meta name="color-scheme" content="light" />
    <style>
      @font-face { font-family: "Figtree"; font-style: normal; font-weight: 300 800; src: url("${ASSET_BASE}/assets/fonts/Figtree-Variable.woff2") format("woff2"); }
      body, table, td, div, p, a { font-family: ${FONT_BODY}; }
      @media screen and (max-width: 560px) {
        .pad { padding-left: 20px !important; padding-right: 20px !important; }
        .big { font-size: 34px !important; }
        .fig div:nth-child(2) { font-size: 22px !important; }
      }
    </style>
  </head>
  <body style="margin:0;padding:0;background:${BRAND.background};">
    <div style="display:none;max-height:0;overflow:hidden;">One minute: tell us how Churpay is working for ${church} and where we can improve.</div>
    <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;background:${BRAND.background};">
      <tr><td align="center" style="padding:24px 12px;">
        <table role="presentation" cellpadding="0" cellspacing="0" width="760" style="border-collapse:separate;max-width:760px;width:100%;background:${BRAND.card};border-radius:22px;overflow:hidden;">
          <tr><td class="pad" style="background:${BRAND.action};padding:22px 28px;">
            <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;"><tr>
              <td style="padding:0;vertical-align:middle;"><img src="${EMAIL_LOGO_LIGHT_URL}" alt="Churpay" width="150" style="display:block;width:150px;height:auto;border:0;" /></td>
              ${figure.replace('<td align="right"', '<td class="fig" align="right"')}
            </tr></table>
          </td></tr>
          <tr><td class="pad" align="center" style="padding:34px 28px 4px;">
            <div class="big" style="font-family:${FONT_DISPLAY};font-size:42px;font-weight:700;line-height:1.05;letter-spacing:-.03em;color:${BRAND.text};">How are<br />we doing?</div>
            <div style="font-size:15px;color:${BRAND.muted};margin-top:10px;">For ${church}</div>
          </td></tr>
          <tr><td align="center" style="padding:10px 28px 0;">
            <img src="${card}" alt="" width="320" style="display:block;width:320px;max-width:100%;height:auto;border:0;" />
          </td></tr>
          <tr><td class="pad" align="center" style="padding:14px 36px 0;font-family:${FONT_BODY};">
            <div style="font-size:17px;color:${BRAND.text};font-weight:500;">Your feedback means the world to us${name ? `, <span style="color:${BRAND.tealDark};">${name}</span>` : ""}.</div>
            <div style="font-size:14.5px;line-height:1.55;color:${BRAND.mutedStrong};margin-top:10px;">Excellence matters to us. Tell us how Churpay is working for ${church} and where we can improve. It takes about a minute, and only the Churpay team reads it.</div>
          </td></tr>
          <tr><td align="center" style="padding:20px 28px 0;">
            <div style="font-size:12px;letter-spacing:.06em;text-transform:uppercase;color:${BRAND.muted};font-weight:600;margin-bottom:4px;">Tap a star to start</div>
            <div style="white-space:nowrap;">${stars}</div>
          </td></tr>
          <tr><td align="center" style="padding:18px 28px 30px;">
            <a href="${link(0)}" style="display:inline-block;background:${BRAND.action};color:#FFFFFF;font-family:${FONT_BODY};font-size:16px;font-weight:600;text-decoration:none;padding:15px 34px;border-radius:999px;">Rate Churpay</a>
          </td></tr>
          <tr><td class="pad" style="background:${BRAND.tealSoft};padding:22px 28px;font-family:${FONT_BODY};">
            <table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;"><tr>
              <td style="padding:0 12px 0 0;vertical-align:top;font-size:13px;line-height:1.7;color:${BRAND.text};">
                <b style="font-weight:600;">Get the Churpay app</b><br />
                <!-- the website's own store badges (churpay-site AppLinks), as pictures because email cannot draw SVG -->
                <a href="https://apps.apple.com/app/id6759453825" style="display:inline-block;margin:6px 6px 0 0;text-decoration:none;"><img src="${EMAIL_STORE_APPLE_URL}" alt="Download on the App Store" width="119" height="40" style="display:block;width:119px;height:40px;border:0;" /></a><a href="https://play.google.com/store/apps/details?id=com.churgroup.churpaydemo" style="display:inline-block;margin:6px 0 0 0;text-decoration:none;"><img src="${EMAIL_STORE_PLAY_URL}" alt="Get it on Google Play" width="118" height="40" style="display:block;width:118px;height:40px;border:0;" /></a><a href="https://appgallery.huawei.com/app/C119698985" style="display:inline-block;margin:6px 0 0 6px;text-decoration:none;"><img src="${EMAIL_STORE_HUAWEI_URL}" alt="Explore it on AppGallery" width="118" height="40" style="display:block;width:118px;height:40px;border:0;" /></a>
              </td>
              <td style="padding:0;vertical-align:top;font-size:13px;line-height:1.7;color:${BRAND.text};">
                <b style="font-weight:600;">Need help?</b><br />
                <a href="mailto:support@churpay.com" style="color:${BRAND.tealDark};text-decoration:none;font-weight:500;">support@churpay.com</a><br />
                <a href="https://churpay.com" style="color:${BRAND.tealDark};text-decoration:none;font-weight:500;">churpay.com</a>
              </td>
            </tr></table>
          </td></tr>
          <tr><td class="pad" style="padding:14px 28px 20px;font-family:${FONT_BODY};font-size:11.5px;line-height:1.5;color:${BRAND.faint};">
            You are getting this because you are ${role ? `${escapeHtml(role)} ` : "on the team "}at ${church} on Churpay. We ask at most every three months. &copy; Churpay (Pty) Ltd.
          </td></tr>
        </table>
      </td></tr>
    </table>
  </body>
</html>`;
  const text = [
    `Your feedback means the world to us${normalize(firstName) ? `, ${normalize(firstName)}` : ""}.`,
    "",
    `How are we doing for ${churchName}? Tell us how Churpay is working for you and where we can improve. It takes about a minute, and only the Churpay team reads it.`,
    "",
    normalize(givenLabel) ? `Given through Churpay since joining: ${normalize(givenLabel)}` : "",
    `Rate Churpay: ${url}`,
    "",
    "Need help? support@churpay.com",
  ].filter((l, i, a) => l !== "" || a[i - 1] !== "").join("\n");
  return { subject: `How are we doing for ${churchName}?`, html, text };
}
