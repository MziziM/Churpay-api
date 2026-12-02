// Event ticket emails in the new look (founder 2026-11-11: "Yes, do the email", after tickets took the new look).
// Same words, facts and links as before; only the look changes, as in the emails-and-documents demo:
// paper around a white card, the church's initials and name on top, a Sunday objects drawing, a small
// letter-spaced line, the headline, hairline rows, the ticket with its QR, one black button.
// Built from tables with inline styles so Gmail and Outlook keep it; Figtree where the mail app allows web
// fonts, Helvetica or Arial elsewhere.
const ASSET_BASE = "https://api.churpay.com";
const ART = {
  tent: `${ASSET_BASE}/assets/brand/email/ob-tent-newlook.png?v=20261111`,
  checklist: `${ASSET_BASE}/assets/brand/email/ob-checklist-newlook.png?v=20261111`,
};
const C = { paper: "#F4F5F3", white: "#FFFFFF", ink: "#121514", muted: "#5B6360", faint: "#8A918E", line: "#E1E4E1", soft: "#F0F2F0", tealPale: "#E3F4F1", tealInk: "#067A6C" };
const SANS = "Figtree,-apple-system,'Segoe UI',Helvetica,Arial,sans-serif";
const MONO = "Figtree,-apple-system,'Segoe UI',Roboto,Arial,sans-serif"; // no IBM Plex Mono (founder 2026-11-11)

function esc(value) {
  return String(value == null ? "" : value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}
const clean = (v) => String(v == null ? "" : v).replace(/\s+/g, " ").trim();

function initials(name) {
  const words = clean(name).replace(/[^A-Za-z0-9 ]+/g, " ").trim().split(/\s+/).filter(Boolean);
  return (words.slice(0, 2).map((w) => w[0]).join("") || "C").toUpperCase();
}

const label = (text) =>
  `<p style="margin:0;font-family:${MONO};font-size:11px;letter-spacing:1px;text-transform:uppercase;color:${C.muted};">${esc(text)}</p>`;

function rows(pairs) {
  const list = (pairs || []).filter((p) => p && clean(p[1]));
  if (!list.length) return "";
  return `<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-collapse:collapse;margin:18px 0 4px;">${list
    .map(
      ([k, v]) =>
        `<tr><td style="padding:10px 0;border-top:1px solid ${C.line};font-family:${SANS};font-size:13px;color:${C.muted};width:38%;vertical-align:top;">${esc(k)}</td><td style="padding:10px 0;border-top:1px solid ${C.line};font-family:${SANS};font-size:13px;color:${C.ink};font-weight:500;vertical-align:top;">${esc(v)}</td></tr>`
    )
    .join("")}</table>`;
}

// the ticket: title and when, row and seat, venue and ticket type, status as a word, a tear line, the QR and code
function ticketCard(t) {
  if (!t) return "";
  const pair = (k, v, align = "left") =>
    `<td valign="top" width="50%" align="${align}" style="padding:0 ${align === "left" ? "8px 0 0" : "0 0 8px"};">${label(k)}<p style="margin:4px 0 0;font-family:${SANS};font-size:16px;line-height:1.3;color:${C.ink};">${esc(v)}</p></td>`;
  const statusNeed = /CANCEL|PENDING/i.test(t.status);
  return [
    `<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin:20px 0 6px;border:1px solid ${C.line};border-radius:18px;border-collapse:separate;">`,
    `<tr><td style="padding:18px 18px 0;">`,
    `<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>`,
    t.posterUrl
      ? `<td valign="top" width="68"><img src="${esc(t.posterUrl)}" alt="" width="56" height="56" style="display:block;width:56px;height:56px;object-fit:cover;border-radius:12px;border:1px solid ${C.line};" /></td>`
      : "",
    `<td valign="top">${label("Event ticket")}<p style="margin:4px 0 0;font-family:${SANS};font-size:22px;line-height:1.2;font-weight:600;letter-spacing:-0.3px;color:${C.ink};">${esc(t.title)}</p><p style="margin:4px 0 0;font-family:${SANS};font-size:13px;color:${C.muted};">${esc(t.starts)}</p></td>`,
    `</tr></table></td></tr>`,
    `<tr><td style="padding:16px 18px 0;"><table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>${pair("Row", t.row)}${pair("Seat", t.seat, "right")}</tr></table></td></tr>`,
    `<tr><td style="padding:14px 18px 0;"><table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>${pair("Location", t.venue)}${pair("Ticket type", t.type, "right")}</tr></table></td></tr>`,
    `<tr><td style="padding:14px 18px 0;"><p style="margin:0;font-family:${SANS};font-size:13px;color:${C.muted};">Status <span style="color:${statusNeed ? C.ink : C.muted};font-weight:${statusNeed ? 600 : 500};">${esc(t.statusWord)}</span>${t.holder ? ` &nbsp;·&nbsp; Holder <span style="color:${C.ink};font-weight:500;">${esc(t.holder)}</span>` : ""}</p>${
      t.checkedInAt ? `<p style="margin:4px 0 0;font-family:${SANS};font-size:13px;color:${C.muted};">Checked in <span style="color:${C.ink};font-weight:500;">${esc(t.checkedInAt)}</span></p>` : ""
    }</td></tr>`,
    `<tr><td style="padding:18px 0 0;"><div style="border-top:1.5px dashed ${C.line};height:1px;line-height:1px;font-size:1px;">&nbsp;</div></td></tr>`,
    t.qrImageUrl
      ? `<tr><td align="center" style="padding:18px 18px 6px;"><img src="${esc(t.qrImageUrl)}" alt="Event ticket QR code" width="200" height="200" style="display:block;margin:0 auto;border:0;" /></td></tr>`
      : "",
    t.code
      ? `<tr><td align="center" style="padding:2px 18px 16px;"><p style="margin:0;font-family:${MONO};font-size:16px;letter-spacing:2px;color:${C.ink};">${esc(t.code)}</p></td></tr>`
      : "",
    `</table>`,
  ].join("");
}

function shell({ churchName, kind, headline, intro, art, body, buttonLabel, buttonUrl, footLink }) {
  const button =
    buttonLabel && buttonUrl
      ? `<table role="presentation" cellpadding="0" cellspacing="0" style="margin:20px 0 4px;"><tr><td style="border-radius:999px;background:${C.ink};"><a href="${esc(buttonUrl)}" style="display:inline-block;padding:13px 24px;font-family:${SANS};font-size:14px;font-weight:600;color:${C.white};text-decoration:none;border-radius:999px;">${esc(buttonLabel)}</a></td></tr></table>`
      : "";
  return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="color-scheme" content="light only"><meta name="supported-color-schemes" content="light">
<link href="https://fonts.googleapis.com/css2?family=Figtree:wght@400;500;600&display=swap" rel="stylesheet"><title>${esc(headline)}</title></head>
<body style="margin:0;padding:0;background:${C.paper};">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:${C.paper};"><tr><td align="center" style="padding:28px 12px 36px;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="max-width:760px;">
<tr><td style="padding:0 6px 14px;"><table role="presentation" cellpadding="0" cellspacing="0"><tr>
<td width="30" height="30" align="center" valign="middle" style="width:30px;height:30px;border-radius:15px;background:${C.tealPale};font-family:${MONO};font-size:11px;color:${C.tealInk};">${esc(initials(churchName))}</td>
<td style="padding-left:10px;font-family:${SANS};font-size:14px;font-weight:500;color:${C.ink};">${esc(churchName)}</td></tr></table></td></tr>
<tr><td style="background:${C.white};border-radius:20px;padding:26px 24px 24px;">
${art ? `<img src="${esc(art)}" alt="" width="64" height="64" style="display:block;width:64px;height:64px;margin:0 0 14px;border:0;" />` : ""}
${label(kind)}
<h1 style="margin:6px 0 0;font-family:${SANS};font-size:24px;line-height:1.2;font-weight:600;letter-spacing:-0.4px;color:${C.ink};">${esc(headline)}</h1>
${intro ? `<p style="margin:8px 0 0;font-family:${SANS};font-size:15px;line-height:1.5;color:${C.ink};">${esc(intro)}</p>` : ""}
${body}
${button}
</td></tr>
<tr><td align="center" style="padding:16px 6px 0;font-family:${SANS};font-size:12px;color:${C.faint};">${esc(churchName)} · sent with Churpay${footLink ? ` · <a href="${esc(footLink.url)}" style="color:${C.tealInk};text-decoration:none;">${esc(footLink.label)}</a>` : ""}</td></tr>
</table></td></tr></table></body></html>`;
}

/**
 * kind: "confirm" | "checkin". Everything the old email said is kept: subject, headline, intro, status word,
 * the detail rows, the note, and the ticket with its own button. The plain "Open ChurPay" link that used to sit
 * under the card is gone (founder 2026-12-02: it only opened the website).
 */
export function buildEventTicketEmail({
  kind = "confirm",
  churchName = "",
  subject,
  recipientName = "",
  headline,
  intro,
  statusPill,
  details = [],
  notes = [],
  ticket = null,
  textLines = [],
  appUrl = "https://churpay.com",
}) {
  const greet = clean(recipientName) && clean(recipientName) !== "there" ? `Hi ${clean(recipientName)}, ` : "";
  const introLine = `${greet}${greet ? clean(intro).charAt(0).toLowerCase() + clean(intro).slice(1) : clean(intro)}`;
  const notesHtml = (notes || [])
    .map(clean)
    .filter(Boolean)
    .map((n) => `<p style="margin:14px 0 0;padding:12px 14px;background:${C.soft};border-radius:12px;font-family:${SANS};font-size:13px;line-height:1.5;color:${C.muted};">${esc(n)}</p>`)
    .join("");
  const html = shell({
    churchName: clean(churchName) || "Your church",
    kind: clean(statusPill) || "Ticket",
    headline,
    intro: introLine,
    art: kind === "checkin" ? ART.checklist : ART.tent,
    body: rows(details) + ticketCard(ticket) + notesHtml,
    // the ticket's own button only: a plain "Open ChurPay" button or footer link only opened the website (founder
    // 2026-12-02: "remove open button all of them as it is misleading")
    buttonLabel: ticket?.webTicketUrl ? "Open web ticket" : "",
    buttonUrl: ticket?.webTicketUrl || "",
    footLink: null,
  });
  const text = [
    clean(recipientName) ? `Hi ${clean(recipientName)},` : "",
    clean(intro),
    ...(details || []).filter((d) => d && clean(d[1])).map(([k, v]) => `${k}: ${v}`),
    ...(notes || []).map(clean).filter(Boolean),
    ...(textLines || []),
  ]
    .filter(Boolean)
    .join("\n");
  return { subject, html, text };
}
