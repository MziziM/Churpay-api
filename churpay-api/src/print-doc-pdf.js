// Printed PDFs in the new look (founder 2026-11-11: "reports and payslips tickets take this ui/ux").
// The same page as public/assets/print-doc.css and the emails-and-documents demo: Figtree, ink on white,
// hairlines, small letter-spaced labels, one big number, a soft note box, "Made with Churpay" at the foot.
// Small labels are Figtree Medium caps, as on the portals (founder 2026-11-11: no IBM Plex Mono).
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FONT_DIR = path.resolve(__dirname, "../public/assets/fonts");
const FONT_FILES = {
  R: path.join(FONT_DIR, "Figtree-Regular.ttf"),
  M: path.join(FONT_DIR, "Figtree-Medium.ttf"),
};
const HAS_FIGTREE = fs.existsSync(FONT_FILES.R) && fs.existsSync(FONT_FILES.M);

export const DOC = {
  ink: "#121514",
  muted: "#5B6360",
  faint: "#8A918E",
  line: "#E1E4E1",
  soft: "#F0F2F0",
  teal: "#09A895",
  tealInk: "#067A6C",
  tealPale: "#E3F4F1",
  margin: 40,
};

// the two faces every document uses; registered once per document
export function docFonts(doc) {
  if (!doc._docFonts) {
    if (HAS_FIGTREE) {
      doc.registerFont("DocR", FONT_FILES.R);
      doc.registerFont("DocM", FONT_FILES.M);
      doc._docFonts = { R: "DocR", M: "DocM", X: "DocM" };
    } else {
      doc._docFonts = { R: "Helvetica", M: "Helvetica-Bold", X: "Helvetica" };
    }
  }
  return doc._docFonts;
}

// R14 384,50: a space between thousands, a comma before the cents (as South Africans write money)
export function docMoney(value) {
  const n = Number(value || 0);
  const safe = Number.isFinite(n) ? n : 0;
  const neg = safe < 0;
  const [whole, cents] = Math.abs(safe).toFixed(2).split(".");
  return `${neg ? "-" : ""}R${whole.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${cents}`;
}

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
// 10 Mar 2026 (dates come in as ISO strings or Date objects; the calendar day in Johannesburg)
export function docDay(value) {
  if (!value) return "-";
  let iso = "";
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) return "-";
    iso = value.toLocaleDateString("en-CA", { timeZone: "Africa/Johannesburg" });
  } else {
    const s = String(value).trim();
    if (/^\d{4}-\d{2}-\d{2}$/.test(s)) iso = s;
    else {
      const d = new Date(s);
      if (Number.isNaN(d.getTime())) return s;
      iso = d.toLocaleDateString("en-CA", { timeZone: "Africa/Johannesburg" });
    }
  }
  const [y, m, d] = iso.split("-").map(Number);
  return `${d} ${MONTHS[m - 1]} ${y}`;
}

export function docText(value, fallback = "-") {
  const text = String(value == null ? "" : value).replace(/\s+/g, " ").trim();
  return text || fallback;
}

export function initialsOf(name) {
  const words = String(name || "").replace(/[^A-Za-z0-9 ]+/g, " ").trim().split(/\s+/).filter(Boolean);
  return (words.slice(0, 2).map((w) => w[0]).join("") || "C").toUpperCase();
}

// Churpay's mark: three rounded teal bars
// Churpay's real mark (public/assets/brand/churpay-mark.png, from the founder's Canva master), never a drawn copy
// (founder 2026-11-18: "fix our logo to be the real one"). The file has clear space round the mark, so it is drawn a
// little larger than the box to sit where the mark is expected.
const MARK_FILE = path.resolve(__dirname, "../public/assets/brand/churpay-mark.png");
const HAS_MARK = fs.existsSync(MARK_FILE);
export function drawChurpayMark(doc, x, y, size = 12) {
  if (!HAS_MARK) return;
  const s = size * 1.3;
  try { doc.image(MARK_FILE, x - (s - size) / 2, y - (s - size) / 2, { width: s, height: s }); } catch { /* a document never fails on its mark */ }
}

// head: who it is from (the church's logo or initials, or Churpay's mark, name, a line under it) on the left; what it is, the big
// title and a small line on the right; an ink rule under both
export function drawDocHead(doc, { org, orgSub, kind, title, meta, churpay = false, logo = null } = {}) {
  const F = docFonts(doc);
  const m = doc.page.margins.left;
  const w = doc.page.width - doc.page.margins.left - doc.page.margins.right;
  const top = doc.page.margins.top;
  const rightW = 210;
  const leftW = w - rightW - 16;
  // the church's own logo when it has one (founder 2026-11-18: "churches use their logos on documents"), else its initials
  let drewLogo = false;
  if (!churpay && logo) { try { doc.image(logo, m, top, { fit: [28, 28], align: "center", valign: "center" }); drewLogo = true; } catch { drewLogo = false; } }
  if (churpay) drawChurpayMark(doc, m, top + 2, 26);
  else if (!drewLogo) {
    doc.save().circle(m + 13, top + 13, 13).fill(DOC.tealPale).restore();
    doc.font(F.M).fontSize(8.5).fillColor(DOC.tealInk).text(initialsOf(org), m, top + 9, { width: 26, align: "center", lineBreak: false });
  }
  doc.font(F.M).fontSize(10.5).fillColor(DOC.ink).text(docText(org, "Church"), m + 36, top + 2, { width: leftW - 36 });
  let leftY = doc.y;
  if (orgSub) {
    doc.font(F.R).fontSize(7.8).fillColor(DOC.muted).text(docText(orgSub), m + 36, leftY + 1, { width: leftW - 36, lineGap: 1 });
    leftY = doc.y;
  }
  const rx = m + w - rightW;
  doc.font(F.X).fontSize(6.8).fillColor(DOC.muted).text(docText(kind, "Document").toUpperCase(), rx, top + 1, { width: rightW, align: "right", characterSpacing: 0.8 });
  doc.font(F.M).fontSize(19).fillColor(DOC.ink).text(docText(title, ""), rx, top + 12, { width: rightW, align: "right", lineGap: 0 });
  let rightY = doc.y;
  if (meta) {
    doc.font(F.X).fontSize(7).fillColor(DOC.muted).text(docText(meta), rx, rightY + 3, { width: rightW, align: "right" });
    rightY = doc.y;
  }
  const y = Math.max(leftY, rightY, top + 30) + 12;
  doc.moveTo(m, y).lineTo(m + w, y).lineWidth(1.1).strokeColor(DOC.ink).stroke();
  return y + 20;
}

// the one number that matters
export function drawDocHero(doc, y, { label, value } = {}) {
  const F = docFonts(doc);
  const m = doc.page.margins.left;
  doc.font(F.R).fontSize(8.5).fillColor(DOC.muted).text(docText(label), m, y);
  doc.font(F.R).fontSize(26).fillColor(DOC.ink).text(docText(value), m, y + 11, { lineBreak: false });
  return y + 50;
}

// facts in hairline cells: [{ label, value }]
export function drawDocFacts(doc, y, items, { columns = 3 } = {}) {
  const F = docFonts(doc);
  const m = doc.page.margins.left;
  const w = doc.page.width - doc.page.margins.left - doc.page.margins.right;
  const list = (items || []).filter(Boolean);
  if (!list.length) return y;
  const cellW = w / columns;
  const cellH = 34;
  const rows = Math.ceil(list.length / columns);
  const bottom = () => doc.page.height - doc.page.margins.bottom - 24;
  if (y + rows * cellH > bottom()) {
    doc.addPage();
    y = doc.page.margins.top;
  }
  doc.save().roundedRect(m, y, w, rows * cellH, 7).lineWidth(0.6).strokeColor(DOC.line).stroke().restore();
  for (let r = 1; r < rows; r += 1) doc.moveTo(m, y + r * cellH).lineTo(m + w, y + r * cellH).lineWidth(0.6).strokeColor(DOC.line).stroke();
  for (let c = 1; c < columns; c += 1) doc.moveTo(m + c * cellW, y).lineTo(m + c * cellW, y + rows * cellH).lineWidth(0.6).strokeColor(DOC.line).stroke();
  list.forEach((item, i) => {
    const x = m + (i % columns) * cellW + 9;
    const cy = y + Math.floor(i / columns) * cellH;
    doc.font(F.X).fontSize(5.8).fillColor(DOC.muted).text(docText(item.label).toUpperCase(), x, cy + 7, { width: cellW - 18, characterSpacing: 0.5, lineBreak: false, height: 8 });
    doc.font(F.M).fontSize(9.2).fillColor(DOC.ink).text(docText(item.value), x, cy + 18, { width: cellW - 18, lineBreak: false, height: 12, ellipsis: true });
  });
  return y + rows * cellH + 18;
}

export function drawDocNote(doc, y, text) {
  const F = docFonts(doc);
  const m = doc.page.margins.left;
  const w = doc.page.width - doc.page.margins.left - doc.page.margins.right;
  doc.font(F.R).fontSize(7.8);
  const h = Math.ceil(doc.heightOfString(docText(text), { width: w - 24, lineGap: 2 })) + 20;
  if (y + h > doc.page.height - doc.page.margins.bottom - 24) {
    doc.addPage();
    y = doc.page.margins.top;
  }
  doc.save().roundedRect(m, y, w, h, 8).fill(DOC.soft).restore();
  doc.font(F.R).fontSize(7.8).fillColor(DOC.muted).text(docText(text), m + 12, y + 10, { width: w - 24, lineGap: 2 });
  return y + h + 14;
}

// a section title with an ink rule under it
export function drawDocSectionTitle(doc, x, y, width, title) {
  const F = docFonts(doc);
  doc.font(F.M).fontSize(9.5).fillColor(DOC.ink).text(docText(title), x, y, { width, lineBreak: false });
  return y + 15;
}

// "<what it is>" on the left, "Made with Churpay · Page 1 of 2" on the right, a hairline above
export function drawDocFooters(doc, left = "") {
  const F = docFonts(doc);
  const range = doc.bufferedPageRange();
  for (let i = range.start; i < range.start + range.count; i += 1) {
    doc.switchToPage(i);
    const m = doc.page.margins.left;
    const w = doc.page.width - doc.page.margins.left - doc.page.margins.right;
    const y = doc.page.height - doc.page.margins.bottom - 4;
    // write inside the bottom margin without PDFKit adding a page
    const keep = doc.page.margins.bottom;
    doc.page.margins.bottom = 0;
    doc.moveTo(m, y - 8).lineTo(m + w, y - 8).lineWidth(0.6).strokeColor(DOC.line).stroke();
    doc.font(F.R).fontSize(6.8).fillColor(DOC.faint).text(docText(left, ""), m, y, { width: w * 0.6, height: 9, lineBreak: false });
    const right = `Made with Churpay · Page ${i - range.start + 1} of ${range.count}`;
    const rw = doc.widthOfString(right);
    drawChurpayMark(doc, m + w - rw - 12, y - 1.5, 9);
    doc.font(F.R).fontSize(6.8).fillColor(DOC.faint).text(right, m + w - rw, y, { width: rw + 1, height: 9, lineBreak: false });
    doc.page.margins.bottom = keep;
  }
}

/** A church's logo as bytes for a PDF: a data URI or a link, PNG or JPG only, up to 4 MB; anything else is null. */
export async function loadLogoBuffer(logoUrl) {
  const raw = String(logoUrl || "").trim();
  if (!raw) return null;
  try {
    if (/^data:image\/(png|jpe?g);base64,/i.test(raw)) { const b = Buffer.from(raw.replace(/^data:[^,]+,/, ""), "base64"); return b.length > 0 ? b : null; }
    if (/^https?:\/\//i.test(raw)) {
      const controller = new AbortController(); const timer = setTimeout(() => controller.abort(), 4000);
      const res = await fetch(raw, { signal: controller.signal }); clearTimeout(timer);
      if (!res.ok || !/image\/(png|jpe?g)/.test(String(res.headers.get("content-type") || "").toLowerCase())) return null;
      const b = Buffer.from(await res.arrayBuffer());
      return b.length > 0 && b.length < 4 * 1024 * 1024 ? b : null;
    }
  } catch { /* a document never fails on a logo */ }
  return null;
}
