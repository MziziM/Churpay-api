/**
 * PDF receipt & invoice generation for Churpay giving transactions.
 *
 * Uses pdfkit to generate dark-themed PDFs matching the Churpay brand:
 * - Background: #0A0A0A (ink)
 * - Card: #141414
 * - Accent: #0BA896 (teal)
 * - Typography: Helvetica (built-in; closest to Inter in PDFKit)
 *
 * The real Churpay logo (churpay-logo-light.png) is embedded from the
 * public/assets/brand/ directory.
 */

import PDFDocument from "pdfkit";
import path from "node:path";
import fs from "node:fs";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// ─── Brand constants ─────────────────────────────────────────────
const INK = "#0A0A0A";
const CARD = "#141414";
const CARD_BORDER = "#1E1E1E";
const ELEVATED = "#1A1A1A";
const TEAL = "#0BA896";
const RED = "#C0392B";
const WHITE = "#FFFFFF";
const MUTED = "#888888";
const DIM = "#666666";

const LOGO_PATH = path.resolve(__dirname, "../public/assets/brand/churpay-logo-light.png");
const MARK_PATH = path.resolve(__dirname, "../public/assets/brand/churpay-mark.png");

function normalize(value) {
  return String(value || "").trim();
}

function formatAmount(value) {
  const num = Math.round(Number(value) * 100) / 100;
  if (!Number.isFinite(num)) return "R 0.00";
  return `R ${num.toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}

function formatDate(value) {
  const d = new Date(String(value || ""));
  if (!Number.isFinite(d.getTime())) return "";
  try {
    return new Intl.DateTimeFormat("en-ZA", {
      dateStyle: "medium",
      timeStyle: "short",
      timeZone: "Africa/Johannesburg",
    }).format(d);
  } catch {
    return d.toISOString().slice(0, 16).replace("T", " ");
  }
}

// ─── PDF Builder ─────────────────────────────────────────────────

function createPdf(info = {}) {
  const doc = new PDFDocument({
    size: "A4",
    margins: { top: 0, bottom: 0, left: 0, right: 0 },
    bufferPages: true,
    info: {
      Producer: "Churpay",
      ...info,
    },
  });

  const buffers = [];
  doc.on("data", (chunk) => buffers.push(chunk));

  const finished = new Promise((resolve, reject) => {
    doc.on("end", () => resolve(Buffer.concat(buffers)));
    doc.on("error", reject);
  });

  return { doc, finished };
}

function drawBackground(doc) {
  doc.rect(0, 0, doc.page.width, doc.page.height).fill(INK);
}

function drawAccentBar(doc, color = TEAL) {
  doc.rect(0, 0, doc.page.width, 6).fill(color);
}

function drawLogo(doc, x, y) {
  try {
    if (fs.existsSync(LOGO_PATH)) {
      doc.image(LOGO_PATH, x, y, { height: 32 });
      return;
    }
  } catch {
    // fallback to text
  }
  doc.fontSize(18).font("Helvetica-Bold").fillColor(WHITE).text("Churpay", x, y + 6);
}

function drawHeader(doc, { typeLabel, reference, accent = TEAL }) {
  const marginX = 48;
  const topY = 28;

  // Logo left
  drawLogo(doc, marginX, topY);

  // Type label + reference right
  doc.fontSize(18).font("Helvetica-Bold").fillColor(WHITE);
  const typeLabelWidth = doc.widthOfString(typeLabel);
  doc.text(typeLabel, doc.page.width - marginX - typeLabelWidth, topY + 4);

  if (reference) {
    doc.fontSize(9).font("Helvetica").fillColor(DIM);
    const refWidth = doc.widthOfString(reference);
    doc.text(reference, doc.page.width - marginX - refWidth, topY + 26);
  }

  // Divider
  const dividerY = topY + 48;
  doc.moveTo(marginX, dividerY).lineTo(doc.page.width - marginX, dividerY).strokeColor(CARD_BORDER).lineWidth(1).stroke();

  return dividerY + 16;
}

function drawStatusPill(doc, x, y, { label, color = TEAL }) {
  const pillBgHex = color === RED ? "#2A1515" : color === INK ? "#111111" : "#0D2E2A";

  doc.roundedRect(x, y, 160, 22, 11).fill(pillBgHex);
  doc.fontSize(8).font("Helvetica-Bold").fillColor(color);
  doc.text(label.toUpperCase(), x + 10, y + 6, { width: 140 });

  return y + 34;
}

function drawAmountBlock(doc, x, y, w, { label, amount, color = TEAL }) {
  // Border box
  doc.roundedRect(x, y, w, 72, 10).lineWidth(1).strokeColor(CARD_BORDER).stroke();
  doc.roundedRect(x + 1, y + 1, w - 2, 70, 10).fill(ELEVATED);

  // Label
  doc.fontSize(8).font("Helvetica-Bold").fillColor(DIM);
  const labelWidth = doc.widthOfString(label.toUpperCase());
  doc.text(label.toUpperCase(), x + (w - labelWidth) / 2, y + 16);

  // Amount
  doc.fontSize(30).font("Helvetica-Bold").fillColor(color);
  const amountStr = formatAmount(amount);
  const amountWidth = doc.widthOfString(amountStr);
  doc.text(amountStr, x + (w - amountWidth) / 2, y + 34);

  return y + 88;
}

function drawDetailTable(doc, x, y, w, rows) {
  let currentY = y;

  for (let i = 0; i < rows.length; i++) {
    const [label, value, valueColor] = rows[i];
    const rowH = 28;

    // Label
    doc.fontSize(11).font("Helvetica").fillColor(MUTED);
    doc.text(normalize(label), x, currentY + 7, { width: w * 0.4 });

    // Value
    doc.fontSize(11).font("Helvetica-Bold").fillColor(valueColor || WHITE);
    const valStr = normalize(value);
    const valWidth = doc.widthOfString(valStr);
    doc.text(valStr, x + w - valWidth, currentY + 7);

    // Divider (except last)
    if (i < rows.length - 1) {
      doc.moveTo(x, currentY + rowH).lineTo(x + w, currentY + rowH).strokeColor(ELEVATED).lineWidth(0.5).stroke();
    }

    currentY += rowH;
  }

  return currentY + 8;
}

function drawFeeBreakdown(doc, x, y, w, fees) {
  // Container
  const h = 16 + fees.length * 22 + 10;
  doc.roundedRect(x, y, w, h, 8).fill(ELEVATED);
  doc.roundedRect(x, y, w, h, 8).lineWidth(1).strokeColor(CARD_BORDER).stroke();

  let currentY = y + 12;

  // Title
  doc.fontSize(8).font("Helvetica-Bold").fillColor(DIM);
  doc.text("BREAKDOWN", x + 14, currentY);
  currentY += 16;

  for (const fee of fees) {
    const [label, value, isTotal] = fee;

    if (isTotal) {
      doc.moveTo(x + 14, currentY - 2).lineTo(x + w - 14, currentY - 2).strokeColor(CARD_BORDER).lineWidth(0.5).stroke();
      currentY += 6;
    }

    doc.fontSize(10).font(isTotal ? "Helvetica-Bold" : "Helvetica").fillColor(isTotal ? MUTED : DIM);
    doc.text(label, x + 14, currentY);

    doc.font("Helvetica-Bold").fillColor(isTotal ? TEAL : WHITE);
    const valWidth = doc.widthOfString(value);
    doc.text(value, x + w - 14 - valWidth, currentY);

    currentY += 20;
  }

  return currentY + 8;
}

function drawNote(doc, x, y, w, text) {
  doc.roundedRect(x, y, w, 48, 6).fill(ELEVATED);
  doc.roundedRect(x, y, w, 48, 6).lineWidth(1).strokeColor(CARD_BORDER).stroke();

  doc.fontSize(9).font("Helvetica").fillColor(DIM);
  doc.text(text, x + 12, y + 10, { width: w - 24, lineGap: 3 });

  return y + 56;
}

function drawFooter(doc, y) {
  const marginX = 48;
  doc.moveTo(marginX, y).lineTo(doc.page.width - marginX, y).strokeColor(ELEVATED).lineWidth(0.5).stroke();

  doc.fontSize(8).font("Helvetica").fillColor(DIM);
  doc.text("Churpay · churpay.com", marginX, y + 10);

  doc.fillColor(DIM);
  const rightText = "support@churpay.com";
  const rightW = doc.widthOfString(rightText);
  doc.text(rightText, doc.page.width - marginX - rightW, y + 10);

  // Mark logo (small monogram)
  try {
    if (fs.existsSync(MARK_PATH)) {
      const markX = doc.page.width - marginX - 32;
      doc.image(MARK_PATH, markX, y + 24, { width: 32, height: 32 });
    }
  } catch {
    // skip mark
  }
}

// ─── Public API ──────────────────────────────────────────────────

/**
 * Generate a giving receipt PDF.
 * Returns a Buffer containing the PDF bytes.
 */
export async function generateGivingReceipt({
  memberName = "",
  churchName = "",
  fundName = "",
  amount,
  provider = "",
  reference = "",
  createdAt,
}) {
  const { doc, finished } = createPdf({
    Title: "Giving receipt",
    Subject: "This is a giving receipt, not a Section 18A tax certificate.",
    Author: normalize(churchName) || "Church",
  });
  const marginX = 48;
  const contentW = doc.page.width - marginX * 2;

  drawBackground(doc);
  drawAccentBar(doc, TEAL);

  let y = drawHeader(doc, { typeLabel: "Receipt", reference: normalize(reference), accent: TEAL });

  y = drawStatusPill(doc, marginX, y, { label: "✓ Payment Confirmed", color: TEAL });

  y = drawAmountBlock(doc, marginX, y, contentW, {
    label: "Amount Given",
    amount,
    color: TEAL,
  });

  const rows = [
    ["Member", normalize(memberName) || "—"],
    ["Church", normalize(churchName) || "—"],
    ["Fund", normalize(fundName) || "General"],
    ["Method", normalize(provider) || "Online"],
    ["Date", formatDate(createdAt) || "—"],
    ["Reference", normalize(reference) || "—"],
  ];

  y = drawDetailTable(doc, marginX, y, contentW, rows);

  y = drawNote(doc, marginX, y, contentW,
    "This is a giving receipt, not a Section 18A tax certificate. Keep it as proof of payment. Section 18A certificates are issued separately by your church when it is an approved organisation."
  );

  drawFooter(doc, y + 16);

  doc.end();
  return finished;
}

/**
 * Generate a subscription invoice PDF with fee breakdown.
 * Returns a Buffer containing the PDF bytes.
 */
export async function generateSubscriptionInvoice({
  memberName = "",
  churchName = "",
  fundName = "",
  amount,
  frequency = "Monthly",
  billingPeriod = "",
  nextBillingDate = "",
  reference = "",
  invoiceNumber = "",
  processingFee = 0,
  platformFee = 0,
  churchNetAmount = 0,
}) {
  const { doc, finished } = createPdf();
  const marginX = 48;
  const contentW = doc.page.width - marginX * 2;

  drawBackground(doc);
  drawAccentBar(doc, TEAL);

  const refLabel = normalize(invoiceNumber) || normalize(reference);
  let y = drawHeader(doc, { typeLabel: "Invoice", reference: refLabel, accent: TEAL });

  y = drawStatusPill(doc, marginX, y, { label: `↻ Recurring · ${normalize(frequency) || "Monthly"}`, color: "#3B82F6" });

  y = drawAmountBlock(doc, marginX, y, contentW, {
    label: "Amount Billed",
    amount,
    color: TEAL,
  });

  const rows = [
    ["Member", normalize(memberName) || "—"],
    ["Church", normalize(churchName) || "—"],
    ["Fund", normalize(fundName) || "General"],
    ["Frequency", normalize(frequency) || "Monthly"],
  ];
  if (normalize(billingPeriod)) rows.push(["Billing period", normalize(billingPeriod)]);
  if (normalize(nextBillingDate)) rows.push(["Next billing", normalize(nextBillingDate)]);
  rows.push(["Subscription", refLabel || "—"]);

  y = drawDetailTable(doc, marginX, y, contentW, rows);

  // Fee breakdown
  const grossAmount = Number(amount) || 0;
  const procFee = Number(processingFee) || 0;
  const platFee = Number(platformFee) || 0;
  const netAmount = Number(churchNetAmount) || (grossAmount - procFee - platFee);

  if (procFee > 0 || platFee > 0) {
    y = drawFeeBreakdown(doc, marginX, y, contentW, [
      ["Giving amount", formatAmount(grossAmount)],
      ["Processing fee", `– ${formatAmount(procFee)}`],
      ["Platform fee", `– ${formatAmount(platFee)}`],
      ["Church receives", formatAmount(netAmount), true],
    ]);
  }

  y = drawNote(doc, marginX, y, contentW,
    "Your recurring giving is active. This invoice is generated automatically each billing cycle. To change or cancel, visit Settings in the Churpay app."
  );

  drawFooter(doc, y + 16);

  doc.end();
  return finished;
}

/**
 * Generate a cash giving receipt PDF.
 */
export async function generateCashReceipt({
  memberName = "",
  churchName = "",
  fundName = "",
  amount,
  recordedBy = "",
  reference = "",
  createdAt,
}) {
  const { doc, finished } = createPdf({
    Title: "Cash giving receipt",
    Subject: "This is a cash giving receipt, not a Section 18A tax certificate.",
    Author: normalize(churchName) || "Church",
  });
  const marginX = 48;
  const contentW = doc.page.width - marginX * 2;

  drawBackground(doc);
  drawAccentBar(doc, TEAL);

  let y = drawHeader(doc, { typeLabel: "Receipt", reference: normalize(reference), accent: TEAL });

  y = drawStatusPill(doc, marginX, y, { label: "✓ Cash Recorded", color: TEAL });

  y = drawAmountBlock(doc, marginX, y, contentW, {
    label: "Amount Given",
    amount,
    color: TEAL,
  });

  const rows = [
    ["Member", normalize(memberName) || "—"],
    ["Church", normalize(churchName) || "—"],
    ["Fund", normalize(fundName) || "General"],
  ];
  if (normalize(recordedBy)) rows.push(["Recorded by", normalize(recordedBy)]);
  rows.push(
    ["Date", formatDate(createdAt) || "—"],
    ["Reference", normalize(reference) || "—"],
  );

  y = drawDetailTable(doc, marginX, y, contentW, rows);

  y = drawNote(doc, marginX, y, contentW,
    "This is a cash giving receipt, not a Section 18A tax certificate. No electronic payment was processed. Contact your church for a Section 18A certificate if it is an approved organisation."
  );

  drawFooter(doc, y + 16);

  doc.end();
  return finished;
}

/**
 * Generate a failed payment record PDF.
 */
export async function generateFailedPaymentRecord({
  memberName = "",
  churchName = "",
  fundName = "",
  amount,
  provider = "",
  reference = "",
  reason = "",
  createdAt,
}) {
  const { doc, finished } = createPdf();
  const marginX = 48;
  const contentW = doc.page.width - marginX * 2;

  drawBackground(doc);
  drawAccentBar(doc, RED);

  let y = drawHeader(doc, { typeLabel: "Record", reference: normalize(reference), accent: RED });

  y = drawStatusPill(doc, marginX, y, { label: "✕ Payment Failed", color: RED });

  y = drawAmountBlock(doc, marginX, y, contentW, {
    label: "Amount Attempted",
    amount,
    color: RED,
  });

  const rows = [
    ["Member", normalize(memberName) || "—"],
    ["Church", normalize(churchName) || "—"],
    ["Fund", normalize(fundName) || "General"],
    ["Method", normalize(provider) || "Online"],
    ["Date", formatDate(createdAt) || "—"],
    ["Reason", normalize(reason) || "Payment could not be completed", RED],
  ];

  y = drawDetailTable(doc, marginX, y, contentW, rows);

  y = drawNote(doc, marginX, y, contentW,
    "No money was deducted from your account. This record is for your reference only. You can retry the payment from the Churpay app."
  );

  drawFooter(doc, y + 16);

  doc.end();
  return finished;
}
