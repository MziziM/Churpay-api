// Churpay's own payslips as a proper document (founder 2026-10-14: 'payslip format is not professional and we want to
// send them via email also', 'super'). One A4 page per person: employer and PAYE reference, the employee, earnings,
// deductions, what the employer pays on top, the year to date and net pay. The owner portal shows this PDF and the
// same PDF is attached to each person's email.
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import PDFDocument from "pdfkit";

const ASSETS = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../public/assets");
const FONT_REGULAR = path.join(ASSETS, "fonts/Figtree-Regular.ttf");
const FONT_MEDIUM = path.join(ASSETS, "fonts/Figtree-Medium.ttf");
const WORDMARK = path.join(ASSETS, "brand/churpay-wordmark.png");
const TONE = { ink: "#141B22", muted: "#5C6670", faint: "#8A939C", line: "#E3E7EA", tint: "#F4F6F7", pale: "#FBF0E6", band: "#1B2430" };

const rands = (cents) => {
  const v = Number(cents || 0) / 100;
  const [w, c] = Math.abs(v).toFixed(2).split(".");
  return `${v < 0 ? "-" : ""}R ${w.replace(/\B(?=(\d{3})+(?!\d))/g, " ")},${c}`;
};
const monthLabel = (ym) => (ym ? new Date(`${String(ym).slice(0, 7)}-01T12:00:00Z`).toLocaleDateString("en-ZA", { month: "long", year: "numeric", timeZone: "UTC" }) : "");
const dayLabel = (d) => {
  if (!d) return "—";
  const date = new Date(typeof d === "string" && d.length === 10 ? `${d}T12:00:00Z` : d);
  return Number.isNaN(date.getTime()) ? "—" : date.toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric", timeZone: "Africa/Johannesburg" });
};
const clean = (v) => String(v == null ? "" : v).trim();
const maskAccount = (n) => {
  const digits = clean(n).replace(/\s+/g, "");
  return digits ? `····${digits.slice(-4)}` : "";
};
/** South African tax year of a month: March to February. "2026-10" → { start: "2026-03", end: "2027-02", label: "2027" } */
export function taxYearOf(ym) {
  const [y, m] = String(ym).slice(0, 7).split("-").map(Number);
  const startYear = m >= 3 ? y : y - 1;
  return { start: `${startYear}-03`, end: `${startYear + 1}-02`, label: String(startYear + 1) };
}
export const payslipFileName = (run, item) =>
  `Payslip ${monthLabel(run.month)} ${clean(item.employeeName)}`.replace(/[^\w .-]+/g, "").replace(/\s+/g, "-") + ".pdf";

/**
 * settings: employer (name, address, PAYE/UIF references, sarsRegistered)
 * run: { month 'YYYY-MM', commissionMonth, payDate, status, sarsApplied }
 * items: payslip lines; employees: { [employeeId]: employee row }; ytd: { [employeeId]: { grossCents, payeCents, uifEmployeeCents, netCents } }
 */
export function buildTeamPayslipsPdf({ settings = {}, run, items = [], employees = {}, ytd = {}, generatedAt = new Date() }) {
  const doc = new PDFDocument({
    size: "A4",
    margins: { top: 40, bottom: 40, left: 44, right: 44 },
    info: { Title: `Payslip · ${monthLabel(run.month)}`, Author: clean(settings.employerName) || "Churpay", Producer: "Churpay", Creator: "Churpay team pay" },
    autoFirstPage: false,
  });
  const fonts = fs.existsSync(FONT_REGULAR) && fs.existsSync(FONT_MEDIUM);
  if (fonts) {
    doc.registerFont("Body", FONT_REGULAR);
    doc.registerFont("Strong", FONT_MEDIUM);
  }
  const R = fonts ? "Body" : "Helvetica";
  const B = fonts ? "Strong" : "Helvetica-Bold";
  const chunks = [];
  doc.on("data", (c) => chunks.push(c));
  const done = new Promise((resolve, reject) => {
    doc.on("end", () => resolve(Buffer.concat(chunks)));
    doc.on("error", reject);
  });
  const tax = taxYearOf(run.month);

  for (const item of items) {
    doc.addPage();
    const L = doc.page.margins.left;
    const W = doc.page.width - L - doc.page.margins.right;
    const emp = employees[item.employeeId] || {};
    let y = doc.page.margins.top;

    // header: employer on the left, the document on the right
    if (fs.existsSync(WORDMARK)) {
      try { doc.image(WORDMARK, L, y, { height: 20 }); } catch (_e) { /* the name below still says who */ }
    }
    doc.font(B).fontSize(20).fillColor(TONE.ink).text("Payslip", L, y - 2, { width: W, align: "right" });
    doc.font(R).fontSize(10).fillColor(TONE.muted).text(monthLabel(run.month), L, y + 22, { width: W, align: "right" });
    y += 34;
    doc.font(B).fontSize(11).fillColor(TONE.ink).text(clean(settings.employerName) || "Churpay (Pty) Ltd", L, y, { width: W * 0.6 });
    y = doc.y + 2;
    // address, contact, registration and SARS numbers under the employer's name
    const employerLines = [
      clean(settings.employerAddress).replace(/\s*\n\s*/g, ", "),
      [clean(settings.employerPhone), clean(settings.employerEmail)].filter(Boolean).join("   ·   "),
      [settings.registrationNumber ? `Reg. no. ${clean(settings.registrationNumber)}` : "", settings.payeReference ? `PAYE ref ${clean(settings.payeReference)}` : "", settings.uifReference ? `UIF ref ${clean(settings.uifReference)}` : "", settings.sdlReference ? `SDL ref ${clean(settings.sdlReference)}` : ""].filter(Boolean).join("   ·   "),
    ].filter(Boolean);
    for (const line of employerLines) {
      doc.font(R).fontSize(8.5).fillColor(TONE.muted).text(line, L, y, { width: W * 0.62 });
      y = doc.y + 1;
    }
    y = Math.max(y, doc.page.margins.top + 74) + 10;
    doc.moveTo(L, y).lineTo(L + W, y).lineWidth(1).strokeColor(TONE.ink).stroke();
    y += 14;

    // the employee and the payment, in a soft block of four columns
    const facts = [
      ["Employee", clean(item.employeeName) || "—"],
      ["Position", clean(item.roleTitle || emp.roleTitle) || "—"],
      ["Employee no.", `CP-${String(item.employeeId || item.id || "").replace(/-/g, "").slice(0, 6).toUpperCase()}`],
      ["Pay date", dayLabel(run.payDate)],
      ["ID number", clean(emp.idNumber) || "—"],
      ["Income tax no.", clean(emp.taxNumber) || "—"],
      ["Employed since", dayLabel(emp.startDate)],
      ["Paid into", emp.bankName ? `${clean(emp.bankName)} ${maskAccount(emp.bankAccountNumber)}`.trim() : "—"],
    ];
    const colW = (W - 24) / 4;
    // the employee's home address, when the team record has one, on a third line across the block
    const homeAddress = clean(emp.address).replace(/\s*\n\s*/g, ", ");
    const blockH = (homeAddress ? 3 : 2) * 34 + 14;
    doc.roundedRect(L, y, W, blockH, 8).fill(TONE.pale);
    facts.forEach(([k, v], i) => {
      const x = L + 12 + (i % 4) * colW;
      const yy = y + 9 + Math.floor(i / 4) * 34;
      doc.font(R).fontSize(7.5).fillColor(TONE.muted).text(k.toUpperCase(), x, yy, { width: colW - 8, characterSpacing: 0.4 });
      doc.font(B).fontSize(9.5).fillColor(TONE.ink).text(v, x, yy + 11, { width: colW - 8, ellipsis: true, lineBreak: false });
    });
    if (homeAddress) {
      const yy = y + 9 + 2 * 34;
      doc.font(R).fontSize(7.5).fillColor(TONE.muted).text("HOME ADDRESS", L + 12, yy, { width: W - 24, characterSpacing: 0.4 });
      doc.font(B).fontSize(9.5).fillColor(TONE.ink).text(homeAddress, L + 12, yy + 11, { width: W - 24, ellipsis: true, lineBreak: false });
    }
    y += blockH + 18;

    // earnings and deductions side by side
    const earnings = [["Basic salary", item.salaryCents]];
    if (item.repEmail || Number(item.commissionCents)) {
      earnings.push([`Commission · ${monthLabel(run.commissionMonth)} (${Number(item.commissionChurches || 0)} church${Number(item.commissionChurches) === 1 ? "" : "es"})`, item.commissionCents]);
    }
    if (Number(item.bonusCents)) earnings.push(["Target bonus", item.bonusCents]);
    if (Number(item.kitCents)) earnings.push(["Church kit commission", item.kitCents]);
    if (Number(item.overtimeCents)) earnings.push([item.overtimeNote ? `Overtime · ${String(item.overtimeNote).replace(/^Extra hours: /, "")}`.slice(0, 70) : "Overtime", item.overtimeCents]);
    if (Number(item.otherEarningsCents)) earnings.push(["Other earnings", item.otherEarningsCents]);
    const deductions = [["PAYE (income tax)", item.payeCents], ["UIF (employee 1%)", item.uifEmployeeCents]];
    if (Number(item.otherDeductionsCents)) deductions.push(["Other deductions", item.otherDeductionsCents]);
    const dedTotal = Number(item.payeCents || 0) + Number(item.uifEmployeeCents || 0) + Number(item.otherDeductionsCents || 0);
    const half = (W - 20) / 2;
    const table = (x, top, title, rows, totalLabel, total) => {
      let yy = top;
      doc.font(B).fontSize(9).fillColor(TONE.ink).text(title, x, yy, { width: half * 0.6 });
      doc.font(B).fontSize(9).fillColor(TONE.ink).text("Amount", x, yy, { width: half, align: "right" });
      yy += 15;
      doc.moveTo(x, yy).lineTo(x + half, yy).lineWidth(0.6).strokeColor(TONE.line).stroke();
      yy += 6;
      for (const [label, value] of rows) {
        doc.font(R).fontSize(9).fillColor(TONE.ink).text(label, x, yy, { width: half - 90 });
        const h = doc.y - yy;
        doc.font(R).fontSize(9).fillColor(TONE.ink).text(rands(value), x, yy, { width: half, align: "right" });
        yy += Math.max(h, 12) + 6;
      }
      return { yy, totalLabel, total };
    };
    const left = table(L, y, "Earnings", earnings, "Gross pay", item.grossCents);
    const right = table(L + half + 20, y, "Deductions", deductions, "Total deductions", dedTotal);
    const totalsY = Math.max(left.yy, right.yy) + 2;
    [[L, left], [L + half + 20, right]].forEach(([x, t]) => {
      doc.moveTo(x, totalsY).lineTo(x + half, totalsY).lineWidth(0.6).strokeColor(TONE.ink).stroke();
      doc.font(B).fontSize(9.5).fillColor(TONE.ink).text(t.totalLabel, x, totalsY + 6, { width: half - 90 });
      doc.font(B).fontSize(9.5).fillColor(TONE.ink).text(rands(t.total), x, totalsY + 6, { width: half, align: "right" });
    });
    y = totalsY + 30;

    // money paid back and what the employer pays on top (not taken from the employee)
    const extras = [];
    if (Number(item.reimbursementCents)) extras.push(["Expense claims paid back (not taxed)", item.reimbursementCents]);
    const employer = [["UIF (employer 1%)", item.uifEmployerCents]];
    if (Number(item.sdlCents)) employer.push(["SDL (skills levy 1%)", item.sdlCents]);
    const smallTable = (title, rows) => {
      doc.font(B).fontSize(8.5).fillColor(TONE.muted).text(title.toUpperCase(), L, y, { width: W, characterSpacing: 0.4 });
      y += 13;
      for (const [label, value] of rows) {
        doc.font(R).fontSize(9).fillColor(TONE.ink).text(label, L, y, { width: W - 120 });
        doc.font(R).fontSize(9).fillColor(TONE.ink).text(rands(value), L, y, { width: W, align: "right" });
        y += 15;
      }
      y += 6;
    };
    if (extras.length) smallTable("Paid back", extras);
    if (run.sarsApplied) smallTable("Paid by the employer on top of your pay", employer);

    // net pay
    const netH = 46;
    doc.roundedRect(L, y, W, netH, 8).fill(TONE.band);
    doc.font(B).fontSize(10).fillColor("#FFFFFF").text(extras.length ? "NET PAY AND CLAIMS" : "NET PAY", L + 16, y + 12, { width: W / 2, characterSpacing: 0.6 });
    doc.font(R).fontSize(8).fillColor("#C9D1D8").text(`Paid on ${dayLabel(run.payDate)}${emp.bankName ? ` into ${clean(emp.bankName)} ${maskAccount(emp.bankAccountNumber)}` : ""}`, L + 16, y + 27, { width: W / 2 + 40 });
    doc.font(B).fontSize(20).fillColor("#FFFFFF").text(rands(item.netCents), L, y + 12, { width: W - 16, align: "right" });
    y += netH + 20;

    // year to date, this tax year
    const t = ytd[item.employeeId] || { grossCents: item.grossCents, payeCents: item.payeCents, uifEmployeeCents: item.uifEmployeeCents, netCents: item.netCents };
    doc.font(B).fontSize(8.5).fillColor(TONE.muted).text(`YEAR TO DATE · TAX YEAR ${tax.label} (MARCH ${Number(tax.label) - 1} TO FEBRUARY ${tax.label})`, L, y, { width: W, characterSpacing: 0.4 });
    y += 14;
    const ytdCols = [["Gross pay", t.grossCents], ["PAYE", t.payeCents], ["UIF", t.uifEmployeeCents], ["Net pay", t.netCents]];
    const yw = W / 4;
    doc.moveTo(L, y).lineTo(L + W, y).lineWidth(0.6).strokeColor(TONE.line).stroke();
    ytdCols.forEach(([k, v], i) => {
      doc.font(R).fontSize(7.5).fillColor(TONE.muted).text(k.toUpperCase(), L + i * yw, y + 8, { width: yw - 8, characterSpacing: 0.4 });
      doc.font(B).fontSize(10).fillColor(TONE.ink).text(rands(v), L + i * yw, y + 19, { width: yw - 8 });
    });
    y += 42;
    doc.moveTo(L, y).lineTo(L + W, y).lineWidth(0.6).strokeColor(TONE.line).stroke();
    y += 14;

    // notes
    const notes = [clean(item.note), clean(item.commissionNote)].filter(Boolean);
    if (!run.sarsApplied) notes.push(`No PAYE or UIF was deducted this month: ${clean(settings.employerName) || "the employer"} was not yet registered with SARS as an employer.`);
    for (const n of notes) {
      doc.font(R).fontSize(8.5).fillColor(TONE.muted).text(n, L, y, { width: W });
      y = doc.y + 4;
    }

    // footer
    const fy = doc.page.height - doc.page.margins.bottom - 34;
    doc.moveTo(L, fy).lineTo(L + W, fy).lineWidth(0.6).strokeColor(TONE.line).stroke();
    doc.font(R).fontSize(7.5).fillColor(TONE.faint).text(
      `Private and confidential. Issued by ${clean(settings.employerName) || "Churpay"} on ${dayLabel(generatedAt)}. Keep it for your tax records. Questions about this payslip: ${[clean(settings.employerEmail), clean(settings.employerPhone)].filter(Boolean).join(" or ") || "the employer"}.`,
      L, fy + 6, { width: W, align: "left" }
    );
  }
  if (!items.length) {
    doc.addPage();
    doc.font(R).fontSize(11).fillColor(TONE.muted).text("Nobody is paid in this run.", doc.page.margins.left, doc.page.margins.top);
  }
  doc.end();
  return done;
}
