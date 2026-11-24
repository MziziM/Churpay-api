// Churpay's own payslips as a proper document (founder 2026-10-14: 'payslip format is not professional and we want to
// send them via email also', 'super'). One A4 page per person: employer and PAYE reference, the employee, earnings,
// deductions, what the employer pays on top, the year to date and net pay. The owner portal shows this PDF and the
// same PDF is attached to each person's email.
import PDFDocument from "pdfkit";
import { docFonts, docMoney, drawChurpayMark, initialsOf, DOC } from "./print-doc-pdf.js";

// the new look (founder 2026-11-11: "reports and payslips tickets take this ui/ux"): the shared printed-document kit
// (print-doc-pdf.js): Figtree (small caps for labels), ink on white, hairlines, one big number
const TONE = DOC;
const rands = (cents) => docMoney(Number(cents || 0) / 100);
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
 * A church's payslip is this same page (founder 2026-11-24: "same design of pay slip in owner use it also in churches
 * payroll"): settings.church = true puts the church's logo (settings.logo) or its initials where Churpay's mark is,
 * item.employeeNo is the church's own employee number, and run.noSarsNote leaves out Churpay's own registration note.
 * items: payslip lines; employees: { [employeeId]: employee row }; ytd: { [employeeId]: { grossCents, payeCents, uifEmployeeCents, netCents } }
 */
export function buildTeamPayslipsPdf({ settings = {}, run, items = [], employees = {}, ytd = {}, generatedAt = new Date() }) {
  const doc = new PDFDocument({
    size: "A4",
    margins: { top: 40, bottom: 40, left: 44, right: 44 },
    info: { Title: `Payslip · ${monthLabel(run.month)}`, Author: clean(settings.employerName) || "Churpay", Producer: "Churpay", Creator: settings.church ? "Churpay payroll" : "Churpay team pay" },
    autoFirstPage: false,
    bufferPages: true,
  });
  const F = docFonts(doc);
  const R = F.R;
  const B = F.M;
  const X = F.X;
  const chunks = [];
  doc.on("data", (c) => chunks.push(c));
  const done = new Promise((resolve, reject) => {
    doc.on("end", () => resolve(Buffer.concat(chunks)));
    doc.on("error", reject);
  });
  const tax = taxYearOf(run.month);

  const mark = (x, y, size) => drawChurpayMark(doc, x, y, size);
  // labels is set word by word with a
  // one-character gap (the width of "0" in a monospace face), left or right aligned in its box
  const mono = (text, x, y, { size = 7, width = 0, align = "left", color = TONE.muted, spacing = 0.6 } = {}) => {
    const words = String(text).split(/\s+/).filter(Boolean);
    doc.font(X).fontSize(size).fillColor(color);
    const gap = doc.widthOfString("0", { characterSpacing: spacing });
    const widths = words.map((w) => doc.widthOfString(w, { characterSpacing: spacing }));
    const total = widths.reduce((a, b) => a + b, 0) + gap * Math.max(0, words.length - 1);
    let cx = align === "right" && width ? x + width - total : x;
    words.forEach((w, k) => {
      doc.text(w, cx, y, { characterSpacing: spacing, lineBreak: false });
      cx += widths[k] + gap;
    });
  };
  const caps = (text, x, y, opts = {}) => mono(String(text).toUpperCase(), x, y, { size: opts.size || 7, width: opts.width || 0, align: opts.align || "left" });
  const hair = (x1, y1, x2, color = TONE.line, w = 0.6) => doc.moveTo(x1, y1).lineTo(x2, y1).lineWidth(w).strokeColor(color).stroke();
  const employerName = clean(settings.employerName) || "Churpay (Pty) Ltd";

  for (const item of items) {
    doc.addPage();
    const L = doc.page.margins.left;
    const W = doc.page.width - L - doc.page.margins.right;
    const emp = employees[item.employeeId] || {};
    let y = doc.page.margins.top;

    // head: the employer on the left, what this is on the right, an ink rule under
    // a church's logo is drawn at 58pt (a fine-lined logo was a smudge at 26pt, founder 2026-11-24: "logo not
    // appearing", then "make it more visible"); the employer's name and details start to the right of whichever
    // mark is there, and the rule under the head clears the logo
    const LOGO = 58;
    const tx = L + (settings.church && settings.logo ? LOGO + 10 : 34);
    if (settings.church) {
      // a church's document carries the church's own logo, or its initials (founder 2026-11-18)
      let drew = false;
      if (settings.logo) { try { doc.image(settings.logo, L, y, { fit: [LOGO, LOGO], align: "center", valign: "center" }); drew = true; } catch { drew = false; } }
      if (!drew) {
        doc.save().circle(L + 13, y + 13, 13).fill(TONE.tealPale).restore();
        doc.font(B).fontSize(8.5).fillColor(TONE.tealInk).text(initialsOf(employerName), L, y + 9, { width: 26, align: "center", lineBreak: false });
      }
    } else mark(L, y, 26);
    doc.font(B).fontSize(11).fillColor(TONE.ink).text(employerName, tx, y + 1, { width: W * 0.58 });
    let ly = doc.y + 1;
    // address, contact, registration and SARS numbers under the employer's name
    const employerLines = [
      clean(settings.employerAddress).replace(/\s*\n\s*/g, ", "),
      [clean(settings.employerPhone), clean(settings.employerEmail)].filter(Boolean).join("   ·   "),
      [settings.registrationNumber ? `Reg. no. ${clean(settings.registrationNumber)}` : "", settings.payeReference ? `PAYE ref ${clean(settings.payeReference)}` : "", settings.uifReference ? `UIF ref ${clean(settings.uifReference)}` : "", settings.sdlReference ? `SDL ref ${clean(settings.sdlReference)}` : ""].filter(Boolean).join("   ·   "),
    ].filter(Boolean);
    for (const line of employerLines) {
      doc.font(R).fontSize(8).fillColor(TONE.muted).text(line, tx, ly, { width: W * 0.58 });
      ly = doc.y + 1;
    }
    caps("Payslip", L, y + 1, { width: W, align: "right" });
    doc.font(B).fontSize(20).fillColor(TONE.ink).text(monthLabel(run.month), L, y + 12, { width: W, align: "right" });
    mono(`Pay date ${dayLabel(run.payDate)}`, L, y + 38, { size: 7.5, width: W, align: "right", spacing: 0.2 });
    y = Math.max(ly, y + (settings.church && settings.logo ? LOGO + 4 : 52)) + 12;
    hair(L, y, L + W, TONE.ink, 1.5);
    y += 20;

    // the one number: what lands in the bank
    const extras = [];
    if (Number(item.reimbursementCents)) extras.push(["Expense claims paid back (not taxed)", item.reimbursementCents]);
    doc.font(R).fontSize(9).fillColor(TONE.muted).text(extras.length ? "Net pay and claims" : "Net pay", L, y, { width: W });
    doc.font(R).fontSize(30).fillColor(TONE.ink).text(rands(item.netCents), L, y + 12, { width: W, characterSpacing: -0.6 });
    doc.font(R).fontSize(8).fillColor(TONE.muted).text(`Paid on ${dayLabel(run.payDate)}${emp.bankName ? ` into ${clean(emp.bankName)} ${maskAccount(emp.bankAccountNumber)}` : ""}`, L, y + 50, { width: W });
    y += 70;

    // the employee and the payment in a hairline grid of four columns
    const facts = [
      ["Employee", clean(item.employeeName) || "—"],
      ["Position", clean(item.roleTitle || emp.roleTitle) || "—"],
      ["Employee no.", item.employeeNo != null ? clean(item.employeeNo) || "—" : `CP-${String(item.employeeId || item.id || "").replace(/-/g, "").slice(0, 6).toUpperCase()}`],
      ["Pay date", dayLabel(run.payDate)],
      ["ID number", clean(emp.idNumber) || "—"],
      ["Income tax no.", clean(emp.taxNumber) || "—"],
      ["Employed since", dayLabel(emp.startDate)],
      ["Paid into", emp.bankName ? `${clean(emp.bankName)} ${maskAccount(emp.bankAccountNumber)}`.trim() : "—"],
    ];
    // the employee's home address, when the team record has one, on a third row across the grid
    const homeAddress = clean(emp.address).replace(/\s*\n\s*/g, ", ");
    if (homeAddress) facts.push(["Home address", homeAddress]);
    const cellW = W / 4, cellH = 32;
    const gridRows = homeAddress ? 3 : 2;
    doc.roundedRect(L, y, W, gridRows * cellH, 7).lineWidth(0.6).strokeColor(TONE.line).stroke();
    for (let r = 1; r < gridRows; r++) hair(L, y + r * cellH, L + W);
    for (let c = 1; c < 4; c++) {
      const bottom = y + (homeAddress ? 2 : gridRows) * cellH;
      doc.moveTo(L + c * cellW, y).lineTo(L + c * cellW, bottom).lineWidth(0.6).strokeColor(TONE.line).stroke();
    }
    facts.forEach(([k, v], i) => {
      const wide = k === "Home address";
      const x = L + 9 + (wide ? 0 : (i % 4) * cellW);
      const yy = y + 7 + Math.floor(i / 4) * cellH;
      const w = (wide ? W : cellW) - 18;
      caps(k, x, yy, { size: 6.4, width: w });
      doc.font(B).fontSize(9).fillColor(TONE.ink).text(v, x, yy + 11, { width: w, ellipsis: true, lineBreak: false });
    });
    y += gridRows * cellH + 22;

    // earnings and deductions side by side: header, ink rule, hairline rows, a total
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
    const half = (W - 24) / 2;
    const table = (x, top, title, rows, width) => {
      let yy = top;
      doc.font(B).fontSize(10).fillColor(TONE.ink).text(title, x, yy, { width: width * 0.7 });
      yy += 16;
      caps("Amount", x, yy, { size: 6.4, width, align: "right" });
      yy += 10;
      hair(x, yy, x + width, TONE.ink, 1);
      for (const [label, value] of rows) {
        yy += 6;
        doc.font(R).fontSize(9).fillColor(TONE.ink).text(label, x, yy, { width: width - 86 });
        const h = doc.y - yy;
        doc.font(R).fontSize(9).fillColor(TONE.ink).text(rands(value), x, yy, { width, align: "right" });
        yy += Math.max(h, 11) + 6;
        hair(x, yy, x + width);
      }
      return yy;
    };
    const totalRow = (x, top, label, value, width) => {
      doc.font(B).fontSize(9.5).fillColor(TONE.ink).text(label, x, top + 7, { width: width - 86 });
      doc.font(B).fontSize(9.5).fillColor(TONE.ink).text(rands(value), x, top + 7, { width, align: "right" });
    };
    const leftEnd = table(L, y, "Earnings", earnings, half);
    const rightEnd = table(L + half + 24, y, "Deductions", deductions, half);
    const totalsY = Math.max(leftEnd, rightEnd);
    totalRow(L, totalsY, "Gross pay", item.grossCents, half);
    totalRow(L + half + 24, totalsY, "Total deductions", dedTotal, half);
    y = totalsY + 42;

    // money paid back and what the employer pays on top (not taken from the employee)
    const employer = [["UIF (employer 1%)", item.uifEmployerCents]];
    if (Number(item.sdlCents)) employer.push(["SDL (skills levy 1%)", item.sdlCents]);
    if (extras.length) y = table(L, y, "Paid back", extras, W) + 18;
    if (run.sarsApplied) y = table(L, y, "Paid by the employer on top of your pay", employer, W) + 18;

    // year to date, this tax year
    caps(`Year to date · tax year ${tax.label} (March ${Number(tax.label) - 1} to February ${tax.label})`, L, y, { size: 6.8, width: W });
    y += 12;
    const t = ytd[item.employeeId] || { grossCents: item.grossCents, payeCents: item.payeCents, uifEmployeeCents: item.uifEmployeeCents, netCents: item.netCents };
    const ytdCols = [["Gross pay", t.grossCents], ["PAYE", t.payeCents], ["UIF", t.uifEmployeeCents], ["Net pay", t.netCents]];
    doc.roundedRect(L, y, W, cellH, 7).lineWidth(0.6).strokeColor(TONE.line).stroke();
    ytdCols.forEach(([k, v], i) => {
      if (i) doc.moveTo(L + i * cellW, y).lineTo(L + i * cellW, y + cellH).lineWidth(0.6).strokeColor(TONE.line).stroke();
      caps(k, L + 9 + i * cellW, y + 7, { size: 6.4, width: cellW - 18 });
      doc.font(B).fontSize(9.5).fillColor(TONE.ink).text(rands(v), L + 9 + i * cellW, y + 18, { width: cellW - 18, lineBreak: false });
    });
    y += cellH + 16;

    // notes, in one soft box
    const notes = [clean(item.note), clean(item.commissionNote)].filter(Boolean);
    if (!run.sarsApplied && !run.noSarsNote) notes.push(`No PAYE or UIF was deducted this month: ${clean(settings.employerName) || "the employer"} was not yet registered with SARS as an employer.`);
    if (notes.length) {
      const text = notes.join("\n");
      const h = doc.font(R).fontSize(8.5).heightOfString(text, { width: W - 24, lineGap: 2 }) + 18;
      doc.roundedRect(L, y, W, h, 8).fill(TONE.soft);
      doc.font(R).fontSize(8.5).fillColor(TONE.muted).text(text, L + 12, y + 9, { width: W - 24, lineGap: 2 });
      y += h + 10;
    }

    // foot: confidentiality, then a hairline, then who and "Made with Churpay"
    const fy = doc.page.height - doc.page.margins.bottom - 22;
    doc.font(R).fontSize(7.2).fillColor(TONE.faint).text(
      `Private and confidential. Issued by ${clean(settings.employerName) || "Churpay"} on ${dayLabel(generatedAt)}. Keep it for your tax records. Questions about this payslip: ${[clean(settings.employerEmail), clean(settings.employerPhone)].filter(Boolean).join(" or ") || "the employer"}.`,
      L, fy - 22, { width: W, align: "left" }
    );
    hair(L, fy - 4, L + W);
    doc.font(R).fontSize(7.2).fillColor(TONE.faint).text(`${employerName} · Payslip ${monthLabel(run.month)}`, L, fy + 2, { width: W / 2, lineBreak: false });
  }
  if (!items.length) {
    doc.addPage();
    doc.font(R).fontSize(11).fillColor(TONE.muted).text("Nobody is paid in this run.", doc.page.margins.left, doc.page.margins.top);
  }
  const range = doc.bufferedPageRange();
  for (let i = range.start; i < range.start + range.count; i++) {
    if (!items.length) break;
    doc.switchToPage(i);
    const L = doc.page.margins.left;
    const W = doc.page.width - L - doc.page.margins.right;
    const fy = doc.page.height - doc.page.margins.bottom - 22;
    const label = `Made with Churpay · Page ${i - range.start + 1} of ${range.count}`;
    const tw = doc.font(R).fontSize(7.2).widthOfString(label);
    mark(L + W - tw - 13, fy + 1, 10);
    doc.font(R).fontSize(7.2).fillColor(TONE.faint).text(label, L, fy + 2, { width: W, align: "right", lineBreak: false });
  }
  doc.end();
  return done;
}
