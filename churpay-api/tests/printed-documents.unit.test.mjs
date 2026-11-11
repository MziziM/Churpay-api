import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

process.env.DATABASE_URL ||= "postgres://churpay_test:churpay_test@127.0.0.1:5432/churpay_test";

const {
  buildSection18aCertificatePdf,
  section18aCertificationText,
  buildPayrollTaxCertificatePdf,
  payrollTaxCertificateLines,
  payrollTaxCertificateType,
  extractStatementPdfText,
} = await import("../src/routes.payments.js");

// founder 2026-11-11: the 18A certificate and the documents the platforms print must carry what SARS asks for
const certificate = {
  status: "ISSUED",
  taxYear: 2026,
  certificateNumber: "18A-2026-0007",
  issuedAt: "2026-03-10T09:00:00.000Z",
  periodStart: "2025-03-01",
  periodEnd: "2026-02-28",
  donorName: "Lerato Khumalo",
  donorEmail: "lerato@example.com",
  donorPhone: "0821234567",
  donorAddress: "12 Vilakazi Street, Orlando West, Soweto, 1804",
  donorIdentificationNumber: "8801015800085",
  donorTaxReference: "0123456789",
  totalAmount: 1500.5,
  givingCount: 2,
  churchName: "Great Commission",
  legalName: "Great Commission Church of Christ NPC",
  pboNumber: "930012345",
  taxReference: "9876543210",
  registeredAddress: "1 Church Road, Soweto, 1804",
  signatoryName: "Pastor S. Mokoena",
  signatoryTitle: "Senior pastor",
  donations: [
    { receivedOn: "2025-04-06", reference: "CP-1001", amount: 1000 },
    { receivedOn: "2025-11-09", reference: "CP-2042", amount: 500.5 },
  ],
};

async function pdfText(buffer) {
  assert.ok(Buffer.isBuffer(buffer));
  assert.equal(buffer.subarray(0, 4).toString(), "%PDF");
  if (process.env.PRINTED_DOCS_OUT) fs.writeFileSync(process.env.PRINTED_DOCS_OUT + "-" + Date.now() + ".pdf", buffer);
  return String((await extractStatementPdfText(buffer)).text || "").replace(/\s+/g, " ");
}

test("18A certificate states the section 18A certification, not a disclaimer", () => {
  const text = section18aCertificationText(certificate);
  assert.match(text, /section 18A of the Income Tax Act, 1962/);
  assert.match(text, /used exclusively for the object of Great Commission Church of Christ NPC/);
  assert.match(text, /PBO number 930012345/);
  assert.doesNotMatch(text, /responsible for confirming/i);
});

test("18A certificate PDF prints the donor's address and ID and each donation's date", async () => {
  const text = await pdfText(await buildSection18aCertificatePdf(certificate));
  for (const needed of [
    "Lerato Khumalo",
    "12 Vilakazi Street",
    "8801015800085",
    "Great Commission Church of Christ NPC",
    "930012345",
    "1 Church Road",
    "CP-1001",
    "CP-2042",
    "DATE RECEIVED",
    "section 18A",
  ]) {
    assert.ok(text.includes(needed), `missing "${needed}"`);
  }
});

test("18A certificate PDF says when the donor's address or ID is missing", async () => {
  const text = await pdfText(
    await buildSection18aCertificatePdf({ ...certificate, donorAddress: null, donorIdentificationNumber: null, donations: [] })
  );
  assert.ok(text.includes("Not on record"));
  assert.ok(text.includes("The gift list is not available"));
});

test("an employee tax certificate is an IT3(a) when no PAYE was taken", () => {
  assert.equal(payrollTaxCertificateType({ paye_total: 0 }), "IT3(a)");
  assert.equal(payrollTaxCertificateType({ paye_total: "120.00" }), "IRP5");
});

test("4141 is employee plus employer UIF, 4149 is PAYE, UIF and SDL together", () => {
  const lines = payrollTaxCertificateLines({ gross_income: 120000, paye_total: 9000, employee_uif_total: 1200, employer_uif_total: 1200, sdl_total: 1200 });
  const byCode = Object.fromEntries([...lines.income, ...lines.deductions].map((l) => [l.code, l.amount]));
  assert.equal(byCode["3601"], 120000);
  assert.equal(byCode["3699"], 120000);
  assert.equal(byCode["4102"], 9000);
  assert.equal(byCode["4141"], 2400);
  assert.equal(byCode["4142"], 1200);
  assert.equal(byCode["4149"], 12600);
});

test("employee tax certificate PDF names the type and carries the employee's ID and tax number", async () => {
  const text = await pdfText(
    await buildPayrollTaxCertificatePdf({
      church: { name: "Great Commission", address: "1 Church Road, Soweto, 1804" },
      cert: { certificate_number: "IT3A-2026-ABC", tax_year: 2026, status: "ISSUED", employee_name: "Thabo Ndlovu", gross_income: 36000, taxable_income: 36000, paye_total: 0, employee_uif_total: 360, employer_uif_total: 360, sdl_total: 0 },
      employee: { id_number: "9002025800087", tax_number: "1234567890", role_title: "Caretaker" },
      period: { from: "2025-03-01", to: "2026-02-28" },
    })
  );
  for (const needed of ["IT3(a)", "9002025800087", "1234567890", "1 Church Road", "4141", "4149", "e@syFile"]) {
    assert.ok(text.includes(needed), `missing "${needed}"`);
  }
  assert.ok(!text.includes("IRP5 / IT3(a)"));
});
