import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import test from "node:test";
import zlib from "node:zlib";

process.env.DATABASE_URL ||= "postgres://churpay_test:churpay_test@127.0.0.1:5432/churpay_test";

const {
  buildSection18aIt3dBRSFile,
  buildSection18aIt3dPreflight,
  serializeSection18aIt3dRecord,
  buildSection18aCertificatePdf,
  SECTION18A_ELIGIBLE_FUND_SQL,
  SECTION18A_ELIGIBLE_TRANSACTIONS_CTE,
} = await import("../src/routes.payments.js");
const {
  evaluateSection18aHardGate,
  evaluateSection18aPrescribedFields,
  normalizeFundSection18aFields,
  section18aHardGateHttpResult,
  SECTION18A_FAILED_PART_II_GIFTS,
  SECTION18A_FAILED_VERIFIED_NUMBER,
  SECTION18A_FAILED_PRESCRIBED_FIELDS,
} = await import("../src/section18a.js");
const { generateGivingReceipt, generateCashReceipt } = await import("../src/invoice-pdf.js");

function baseRecord(overrides = {}) {
  return serializeSection18aIt3dRecord({
    taxYear: 2026,
    periodStart: "2025-03-01",
    periodEnd: "2026-02-28",
    certificateNumber: "18A-2026-0001",
    certificateSequence: 1,
    issuedAt: "2026-03-15T10:00:00.000Z",
    legalName: "The Great Commission Church of Christ",
    pboNumber: "930000000",
    taxReference: "9000000001",
    registeredAddress: "1 Main Road, Johannesburg, 2000, South Africa",
    contactName: "Finance Admin",
    contactEmail: "finance@example.org",
    contactPhone: "0821234567",
    donorKey: "donor@example.org",
    donorName: "Sibongile Matutu",
    donorEmail: "donor@example.org",
    donorPhone: "0831234567",
    donorIdentificationNumber: "8001015009087",
    donorAddress: "2 Donor Street, Soweto, 1804, South Africa",
    totalAmount: 650,
    givingCount: 3,
    ...overrides,
  });
}

test("missing donor tax reference is a SARS field 414 warning, not an export blocker", () => {
  const record = baseRecord({ donorTaxReference: "" });
  const preflight = buildSection18aIt3dPreflight([record]);

  assert.equal(record.brsReady, true);
  assert.equal(record.validationStatus, "READY_WITH_WARNINGS");
  assert.deepEqual(record.validationWarningCodes, ["donor_tax_reference"]);
  assert.equal(preflight.canExport, true);
  assert.equal(preflight.blockingIssueCount, 0);
  assert.equal(preflight.warningIssueCount, 1);
});

test("missing donor identity remains a blocking IT3(d) issue", () => {
  const record = baseRecord({ donorIdentificationNumber: "" });
  const preflight = buildSection18aIt3dPreflight([record]);

  assert.equal(record.brsReady, false);
  assert.equal(record.validationStatus, "NEEDS_REVIEW");
  assert.deepEqual(record.validationBlockingIssueCodes, ["donor_identification_number"]);
  assert.equal(preflight.canExport, false);
  assert.equal(preflight.blockingIssueCount, 1);
});

test("BRS PSV export writes header, body links, trailer count, and MD5 hash", () => {
  const record = baseRecord({ donorTaxReference: "" });
  const file = buildSection18aIt3dBRSFile([record], {
    taxYear: 2026,
    period: { start: "2025-03-01", end: "2026-02-28" },
    sourceIdentifier: "A".repeat(144),
    uniqueFileId: "unit-test-file",
    createdAt: new Date("2026-04-01T08:30:00.000Z"),
  });
  const lines = file.content.trim().split("\n");
  const trailer = lines.at(-1).split("|");

  assert.equal(lines.length, 6);
  assert.match(lines[0], /^H\|GH\|2026-04-01T08:30:00\|1\|CHURPAY-I3D-unit-test-file\|\|T\|I3D\|HTTPS\|/);
  assert.match(lines[1], /^H\|SE\|2026\|2025-03-01\|2026-02-28\|OTHER_CO\|/);
  assert.match(lines[2], /^B\|RE\|N\|RE-2026-930000000\|1\|OTHER_CO\|/);
  assert.match(lines[3], /^B\|DE\|N\|DE-18A-2026-0001\|2\|RE-2026-930000000\|Matutu\|S\|Sibongile\|/);
  assert.match(lines[4], /^B\|DR\|N\|DR-18A-2026-0001\|3\|DE-18A-2026-0001\|18A-2026-0001\|CASH\|2026-03-15\|650.00$/);
  assert.equal(trailer[0], "T");
  assert.equal(trailer[1], "3");
  assert.equal(trailer[2], crypto.createHash("md5").update(lines.slice(0, -1).join("\n")).digest("hex"));
  assert.equal(trailer[3], "650.00");
});

function decodePdfHex(hex) {
  const clean = String(hex || "").replace(/\s+/g, "");
  const bytes = [];
  for (let i = 0; i + 1 < clean.length; i += 2) {
    bytes.push(parseInt(clean.slice(i, i + 2), 16));
  }
  return Buffer.from(bytes).toString("latin1");
}

function decodePdfLiteral(raw) {
  return String(raw || "").replace(/\\([nrtbf()\\]|[0-7]{1,3})/g, (_, seq) => {
    if (seq === "n") return "\n";
    if (seq === "r") return "\r";
    if (seq === "t") return "\t";
    if (seq === "b") return "\b";
    if (seq === "f") return "\f";
    if (seq === "(" || seq === ")" || seq === "\\") return seq;
    return String.fromCharCode(parseInt(seq, 8));
  });
}

function inflatePdfStreams(latin1) {
  const out = [];
  let searchFrom = 0;
  while (true) {
    const start = latin1.indexOf("stream", searchFrom);
    if (start < 0) break;
    let dataStart = start + 6;
    if (latin1[dataStart] === "\r") dataStart += 1;
    if (latin1[dataStart] === "\n") dataStart += 1;
    const end = latin1.indexOf("endstream", dataStart);
    if (end < 0) break;
    let payload = latin1.slice(dataStart, end);
    if (payload.endsWith("\r\n")) payload = payload.slice(0, -2);
    else if (payload.endsWith("\n") || payload.endsWith("\r")) payload = payload.slice(0, -1);
    const bytes = Buffer.from(payload, "latin1");
    for (const fn of [zlib.inflateSync, zlib.inflateRawSync]) {
      try {
        out.push(fn(bytes).toString("latin1"));
        break;
      } catch {
        // Content may already be uncompressed, or this stream is an image.
      }
    }
    searchFrom = end + 9;
  }
  return out.join("\n");
}

function extractPdfVisibleText(content) {
  const parts = [];
  const hexRe = /<([0-9A-Fa-f\s]+)>/g;
  let match;
  while ((match = hexRe.exec(content))) parts.push(decodePdfHex(match[1]));
  const litRe = /\((?:\\.|[^\\)])*\)/g;
  while ((match = litRe.exec(content))) parts.push(decodePdfLiteral(match[0].slice(1, -1)));
  return parts.join("");
}

function pdfText(buffer) {
  const latin1 = Buffer.from(buffer).toString("latin1");
  const inflated = inflatePdfStreams(latin1);
  const combined = `${latin1}\n${inflated}`;
  return `${combined}\n${extractPdfVisibleText(combined)}`;
}

const verifiedSettings = {
  section18aNumber: "18/12345/01",
  section18aVerifiedAt: "2026-03-02T08:00:00.000Z",
};
const partIiDonor = { totalAmount: 400, givingCount: 1, donorKey: "donor@example.org" };

test("tithe-only donor cannot be issued a certificate", () => {
  const evaluation = evaluateSection18aHardGate({
    settings: verifiedSettings,
    donor: { totalAmount: 0, givingCount: 0 },
  });
  const http = section18aHardGateHttpResult(evaluation);
  assert.equal(evaluation.ok, false);
  assert.ok(evaluation.failed.includes(SECTION18A_FAILED_PART_II_GIFTS));
  assert.ok([404, 409].includes(http.status));
  assert.equal(http.pdf.length, 0);
});

test("Part II gifts with an unverified 18A number return 409 and zero PDF bytes", () => {
  const evaluation = evaluateSection18aHardGate({
    settings: { section18aNumber: "18/12345/01", section18aVerifiedAt: null },
    donor: partIiDonor,
    certificate: { issuedUnderHardGate: true, totalAmount: 400 },
  });
  const http = section18aHardGateHttpResult(evaluation);
  assert.equal(http.status, 409);
  assert.deepEqual(http.body.failed, [SECTION18A_FAILED_VERIFIED_NUMBER]);
  assert.match(http.body.error, /verified number/i);
  assert.equal(http.pdf.length, 0);
  assert.equal(Buffer.isBuffer(http.pdf), true);
});

test("missing PN 6762 donor profile fields refuse issue with 409 and zero PDF bytes", async () => {
  const evaluation = evaluateSection18aPrescribedFields({
    settings: {
      legalName: "The Great Commission Church of Christ",
      registeredAddress: "1 Main Road, Johannesburg",
      section18aNumber: "18/12345/01",
    },
    donor: {
      donorName: "Sibongile Matutu",
      donorEmail: "donor@example.org",
      donorPhone: "0831234567",
      totalAmount: 400,
    },
    profile: {
      identificationNumber: "8001015009087",
      donorAddress: "2 Donor Street, Soweto",
      taxReference: "",
    },
    stage: "issue",
  });
  const http = section18aHardGateHttpResult(evaluation);
  assert.equal(http.status, 409);
  assert.deepEqual(http.body.failed, [SECTION18A_FAILED_PRESCRIBED_FIELDS]);
  assert.ok(http.body.missing.includes("income_tax_reference"));
  assert.match(http.body.error, /income tax reference number/i);
  assert.equal(http.pdf.length, 0);
  assert.equal(Buffer.isBuffer(http.pdf), true);

  await assert.rejects(
    () => buildSection18aCertificatePdf({
      legalName: "The Great Commission Church of Christ",
      section18aNumber: "18/12345/01",
      pboNumber: "930000000",
      registeredAddress: "1 Main Road, Johannesburg",
      certificateNumber: "18A-2026-0007",
      donorName: "Sibongile Matutu",
      donorEmail: "donor@example.org",
      donorPhone: "0831234567",
      donorIdentificationNumber: "8001015009087",
      donorTaxReference: "",
      donorAddress: "2 Donor Street, Soweto",
      totalAmount: 400,
      periodStart: "2025-03-01",
      periodEnd: "2026-02-28",
      issuedUnderHardGate: true,
    }),
    (err) => err.status === 409
      && err.failed.includes(SECTION18A_FAILED_PRESCRIBED_FIELDS)
      && err.missing.includes("income_tax_reference")
  );
});

test("Part II gifts plus verified number produce a church-issued PDF for Part II only", async () => {
  const evaluation = evaluateSection18aHardGate({
    settings: verifiedSettings,
    donor: partIiDonor,
    certificate: { issuedUnderHardGate: true, totalAmount: 400 },
  });
  assert.equal(evaluation.ok, true);
  assert.equal(section18aHardGateHttpResult(evaluation), null);

  const pdf = await buildSection18aCertificatePdf({
    legalName: "The Great Commission Church of Christ",
    churchName: "GCC Campus",
    section18aNumber: "18/12345/01",
    pboNumber: "930000000",
    taxReference: "9000000001",
    registeredAddress: "1 Main Road, Johannesburg",
    certificateNumber: "18A-2026-0007",
    taxYear: 2026,
    donorName: "Sibongile Matutu",
    donorEmail: "donor@example.org",
    donorPhone: "0831234567",
    donorIdentificationNumber: "8001015009087",
    donorTaxReference: "0071234567",
    donorAddress: "2 Donor Street, Soweto",
    totalAmount: 400,
    givingCount: 1,
    periodStart: "2025-03-01",
    periodEnd: "2026-02-28",
    issuedAt: "2026-03-15T10:00:00.000Z",
    signatoryName: "Finance Elder",
    signatoryTitle: "Treasurer",
    status: "ISSUED",
    issuedUnderHardGate: true,
  });
  const text = pdfText(pdf);
  assert.ok(pdf.length > 0);
  assert.match(text, /The Great Commission Church of Christ/);
  assert.match(text, /18\/12345\/01/);
  assert.match(text, /R 400\.00/);
  assert.doesNotMatch(text, /R 1400\.00/);
  assert.doesNotMatch(text, /R 1,000/);
  assert.match(text, /Section 18A approval number/);
  assert.match(text, /Physical address/);
  assert.match(text, /Public Notice 6762/);
  assert.match(text, /GG 53589/);
  assert.match(text, /Nature of person/);
  assert.match(text, /Identification type/);
  assert.match(text, /Country of issue/);
  assert.match(text, /Identification or registration number/);
  assert.match(text, /Income tax reference number/);
  assert.match(text, /Email address/);
  assert.match(text, /Contact number/);
  assert.match(text, /Unique receipt number/);
  assert.match(text, /Date of donation/);
  assert.match(text, /Cash amount/);
  assert.match(text, /ChurPay is not the issuer/);
  assert.match(text, /Generated by ChurPay finance/);
  assert.doesNotMatch(text, /Gift count/);
  assert.doesNotMatch(text, /Organisation tax reference/);
  assert.doesNotMatch(text, /Not captured/);
  assert.doesNotMatch(text, /in kind/i);
  assert.doesNotMatch(text, /Deemed deduction/);
  assert.doesNotMatch(text, /Trading name/);
  assert.doesNotMatch(text, /Author \(ChurPay\)/);
  assert.doesNotMatch(text, /issued by ChurPay/i);
  assert.doesNotMatch(text, /\/Author \(Churpay/i);
});

test("Tithe and General Offering cannot be marked 18A-eligible", () => {
  const tithe = normalizeFundSection18aFields({ code: "tithe", donation_type: "TITHE" }, {
    section18aEligible: true,
    donationType: "PART_II_DONATION",
  });
  const general = normalizeFundSection18aFields({ code: "general", donation_type: "GENERAL_OFFERING" }, {
    section18aEligible: true,
  });
  assert.equal(tithe.error, "Tithe and General Offering cannot be marked Section 18A eligible.");
  assert.equal(general.error, "Tithe and General Offering cannot be marked Section 18A eligible.");

  const building = normalizeFundSection18aFields({ code: "building" }, {
    donationType: "PART_II_DONATION",
    section18aEligible: true,
  });
  assert.equal(building.section18aEligible, true);
  assert.equal(building.donationType, "PART_II_DONATION");
});

test("IT3(d) uses the same eligible Part II fund SQL as certificates", () => {
  const source = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  assert.match(SECTION18A_ELIGIBLE_FUND_SQL, /section18a_eligible = true/);
  assert.match(SECTION18A_ELIGIBLE_FUND_SQL, /PART_II_DONATION/);
  assert.match(SECTION18A_ELIGIBLE_FUND_SQL, /tithe/);
  assert.match(SECTION18A_ELIGIBLE_TRANSACTIONS_CTE, /inner join funds f/);
  assert.match(source, /SECTION18A_ELIGIBLE_TRANSACTIONS_CTE/);
  const it3dFn = source.slice(source.indexOf("async function loadSection18aIt3dRecords"), source.indexOf("async function loadSection18aDonorTaxProfile"));
  const rollupFn = source.slice(source.indexOf("async function loadSection18aDonorRollup"), source.indexOf("function normalizeKioskDeviceMode"));
  assert.match(it3dFn, /SECTION18A_ELIGIBLE_TRANSACTIONS_CTE/);
  assert.match(rollupFn, /SECTION18A_ELIGIBLE_TRANSACTIONS_CTE/);
  const gateCalls = source.split("assertSection18aHardGate(").length - 1;
  assert.ok(gateCalls >= 5, `hard gate must wrap issue, pdf, print, email, and reissue, found ${gateCalls}`);
  const postIssue = source.slice(source.indexOf('router.post(\n  "/admin/section18a/certificates"'), source.indexOf('router.post(\n  "/admin/section18a/certificates/:certificateId/void"'));
  assert.match(postIssue, /assertSection18aHardGate/);
  ["/pdf", "/print", "/email", "/reissue"].forEach((suffix) => {
    const idx = source.indexOf(`/admin/section18a/certificates/:certificateId${suffix}`);
    assert.ok(idx > 0, `missing ${suffix} route`);
    assert.match(source.slice(idx, idx + 1800), /assertSection18aHardGate/, `${suffix} must call the hard gate`);
  });
});

test("ordinary giving receipts still do not claim to be 18A certificates", async () => {
  const receipt = await generateGivingReceipt({
    memberName: "Test Member",
    churchName: "Test Church",
    fundName: "Tithe",
    amount: 1000,
    provider: "PAYSTACK",
    reference: "RCP-TEST",
    createdAt: new Date("2026-03-15"),
  });
  const cash = await generateCashReceipt({
    memberName: "Test Member",
    churchName: "Test Church",
    fundName: "General Offering",
    amount: 250,
    reference: "CASH-TEST",
    createdAt: new Date("2026-03-15"),
  });
  const receiptText = pdfText(receipt);
  const cashText = pdfText(cash);
  assert.match(receiptText, /not a Section 18A tax certificate/i);
  assert.match(cashText, /not a Section 18A tax certificate/i);
  assert.doesNotMatch(receiptText, /This is a Section 18A tax certificate/i);
  assert.doesNotMatch(cashText, /This is a Section 18A tax certificate/i);
  assert.doesNotMatch(receiptText, /PN 6762/);
  assert.doesNotMatch(cashText, /PN 6762/);
  assert.doesNotMatch(receiptText, /GG 53589/);
  assert.doesNotMatch(cashText, /GG 53589/);
});
