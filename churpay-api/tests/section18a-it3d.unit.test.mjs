import assert from "node:assert/strict";
import crypto from "node:crypto";
import test from "node:test";

process.env.DATABASE_URL ||= "postgres://churpay_test:churpay_test@127.0.0.1:5432/churpay_test";

const {
  buildSection18aIt3dBRSFile,
  buildSection18aIt3dPreflight,
  serializeSection18aIt3dRecord,
} = await import("../src/routes.payments.js");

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
