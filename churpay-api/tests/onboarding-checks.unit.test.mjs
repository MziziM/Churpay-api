import assert from "node:assert/strict";
import test from "node:test";
import { normalizeRegistrationNumber, normalizeSaIdNumber, onboardingDocumentFor, onboardingReadiness, maskIdNumber } from "../src/onboarding-checks.js";

// Sign-up asks for the numbers Paystack checks a South African bank account against (2026-10-03).
test("registration numbers: CIPC and NPO formats pass, junk is refused, blank is allowed", () => {
  assert.equal(normalizeRegistrationNumber("2019/123456/08"), "2019/123456/08");
  assert.equal(normalizeRegistrationNumber(" 123-456 npo "), "123-456 NPO");
  assert.equal(normalizeRegistrationNumber("2026 / 722471 / 08"), "2026/722471/08"); // as one church typed it
  assert.deepEqual(onboardingDocumentFor({ registrationNumber: "2026 / 722471 / 08" }), { documentType: "businessRegistrationNumber", documentNumber: "2026/722471/08" });
  assert.equal(normalizeRegistrationNumber(""), "");
  assert.equal(normalizeRegistrationNumber("abc"), null);
  assert.equal(normalizeRegistrationNumber("<script>"), null);
});

test("SA ID numbers: 13 digits with a valid date and Luhn digit", () => {
  assert.equal(normalizeSaIdNumber("8001015009087"), "8001015009087");
  assert.equal(normalizeSaIdNumber("800101 5009 087"), "8001015009087");
  assert.equal(normalizeSaIdNumber("8001015009088"), null); // wrong check digit
  assert.equal(normalizeSaIdNumber("8013015009087"), null); // month 13
  assert.equal(normalizeSaIdNumber("12345"), null);
  assert.equal(normalizeSaIdNumber(""), "");
  assert.equal(maskIdNumber("8001015009087"), "••••••••••087");
});

test("Paystack is asked with the registration number first, then the ID", () => {
  assert.deepEqual(onboardingDocumentFor({ registrationNumber: "2019/123456/08", representativeIdNumber: "8001015009087" }), { documentType: "businessRegistrationNumber", documentNumber: "2019/123456/08" });
  assert.deepEqual(onboardingDocumentFor({ representativeIdNumber: "8001015009087" }), { documentType: "identityNumber", documentNumber: "8001015009087" });
  assert.equal(onboardingDocumentFor({}), null);
});

test("readiness: ready only when every check approval makes has passed; says what is open", () => {
  const request = {
    adminEmailVerified: true, cipcFilename: "cipc.pdf", representativeIdFilename: "id.pdf", proofOfAddressFilename: "addr.pdf",
    representativeAuthorityConfirmedAt: "2026-10-03", representativeAuthorityType: "listed_on_registration",
    registrationNumber: "2019/123456/08", bankProofFreshnessConfirmedAt: "2026-10-03",
  };
  assert.equal(onboardingReadiness(request, [{ isPrimary: true, verificationStatus: "verified" }]).ready, true);
  const notChecked = onboardingReadiness(request, [{ isPrimary: true, verificationStatus: null }]);
  assert.equal(notChecked.ready, false);
  assert.equal(notChecked.open, 1);
  assert.match(notChecked.checks.find((c) => c.key === "bank").fix, /Confirm bank account/);
  const mismatch = onboardingReadiness(request, [{ isPrimary: true, verificationStatus: "name_mismatch", verificationError: "The account is in a person's name." }]);
  assert.equal(mismatch.checks.find((c) => c.key === "bank").fix, "The account is in a person's name.");
  const byResolution = onboardingReadiness({ ...request, representativeAuthorityType: "authorized_by_resolution" }, [{ isPrimary: true, verificationStatus: "verified" }]);
  assert.equal(byResolution.checks.find((c) => c.key === "authority").ok, false);
  assert.equal(onboardingReadiness({ ...request, adminEmailVerified: false }, [{ isPrimary: true, verificationStatus: "verified" }]).open, 1);
});

test("the list says what is still to fix, not only how many (founder 2026-11-20)", () => {
  const r = onboardingReadiness({ adminEmailVerified: false, cipcFilename: "a", representativeIdFilename: "b", proofOfAddressFilename: "c", representativeAuthorityConfirmedAt: "x", registrationNumber: "1", bankProofFreshnessConfirmedAt: "x" }, []);
  assert.equal(r.open, 2);
  assert.deepEqual(r.openShort, ["Email not confirmed", "Bank account not confirmed"]);
  for (const c of r.checks) assert.ok(c.short, c.key);
});

test("the bank account's button says Confirm, and the lines that point to it use the same words (founder 2026-11-20)", async () => {
  const { readFileSync } = await import("node:fs");
  const page = readFileSync(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(page, /one\?'Confirm bank account':'Confirm account '\+\(idx\+1\)/);
  assert.match(page, /'Confirm bank account again'/);
  assert.doesNotMatch(page, /press Verify|'Re-verify '/);
  const open = onboardingReadiness({}, [{ isPrimary: true, verificationStatus: null }]).checks.find((c) => c.key === "bank");
  assert.match(open.fix, /press Confirm bank account\.$/);
});
