// Church onboarding checks, shared by the sign-up form, the owner's review and approval (founder 2026-10-03: "how can
// [we] automate the preview of churches so that when I approve everything has already been checked").
//
// Paystack checks a South African bank account against a document number: the church's registration (CIPC or NPO)
// number, or the representative's SA ID or passport. Sign-up now asks for both numbers, the bank account is checked
// while the church is still on the form and again when the request is saved, and the owner sees one checklist.
import { validateChurchSettlementAccountName } from "./settlement-kyb.js";

const clean = (v, max = 60) => String(v ?? "").trim().slice(0, max);

/** A CIPC (2019/123456/08), NPO (123-456 NPO) or similar registration number: letters, digits and / - . spaces. */
export function normalizeRegistrationNumber(value) {
  // the form Paystack and CIPC use: no spaces around / - . ("2026 / 722471 / 08" → "2026/722471/08")
  const v = clean(value, 40).toUpperCase().replace(/\s+/g, " ").replace(/\s*([/\-.])\s*/g, "$1");
  if (!v) return "";
  if (!/^[A-Z0-9][A-Z0-9 /.\-]{4,38}[A-Z0-9]$/.test(v) || !/\d{3}/.test(v)) return null;
  return v;
}

/** A South African ID number: 13 digits with a valid birth date and Luhn check digit. Null when it is not one. */
export function normalizeSaIdNumber(value) {
  const v = String(value ?? "").replace(/\D/g, "");
  if (!v) return "";
  if (v.length !== 13) return null;
  const mm = Number(v.slice(2, 4)), dd = Number(v.slice(4, 6));
  if (mm < 1 || mm > 12 || dd < 1 || dd > 31) return null;
  let sum = 0;
  for (let i = 0; i < 13; i += 1) {
    let d = Number(v[i]);
    if (i % 2 === 1) { d *= 2; if (d > 9) d -= 9; }
    sum += d;
  }
  return sum % 10 === 0 ? v : null;
}

export const maskIdNumber = (v) => (v ? `••••••••••${String(v).slice(-3)}` : "");

/** The document Paystack checks the account against: the registration number first, then the representative's ID. */
export function onboardingDocumentFor({ registrationNumber, representativeIdNumber } = {}) {
  if (registrationNumber) return { documentType: "businessRegistrationNumber", documentNumber: normalizeRegistrationNumber(registrationNumber) || String(registrationNumber).trim() };
  if (representativeIdNumber) return { documentType: "identityNumber", documentNumber: representativeIdNumber };
  return null;
}

/**
 * Check a church's bank account with Paystack and that it is in the church's name. Never throws: the result says
 * verified, name_mismatch or verification_failed, with a sentence a church or the owner can act on.
 */
export async function checkChurchBankAccount({ churchName, bankCode, accountNumber, accountName, accountType, documentType, documentNumber } = {}) {
  const nameCheck = validateChurchSettlementAccountName({ churchName, accountName });
  if (!nameCheck.ok) {
    return { status: "name_mismatch", error: nameCheck.reason || "The account must be in the church's name, not a person's.", bankCode, accountNumber, accountName };
  }
  try {
    // loaded when used: the checks above stay usable (and testable) without a database or Paystack
    const { resolvePaystackBankAccount } = await import("./paystack-church.js");
    const resolved = await resolvePaystackBankAccount({ accountNumber, bankCode, accountName, accountType, documentType, documentNumber });
    const recheck = validateChurchSettlementAccountName({ churchName, accountName: resolved?.accountName || accountName });
    if (!recheck.ok) return { status: "name_mismatch", error: recheck.reason, bankCode, accountNumber, accountName: resolved?.accountName || accountName };
    return { status: "verified", error: null, bankCode: resolved?.bankCode || bankCode, accountNumber: resolved?.accountNumber || accountNumber, accountName: resolved?.accountName || accountName };
  } catch (err) {
    console.warn("[onboarding-checks] Paystack bank check refused", { bankCode, documentType, error: err?.message || err, details: err?.details || null });
    // Paystack charges Churpay's own balance for each South African account check; an empty balance is ours to fix,
    // never the church's, so it is "unavailable" (the sign-up form carries on) with words the owner can act on
    if (isPaystackBalanceError(err)) return { status: "unavailable", error: PAYSTACK_BALANCE_MESSAGE, bankCode, accountNumber, accountName };
    return { status: "verification_failed", error: err?.message || "Paystack could not check this bank account.", bankCode, accountNumber, accountName };
  }
}

export const PAYSTACK_BALANCE_MESSAGE = "Churpay's Paystack balance is too low to check bank accounts. Paystack charges a small fee for each South African account check: top up the balance in the Paystack dashboard, then press Verify again.";
export const isPaystackBalanceError = (err) => /insufficient balance/i.test(String(err?.message || err?.details?.message || err || ""));

/** Save a check on an onboarding bank account, the same columns the owner's Verify writes. */
export async function saveOnboardingBankCheck(client, { requestId, bankAccountId, result }) {
  if (result?.status === "unavailable") return null; // nothing was checked; leave the account as it was
  return client.oneOrNone(
    `update church_onboarding_bank_accounts
        set verification_status = $3, verification_provider = 'paystack',
            verified_account_name = nullif($4, ''), verified_account_number = nullif($5, ''), verified_bank_code = nullif($6, ''),
            verified_at = now(), verification_error = nullif($7, ''), updated_at = now()
      where id = $1 and request_id = $2
      returning id, verification_status as "verificationStatus", verification_error as "verificationError"`,
    [bankAccountId, requestId, result.status, result.accountName || "", result.accountNumber || "", result.bankCode || "", result.error || ""]
  );
}

/** Check a saved request's primary bank account with the numbers it was signed up with. Quiet when it cannot. */
export async function autoCheckOnboardingBank(client, requestId) {
  try {
    const row = await client.oneOrNone(
      `select r.church_name, r.registration_number, r.representative_id_number,
              b.id as bank_id, b.account_number, b.account_name, b.account_type, b.bank_name, b.branch_code, b.verification_status
         from church_onboarding_requests r
         join church_onboarding_bank_accounts b on b.request_id = r.id and coalesce(b.is_primary, true)
        where r.id = $1
        order by b.created_at asc limit 1`,
      [requestId]
    );
    if (!row || String(row.verification_status || "").toLowerCase() === "verified") return null;
    const doc = onboardingDocumentFor({ registrationNumber: row.registration_number, representativeIdNumber: row.representative_id_number }) || {};
    const result = await checkChurchBankAccount({
      churchName: row.church_name, bankCode: row.branch_code || row.bank_name, accountNumber: row.account_number,
      accountName: row.account_name, accountType: row.account_type || row.bank_name, ...doc,
    });
    // without Paystack checking, a name that matches is not proof the account exists: that stays the owner's Verify
    // from the bank letter, so only a mismatch is written here
    const { paystackZaAccountValidationEnabled } = await import("./paystack-church.js");
    if (result.status === "verified" && !paystackZaAccountValidationEnabled()) return result;
    await saveOnboardingBankCheck(client, { requestId, bankAccountId: row.bank_id, result });
    return result;
  } catch (err) {
    console.warn("[onboarding-checks] auto bank check skipped", err?.message || err);
    return null;
  }
}

/**
 * Everything approval will ask, worked out ahead, in the order approval asks it. `ready` is true when Approve will go
 * through; each check says what is wrong in words the owner can act on.
 */
export function onboardingReadiness(request = {}, bankAccounts = []) {
  const r = request || {};
  const has = (...keys) => keys.some((k) => r[k] !== undefined && r[k] !== null && r[k] !== "" && r[k] !== false);
  const primary = (bankAccounts || []).find((b) => b && (b.isPrimary || b.is_primary)) || (bankAccounts || [])[0] || null;
  // a Paystack error left from before checks were switched off says nothing about the account: treat it as not checked
  const staleError = /insufficient balance|Paystack South Africa bank verification needs/i.test(String(primary?.verificationError || primary?.verification_error || ""));
  const bankStatus = staleError ? "" : String(primary?.verificationStatus || primary?.verification_status || "").toLowerCase();
  const authorityByResolution = String(r.representativeAuthorityType || r.representative_authority_type || "") === "authorized_by_resolution";
  const checks = [
    { key: "email", short: "Email not confirmed", label: "Admin email confirmed", ok: Boolean(r.adminEmailVerified ?? r.admin_email_verified), fix: "The admin has not typed the emailed code yet. Resend verification." },
    { key: "documents", short: "Documents missing", label: "Registration, ID and address uploaded", ok: has("hasCipcDocument", "cipcFilename", "cipc_filename") && has("hasRepresentativeIdDocument", "representativeIdFilename", "representative_id_filename") && has("hasProofOfAddressDocument", "proofOfAddressFilename", "proof_of_address_filename"), fix: "A document is missing. Upload it from the review." },
    { key: "authority", short: "Authority not confirmed", label: "Representative may act for the church", ok: has("representativeAuthorityConfirmedAt", "representative_authority_confirmed_at") && (!authorityByResolution || has("representativeAuthorizationFilename", "representative_authorization_filename", "hasRepresentativeAuthorizationDocument")), fix: authorityByResolution ? "The church resolution or authorisation letter is missing." : "The representative's authority is not confirmed." },
    { key: "numbers", short: "Number missing", label: "Registration or ID number given", ok: has("registrationNumber", "registration_number", "hasRepresentativeIdNumber", "representative_id_number"), fix: "Signed up before numbers were asked. Add it in Edit details from the certificate." },
    { key: "bankProof", short: "Bank proof not confirmed", label: "Bank proof is recent and in the church's name", ok: has("bankProofFreshnessConfirmedAt", "bank_proof_freshness_confirmed_at"), fix: "Confirm the bank proof from the review." },
    { key: "bank", short: "Bank account not confirmed", label: "Bank account confirmed from the bank letter", ok: bankStatus === "verified", fix: !primary ? "No bank account yet. Add the bank details." : bankStatus === "name_mismatch" ? (primary.verificationError || primary.verification_error || "The account is not in the church's name.") : bankStatus === "verification_failed" ? (primary.verificationError || primary.verification_error || "Not confirmed. Press Confirm bank account.") : "Open the bank proof, check the account number and holder, then press Confirm bank account." },
  ];
  const open = checks.filter((c) => !c.ok);
  // openShort: what is still open, in a few words each, for the list (founder 2026-11-20: after "2 to fix" it should say what)
  return { ready: open.length === 0, open: open.length, openShort: open.map((c) => c.short), checks };
}
