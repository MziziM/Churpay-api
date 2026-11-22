import { db } from "./db.js";
import { keptBanks } from "./paystack-banks-cache.js";

const PAYSTACK_CHURCH_COLUMNS = [
  "payment_provider",
  "paystack_subaccount_code",
  "paystack_connected",
  "paystack_connected_at",
  "paystack_last_connect_attempt_at",
  "paystack_last_connect_status",
  "paystack_last_connect_error",
  "paystack_settlement_bank",
  "paystack_account_last4",
  "paystack_account_name",
  "paystack_disconnected_at",
];

let churchColumnsPromise = null;
let churchBankAccountsTablePromise = null;

function normalize(value) {
  return String(value || "").trim();
}

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).trim().toLowerCase());
}

function paystackSecretKey() {
  return normalize(process.env.PAYSTACK_SECRET_KEY);
}

function paystackApiBase() {
  return normalize(process.env.PAYSTACK_API_BASE_URL) || "https://api.paystack.co";
}

export function paystackSettlementCurrency() {
  return normalize(process.env.PAYSTACK_SETTLEMENT_CURRENCY || process.env.PAYSTACK_CURRENCY || "ZAR").toUpperCase() || "ZAR";
}

export function paystackEnabled() {
  return parseBool(process.env.PAYMENTS_ENABLE_PAYSTACK) || parseBool(process.env.PAYMENT_PROVIDER_ENABLE_PAYSTACK);
}

export function paystackPublicKey() {
  return normalize(process.env.PAYSTACK_PUBLIC_KEY);
}

export function paystackMode() {
  const explicit = normalize(process.env.PAYSTACK_MODE).toLowerCase();
  if (["test", "live"].includes(explicit)) return explicit;
  const secretKey = paystackSecretKey();
  const publicKey = paystackPublicKey();
  if (secretKey.startsWith("sk_test_") || publicKey.startsWith("pk_test_")) return "test";
  if (secretKey.startsWith("sk_live_") || publicKey.startsWith("pk_live_")) return "live";
  return explicit || "unknown";
}

export function paystackTestMode() {
  return paystackMode() === "test";
}

export function paystackAllowMainAccountSettlement() {
  return paystackTestMode() && parseBool(process.env.PAYSTACK_TEST_ALLOW_MAIN_ACCOUNT);
}

export function paystackPlatformPercentageCharge() {
  const pct = Number(process.env.PAYSTACK_PLATFORM_PERCENTAGE_CHARGE ?? 0);
  if (!Number.isFinite(pct) || pct < 0) return 0;
  return Math.min(pct, 100);
}

export function paystackFeeBearer() {
  const raw = normalize(process.env.PAYSTACK_FEE_BEARER).toLowerCase();
  return raw === "account" ? "account" : "subaccount";
}

// Paystack drops Google Pay from a checkout whose channel list does not name it (checked 2026-10-27: our list gave
// card + qr, the same list with "google_pay" gave card + qr + google_pay). It rides on the card, so it goes wherever card does.
function withGooglePay(channels) {
  return channels.includes("card") && !channels.includes("google_pay") ? [...channels, "google_pay"] : channels;
}

export function paystackCheckoutChannels() {
  const configured = String(process.env.PAYSTACK_CHECKOUT_CHANNELS || "")
    .split(",")
    .map((item) => normalize(item).toLowerCase())
    .filter(Boolean);
  if (configured.length) return withGooglePay(configured);
  return withGooglePay([
    "card",
    "apple_pay",
    "bank",
    "bank_transfer",
    "eft",
    "capitec_pay",
    "qr",
    "mobile_money",
    "ussd",
    "payattitude",
  ]);
}

export function paystackHostedGrowthSubscriptionsEnabled() {
  return parseBool(process.env.PAYSTACK_HOSTED_GROWTH_SUBSCRIPTIONS, true);
}

export function hasPaystackSecretKey() {
  return Boolean(paystackSecretKey());
}

export function toPaystackSubunit(amount) {
  const cents = Math.round(Number(amount || 0) * 100);
  return Number.isFinite(cents) ? Math.max(0, cents) : 0;
}

function normalizePaystackCountry(value) {
  const raw = normalize(value).toLowerCase();
  if (!raw) return "south africa";
  if (raw === "za" || raw === "zaf" || raw === "south-africa") return "south africa";
  return raw;
}

async function getChurchColumns() {
  if (!churchColumnsPromise) {
    churchColumnsPromise = db
      .any(
        `
        select column_name
        from information_schema.columns
        where table_schema = 'public' and table_name = 'churches'
        `
      )
      .then((rows) => new Set((rows || []).map((row) => row.column_name)))
      .catch((err) => {
        churchColumnsPromise = null;
        throw err;
      });
  }
  return churchColumnsPromise;
}

export async function hasChurchPaystackColumns() {
  try {
    const columns = await getChurchColumns();
    return PAYSTACK_CHURCH_COLUMNS.every((name) => columns.has(name));
  } catch (_err) {
    return false;
  }
}

async function hasChurchBankAccountsTable() {
  if (!churchBankAccountsTablePromise) {
    churchBankAccountsTablePromise = db
      .oneOrNone(
        `
        select 1
        from information_schema.tables
        where table_schema = 'public' and table_name = 'church_bank_accounts'
        limit 1
        `
      )
      .then(Boolean)
      .catch((err) => {
        churchBankAccountsTablePromise = null;
        throw err;
      });
  }
  return churchBankAccountsTablePromise;
}

export async function listChurchPaystackBankAccountCandidates(churchId) {
  if (!churchId || !(await hasChurchBankAccountsTable())) return [];
  const rows = await db.manyOrNone(
    `
    select
      bank_name as "bankName",
      account_name as "accountName",
      account_number as "accountNumber",
      branch_code as "branchCode",
      account_type as "accountType",
      coalesce(is_primary, false) as "isPrimary",
      verification_status as "verificationStatus",
      verification_provider as "verificationProvider",
      verified_account_name as "verifiedAccountName",
      verified_account_number as "verifiedAccountNumber",
      verified_bank_code as "verifiedBankCode",
      verified_at as "verifiedAt",
      verification_error as "verificationError"
    from church_bank_accounts
    where church_id = $1
    order by coalesce(is_primary, false) desc, created_at asc
    limit 5
    `,
    [churchId]
  );
  return rows.map((row) => {
    const accountNumber = normalize(row?.accountNumber);
    return {
      bankName: normalize(row?.bankName) || null,
      accountName: normalize(row?.accountName) || null,
      accountLast4: accountNumber.slice(-4) || null,
      branchCode: normalize(row?.branchCode) || null,
      accountType: normalize(row?.accountType) || null,
      isPrimary: row?.isPrimary === true,
    };
  });
}

export async function getPrimaryChurchPaystackBankAccount(churchId) {
  if (!churchId || !(await hasChurchBankAccountsTable())) return null;
  return db.oneOrNone(
    `
    select
      bank_name as "bankName",
      account_name as "accountName",
      account_number as "accountNumber",
      branch_code as "branchCode",
      account_type as "accountType",
      coalesce(is_primary, false) as "isPrimary",
      verification_status as "verificationStatus",
      verification_provider as "verificationProvider",
      verified_account_name as "verifiedAccountName",
      verified_account_number as "verifiedAccountNumber",
      verified_bank_code as "verifiedBankCode",
      verified_at as "verifiedAt",
      verification_error as "verificationError"
    from church_bank_accounts
    where church_id = $1
    order by coalesce(is_primary, false) desc, created_at asc
    limit 1
    `,
    [churchId]
  );
}

export async function paystackRequest(path, { method = "GET", body } = {}) {
  const secretKey = paystackSecretKey();
  if (!secretKey) {
    const err = new Error("PAYSTACK_SECRET_KEY is not configured");
    err.code = "PAYSTACK_SECRET_KEY_MISSING";
    err.statusCode = 500;
    throw err;
  }

  const response = await fetch(`${paystackApiBase()}${path}`, {
    method,
    headers: {
      Authorization: `Bearer ${secretKey}`,
      "Content-Type": "application/json",
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await response.text();
  let payload = null;
  try {
    payload = text ? JSON.parse(text) : null;
  } catch (_err) {
    payload = { message: text };
  }

  if (!response.ok || payload?.status === false) {
    const err = new Error(payload?.message || `Paystack request failed (${response.status})`);
    err.code = "PAYSTACK_API_ERROR";
    err.statusCode = response.status || 502;
    err.details = payload;
    throw err;
  }
  return payload;
}

function paystackCurrencyError(err, currency = paystackSettlementCurrency()) {
  const message = normalize(err?.details?.message || err?.message);
  if (!/valid currencies|currency|NGN|GHS|KES|USD/i.test(message)) return null;
  const friendly = new Error(
    `Paystack rejected ${currency} for this verification call. The configured Paystack account must support South Africa/ZAR settlement, and South African bank validation requires the ZA validation flow.`
  );
  friendly.code = "PAYSTACK_CURRENCY_UNSUPPORTED";
  friendly.statusCode = 400;
  friendly.details = err?.details || null;
  return friendly;
}

function normalizePaystackAccountType(value) {
  const raw = normalize(value).toLowerCase();
  if (/business|company|church|ministry|npc|npo|trust/.test(raw)) return "business";
  if (/personal|individual/.test(raw)) return "personal";
  return "business";
}

function requirePaystackZaValidationDocument() {
  const err = new Error(
    "Paystack South Africa bank verification needs the account holder name plus a business registration number or representative ID/passport number. Review the KYB bank proof and document pack before activating settlement."
  );
  err.code = "PAYSTACK_ZA_DOCUMENT_REQUIRED";
  err.statusCode = 400;
  throw err;
}

export async function createPaystackSubaccount({
  businessName,
  settlementBank,
  accountNumber,
  percentageCharge,
  description,
  primaryContactEmail,
  primaryContactName,
  primaryContactPhone,
  metadata,
}) {
  const mainAccountPercentageCharge = Number(percentageCharge ?? paystackPlatformPercentageCharge());
  const body = {
    business_name: normalize(businessName),
    settlement_bank: normalize(settlementBank),
    account_number: normalize(accountNumber),
    percentage_charge: Number.isFinite(mainAccountPercentageCharge) ? Math.min(Math.max(mainAccountPercentageCharge, 0), 100) : 0,
  };
  if (description) body.description = normalize(description);
  if (primaryContactEmail) body.primary_contact_email = normalize(primaryContactEmail);
  if (primaryContactName) body.primary_contact_name = normalize(primaryContactName);
  if (primaryContactPhone) body.primary_contact_phone = normalize(primaryContactPhone);
  if (metadata) body.metadata = typeof metadata === "string" ? metadata : JSON.stringify(metadata);

  if (!body.business_name) throw Object.assign(new Error("businessName is required"), { statusCode: 400 });
  if (!body.settlement_bank) throw Object.assign(new Error("settlementBank is required"), { statusCode: 400 });
  if (!body.account_number) throw Object.assign(new Error("accountNumber is required"), { statusCode: 400 });
  if (!Number.isFinite(body.percentage_charge) || body.percentage_charge < 0 || body.percentage_charge > 100) {
    throw Object.assign(new Error("percentageCharge must be between 0 and 100"), { statusCode: 400 });
  }

  try {
    const result = await paystackRequest("/subaccount", { method: "POST", body });
    return result?.data || null;
  } catch (err) {
    const friendly = paystackCurrencyError(err);
    if (friendly) throw friendly;
    throw err;
  }
}

export async function createPaystackPlan({
  name,
  amountCents,
  interval = "monthly",
  currency = "ZAR",
  description,
  invoiceLimit = null,
} = {}) {
  const body = {
    name: normalize(name),
    amount: Math.max(0, Math.trunc(Number(amountCents || 0))),
    interval: normalize(interval).toLowerCase(),
    currency: normalize(currency || "ZAR").toUpperCase() || "ZAR",
  };
  const safeInvoiceLimit = Math.trunc(Number(invoiceLimit || 0));
  if (description) body.description = normalize(description);
  if (Number.isFinite(safeInvoiceLimit) && safeInvoiceLimit > 0) body.invoice_limit = safeInvoiceLimit;
  if (!body.name) throw Object.assign(new Error("name is required"), { statusCode: 400 });
  if (!body.amount) throw Object.assign(new Error("amountCents is required"), { statusCode: 400 });
  if (!body.interval) throw Object.assign(new Error("interval is required"), { statusCode: 400 });

  const result = await paystackRequest("/plan", { method: "POST", body });
  return result?.data || null;
}

export async function fetchPaystackSubscription(subscriptionCode) {
  const code = normalize(subscriptionCode);
  if (!code) throw Object.assign(new Error("subscriptionCode is required"), { statusCode: 400 });
  const result = await paystackRequest(`/subscription/${encodeURIComponent(code)}`);
  return result?.data || null;
}

export async function disablePaystackSubscription({ subscriptionCode, emailToken } = {}) {
  const code = normalize(subscriptionCode);
  const token = normalize(emailToken);
  if (!code) throw Object.assign(new Error("subscriptionCode is required"), { statusCode: 400 });
  if (!token) throw Object.assign(new Error("Paystack subscription email token is required"), { statusCode: 400 });
  const result = await paystackRequest("/subscription/disable", {
    method: "POST",
    body: { code, token },
  });
  return result?.data || result || null;
}

export async function disablePaystackSubscriptionByCode(subscriptionCode) {
  const subscription = await fetchPaystackSubscription(subscriptionCode);
  const emailToken = normalize(subscription?.email_token || subscription?.emailToken);
  if (!emailToken) {
    const err = new Error("Paystack did not return the subscription email token needed to cancel renewals.");
    err.code = "PAYSTACK_SUBSCRIPTION_TOKEN_MISSING";
    err.statusCode = 502;
    err.details = { subscriptionCode };
    throw err;
  }
  return disablePaystackSubscription({ subscriptionCode, emailToken });
}

// The list is kept for 12 hours and outlives a Paystack outage (paystack-banks-cache.js, 2026-11-22).
export async function listPaystackBanks({ country = "south africa", perPage = 100 } = {}) {
  const params = new URLSearchParams();
  params.set("country", normalizePaystackCountry(country));
  params.set("perPage", String(Math.min(Math.max(Number(perPage || 100), 1), 100)));
  const key = params.toString();
  return keptBanks({ key, fetchBanks: async () => listFromPaystack(await paystackRequest(`/bank?${key}`)) });
}
function listFromPaystack(result) {
  return Array.isArray(result?.data)
    ? result.data.map((bank) => ({
        id: bank?.id || null,
        name: normalize(bank?.name),
        slug: normalize(bank?.slug) || null,
        code: normalize(bank?.code),
        longCode: normalize(bank?.longcode || bank?.longCode) || null,
        country: normalize(bank?.country) || null,
        currency: normalize(bank?.currency) || null,
        type: normalize(bank?.type) || null,
      }))
    : [];
}

// Paystack charges Churpay's balance for every South African account check (/bank/validate). The founder does not want
// Paystack checking accounts (2026-10-03: "I don't want Paystack to verify accounts"): off unless
// PAYSTACK_ZA_ACCOUNT_VALIDATION is switched on. With it off the owner confirms the account from the church's bank letter,
// and Churpay still requires the account to be in the church's name (settlement-kyb, free).
export function paystackZaAccountValidationEnabled() {
  return ["1", "true", "yes", "on"].includes(String(process.env.PAYSTACK_ZA_ACCOUNT_VALIDATION || "").trim().toLowerCase());
}

export async function resolvePaystackBankAccount({
  accountNumber,
  bankCode,
  currency = paystackSettlementCurrency(),
  accountName,
  accountType,
  documentType,
  documentNumber,
} = {}) {
  const safeAccountNumber = normalize(accountNumber).replace(/\s+/g, "");
  const safeBankCode = normalize(bankCode);
  const safeCurrency = normalize(currency || paystackSettlementCurrency()).toUpperCase() || "ZAR";
  if (!safeAccountNumber) throw Object.assign(new Error("accountNumber is required"), { statusCode: 400 });
  if (!safeBankCode) throw Object.assign(new Error("bankCode is required"), { statusCode: 400 });

  if (safeCurrency === "ZAR" && !paystackZaAccountValidationEnabled()) {
    // no Paystack call, no charge: the details stand as the church gave them, confirmed by the owner from the bank letter
    return {
      accountNumber: safeAccountNumber,
      accountName: normalize(accountName),
      bankCode: safeBankCode,
      currency: safeCurrency,
      verified: true,
      accountHolderMatch: true,
      validatedByPaystack: false,
      verificationMessage: "Confirmed by Churpay from the church's bank letter",
    };
  }

  if (safeCurrency === "ZAR") {
    const safeAccountName = normalize(accountName);
    const safeDocumentType = normalize(documentType);
    const safeDocumentNumber = normalize(documentNumber);
    if (!safeAccountName || !safeDocumentType || !safeDocumentNumber) {
      requirePaystackZaValidationDocument();
    }
    const body = {
      bank_code: safeBankCode,
      country_code: "ZA",
      account_number: safeAccountNumber,
      account_name: safeAccountName,
      account_type: normalizePaystackAccountType(accountType),
      document_type: safeDocumentType,
      document_number: safeDocumentNumber,
    };
    const result = await paystackRequest("/bank/validate", { method: "POST", body });
    const data = result?.data || {};
    if (data?.verified === false || data?.accountHolderMatch === false) {
      const err = new Error(data?.verificationMessage || result?.message || "Paystack could not verify this South African bank account.");
      err.code = "PAYSTACK_BANK_ACCOUNT_NOT_VERIFIED";
      err.statusCode = 409;
      err.details = data;
      throw err;
    }
    return {
      accountNumber: safeAccountNumber,
      accountName: safeAccountName,
      bankCode: safeBankCode,
      currency: safeCurrency,
      verified: data?.verified ?? true,
      accountHolderMatch: data?.accountHolderMatch ?? true,
      verificationMessage: data?.verificationMessage || result?.message || null,
    };
  }

  const params = new URLSearchParams();
  params.set("account_number", safeAccountNumber);
  params.set("bank_code", safeBankCode);
  params.set("currency", safeCurrency);
  let result = null;
  try {
    result = await paystackRequest(`/bank/resolve?${params.toString()}`);
  } catch (err) {
    const friendly = paystackCurrencyError(err, safeCurrency);
    if (friendly) throw friendly;
    throw err;
  }
  const data = result?.data || {};
  return {
    accountNumber: normalize(data?.account_number || safeAccountNumber),
    accountName: normalize(data?.account_name),
    bankCode: safeBankCode,
    currency: safeCurrency,
  };
}

export async function getChurchPaystackStatus(churchId) {
  const storageReady = await hasChurchPaystackColumns();
  if (!storageReady) {
    return {
      storageReady: false,
      enabled: paystackEnabled(),
      mode: paystackMode(),
      testMode: paystackTestMode(),
      secretConfigured: hasPaystackSecretKey(),
      publicKeyConfigured: Boolean(paystackPublicKey()),
      mainAccountTestCheckoutEnabled: paystackAllowMainAccountSettlement(),
      checkoutChannels: paystackCheckoutChannels(),
      connected: false,
      subaccountCode: "",
    };
  }

  const row = churchId
    ? await db.oneOrNone(
        `
        select
          payment_provider,
          paystack_subaccount_code,
          paystack_connected,
          paystack_connected_at,
          paystack_last_connect_attempt_at,
          paystack_last_connect_status,
          paystack_last_connect_error,
          paystack_settlement_bank,
          paystack_account_last4,
          paystack_account_name,
          paystack_disconnected_at
        from churches
        where id=$1
        limit 1
        `,
        [churchId]
      )
    : null;

  const subaccountCode = normalize(row?.paystack_subaccount_code);
  return {
    storageReady: true,
    enabled: paystackEnabled(),
    mode: paystackMode(),
    testMode: paystackTestMode(),
    secretConfigured: hasPaystackSecretKey(),
    publicKeyConfigured: Boolean(paystackPublicKey()),
    mainAccountTestCheckoutEnabled: paystackAllowMainAccountSettlement(),
    checkoutChannels: paystackCheckoutChannels(),
    connected: Boolean(row?.paystack_connected && subaccountCode),
    activeProvider: "paystack",
    subaccountCode,
    connectedAt: row?.paystack_connected_at || null,
    lastAttemptAt: row?.paystack_last_connect_attempt_at || null,
    lastAttemptStatus: normalize(row?.paystack_last_connect_status) || null,
    lastAttemptError: normalize(row?.paystack_last_connect_error) || null,
    settlementBank: normalize(row?.paystack_settlement_bank) || null,
    accountLast4: normalize(row?.paystack_account_last4) || null,
    accountName: normalize(row?.paystack_account_name) || null,
    disconnectedAt: row?.paystack_disconnected_at || null,
    bankAccountCandidates: await listChurchPaystackBankAccountCandidates(churchId),
  };
}

export async function resolveChurchPaystackSubaccount(churchId) {
  if (!churchId || !(await hasChurchPaystackColumns())) return null;
  const row = await db.oneOrNone(
    `
    select paystack_subaccount_code, paystack_connected
    from churches
    where id=$1
    limit 1
    `,
    [churchId]
  );
  const code = normalize(row?.paystack_subaccount_code);
  if (!row?.paystack_connected || !code) return null;
  return { subaccountCode: code };
}

async function recordPaystackConnectAttempt({ churchId, status = "failed", error = "" }) {
  if (!churchId || !(await hasChurchPaystackColumns())) return;
  const safeStatus = ["connected", "failed", "disconnected"].includes(normalize(status).toLowerCase())
    ? normalize(status).toLowerCase()
    : "failed";
  await db.none(
    `
    update churches
    set
      paystack_last_connect_attempt_at=now(),
      paystack_last_connect_status=$2,
      paystack_last_connect_error=$3
    where id=$1
    `,
    [churchId, safeStatus, normalize(error).slice(0, 1000) || null]
  );
}

export async function connectChurchPaystackSubaccount({
  churchId,
  businessName,
  settlementBank,
  accountNumber,
  percentageCharge,
  primaryContactEmail,
  primaryContactName,
  primaryContactPhone,
}) {
  if (!paystackEnabled()) {
    const err = new Error("Paystack is disabled. Set PAYMENT_PROVIDER_ENABLE_PAYSTACK=1 first.");
    err.code = "PAYSTACK_DISABLED";
    err.statusCode = 503;
    throw err;
  }
  if (!(await hasChurchPaystackColumns())) {
    const err = new Error("Paystack church storage is not ready. Run migrations and retry.");
    err.code = "PAYSTACK_STORAGE_NOT_READY";
    err.statusCode = 503;
    throw err;
  }

  try {
    const subaccount = await createPaystackSubaccount({
      businessName,
      settlementBank,
      accountNumber,
      percentageCharge: 0,
      primaryContactEmail,
      primaryContactName,
      primaryContactPhone,
      metadata: { churchId },
    });
    const subaccountCode = normalize(subaccount?.subaccount_code);
    if (!subaccountCode) throw new Error("Paystack did not return a subaccount code.");

    await db.none(
      `
      update churches
      set
        payment_provider='paystack',
        paystack_subaccount_code=$2,
        paystack_connected=true,
        paystack_connected_at=now(),
        paystack_last_connect_attempt_at=now(),
        paystack_last_connect_status='connected',
        paystack_last_connect_error=null,
        paystack_settlement_bank=$3,
        paystack_account_last4=$4,
        paystack_account_name=$5,
        paystack_disconnected_at=null
      where id=$1
      `,
      [
        churchId,
        subaccountCode,
        normalize(subaccount?.settlement_bank || settlementBank) || null,
        normalize(accountNumber).slice(-4) || null,
        normalize(subaccount?.account_name) || null,
      ]
    );

    return { ok: true, subaccount };
  } catch (err) {
    await recordPaystackConnectAttempt({ churchId, status: "failed", error: err?.message || err });
    throw err;
  }
}

/** Connect a freshly approved church, using the verified bank account approval has just copied onto it.
 *  Never throws: approval must not fail because Paystack is down or rejects the account. When it cannot
 *  connect, the church stays unconnected and both portals keep saying so, which is the safety net. */
export async function autoConnectChurchPaystackAfterApproval({ churchId, churchName, contactEmail, contactName, contactPhone }) {
  if (!churchId) return { connected: false, reason: "no church" };
  try {
    if (!paystackEnabled()) return { connected: false, reason: "Paystack is disabled on this server" };
    if (!(await hasChurchPaystackColumns())) return { connected: false, reason: "Paystack church storage is not ready" };
    const existing = await resolveChurchPaystackSubaccount(churchId);
    if (existing?.subaccountCode) return { connected: true, reason: "already connected" };

    // A practice church must never get a real settlement account pointed at a real bank.
    const columns = await getChurchColumns().catch(() => new Set());
    if (columns.has("is_demo")) {
      const demo = await db.oneOrNone("select coalesce(is_demo, false) as is_demo from churches where id=$1", [churchId]);
      if (demo?.is_demo) return { connected: false, reason: "demo church: left unconnected on purpose" };
    }

    const bank = await getPrimaryChurchPaystackBankAccount(churchId);
    const settlementBank = normalize(bank?.branchCode || bank?.bankName);
    const accountNumber = normalize(bank?.accountNumber);
    if (!settlementBank || !accountNumber) return { connected: false, reason: "no primary bank account on the church" };
    if (String(bank?.verificationStatus || "").toLowerCase() !== "verified") {
      return { connected: false, reason: "primary bank account is not verified" };
    }

    await connectChurchPaystackSubaccount({
      churchId,
      businessName: normalize(churchName || bank?.accountName),
      settlementBank,
      accountNumber,
      primaryContactEmail: normalize(contactEmail),
      primaryContactName: normalize(contactName),
      primaryContactPhone: normalize(contactPhone),
    });
    return { connected: true, reason: "connected on approval" };
  } catch (err) {
    const reason = err?.message || String(err);
    console.warn("[paystack/auto-connect] church", churchId, "not connected:", reason);
    await recordPaystackConnectAttempt({ churchId, status: "failed", error: reason }).catch(() => {});
    return { connected: false, reason };
  }
}

export async function disconnectChurchPaystackSubaccount(churchId) {
  if (!churchId || !(await hasChurchPaystackColumns())) return { ok: true };
  await db.none(
    `
    update churches
    set
      payment_provider='paystack',
      paystack_connected=false,
      paystack_disconnected_at=now(),
      paystack_last_connect_attempt_at=now(),
      paystack_last_connect_status='disconnected',
      paystack_last_connect_error=null
    where id=$1
    `,
    [churchId]
  );
  return { ok: true };
}

// ── Branch bank accounts (branches stage 3, founder 2026-09-24) ─────────────────────────────────────────────────
// A branch that banks separately has its own Paystack subaccount; gifts tagged with that branch settle there.

/** The settlement account for one payment: its branch's own account when the branch has one, else null. */
export async function resolveBranchPaystackSubaccountForIntent(providerIntentRef) {
  const ref = normalize(providerIntentRef);
  if (!ref) return null;
  try {
    const row = await db.oneOrNone(
      `select c.paystack_subaccount_code as code, c.id as "campusId"
         from payment_intents pi
         join church_campuses c on c.id = pi.campus_id and c.church_id = pi.church_id
        where (pi.m_payment_id = $1 or pi.provider_intent_ref = $1)
          and c.paystack_connected and nullif(btrim(c.paystack_subaccount_code), '') is not null
        limit 1`,
      [ref]
    );
    return row?.code ? { subaccountCode: normalize(row.code), campusId: row.campusId } : null;
  } catch (err) {
    // never block a gift over this: it settles to the church's account instead
    if (err?.code !== "42703" && err?.code !== "42P01") console.error("[paystack] branch account lookup failed", err?.message || err);
    return null;
  }
}

/** Remember which account a payment settles to, so payouts are matched to the right account's gifts. */
export async function recordIntentSettlementAccount(providerIntentRef, subaccountCode) {
  const ref = normalize(providerIntentRef);
  const code = normalize(subaccountCode);
  if (!ref || !code) return;
  await db.none(
    `update payment_intents set metadata = coalesce(metadata, '{}'::jsonb) || jsonb_build_object('settlementSubaccount', $2::text)
      where m_payment_id = $1 or provider_intent_ref = $1`,
    [ref, code]
  ).catch(() => {});
}

export async function connectBranchPaystackSubaccount({ churchId, campusId, businessName, settlementBank, accountNumber, primaryContactEmail, primaryContactName, primaryContactPhone }) {
  if (!paystackEnabled()) {
    throw Object.assign(new Error("Paystack is disabled. Set PAYMENT_PROVIDER_ENABLE_PAYSTACK=1 first."), { code: "PAYSTACK_DISABLED", statusCode: 503 });
  }
  const subaccount = await createPaystackSubaccount({
    businessName,
    settlementBank,
    accountNumber,
    percentageCharge: 0,
    primaryContactEmail,
    primaryContactName,
    primaryContactPhone,
    metadata: { churchId, campusId },
  });
  const code = normalize(subaccount?.subaccount_code);
  if (!code) throw new Error("Paystack did not return a subaccount code.");
  const row = await db.one(
    `update church_campuses
        set paystack_subaccount_code = $3, paystack_connected = true, paystack_connected_at = now(),
            paystack_settlement_bank = $4, paystack_account_last4 = $5, paystack_account_name = $6, updated_at = now()
      where id = $1 and church_id = $2
      returning id`,
    [campusId, churchId, code, normalize(subaccount?.settlement_bank || settlementBank) || null, normalize(accountNumber).slice(-4) || null, normalize(subaccount?.account_name) || null]
  );
  return { campusId: row.id, subaccount };
}

export async function disconnectBranchPaystackSubaccount(churchId, campusId) {
  await db.none(
    `update church_campuses set paystack_connected = false, updated_at = now() where id = $1 and church_id = $2`,
    [campusId, churchId]
  );
}
