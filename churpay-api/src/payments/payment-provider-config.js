const TRUE_TOKENS = new Set(["1", "true", "yes", "on"]);

export const DEFAULT_PAYMENT_PROVIDER = "paystack";
export const KNOWN_PAYMENT_PROVIDERS = Object.freeze(["payfast", "paystack", "peach", "ozow"]);
export const RETIRED_PAYMENT_PROVIDERS = Object.freeze(["payfast"]);

const ENABLEMENT_ENV_KEYS = Object.freeze({
  paystack: ["PAYMENTS_ENABLE_PAYSTACK", "PAYMENT_PROVIDER_ENABLE_PAYSTACK"],
  peach: ["PAYMENTS_ENABLE_PEACH", "PAYMENT_PROVIDER_ENABLE_PEACH"],
  ozow: ["PAYMENTS_ENABLE_OZOW", "PAYMENT_PROVIDER_ENABLE_OZOW"],
});

function parseBool(value) {
  return TRUE_TOKENS.has(String(value || "").trim().toLowerCase());
}

export function normalizePaymentProvider(value, { fallback = DEFAULT_PAYMENT_PROVIDER, allowUnknown = false } = {}) {
  const token = String(value || "")
    .trim()
    .toLowerCase();
  const fallbackToken =
    fallback == null
      ? null
      : String(fallback || "")
          .trim()
          .toLowerCase() || null;

  if (!token) return fallbackToken;
  if (RETIRED_PAYMENT_PROVIDERS.includes(token)) return fallbackToken;
  if (allowUnknown || KNOWN_PAYMENT_PROVIDERS.includes(token)) return token;
  return fallbackToken;
}

export function isPaymentProviderKnown(value) {
  const normalized = normalizePaymentProvider(value, { fallback: null, allowUnknown: true });
  return normalized != null && KNOWN_PAYMENT_PROVIDERS.includes(normalized);
}

export function isPaymentProviderRetired(value) {
  const token = String(value || "")
    .trim()
    .toLowerCase();
  return RETIRED_PAYMENT_PROVIDERS.includes(token);
}

export function isPaymentProviderEnabled(value, { env = process.env } = {}) {
  if (isPaymentProviderRetired(value)) return false;
  const normalized = normalizePaymentProvider(value, { fallback: null, allowUnknown: true });
  if (!normalized) return false;
  if (normalized === DEFAULT_PAYMENT_PROVIDER) return true;
  if (!isPaymentProviderKnown(normalized)) return false;
  const flags = ENABLEMENT_ENV_KEYS[normalized] || [];
  return flags.some((flag) => parseBool(env?.[flag]));
}

export function listEnabledPaymentProviders({ env = process.env } = {}) {
  return KNOWN_PAYMENT_PROVIDERS.filter((provider) => isPaymentProviderEnabled(provider, { env }));
}

export function strictProviderRoutingEnabled({ env = process.env } = {}) {
  return parseBool(env?.PAYMENT_PROVIDER_STRICT) || parseBool(env?.PAYMENTS_STRICT_PROVIDER_ROUTING);
}
