import { paystackCheckoutChannels } from "../paystack-church.js";
import { makeGatewayError } from "./payment-gateway.js";
import { DEFAULT_PAYMENT_PROVIDER, normalizePaymentProvider } from "./payment-provider-config.js";

const METHOD_ALIASES = Object.freeze({
  paystack: "card",
  paystack_card: "card",
  card_payment: "card",
  instant_eft: "eft",
  bank_eft: "eft",
  paystack_eft: "eft",
  pay_shap: "payshap",
  pay_shap_instant: "payshap",
});

const METHOD_LABELS = Object.freeze({
  card: "Card",
  eft: "Instant EFT",
  payshap: "PayShap",
});

function normalizeToken(value) {
  return String(value || "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
}

function normalizeProvider(value) {
  return normalizePaymentProvider(value, {
    fallback: DEFAULT_PAYMENT_PROVIDER,
    allowUnknown: true,
  });
}

export function normalizeCheckoutPaymentMethod(value, { fallback = null } = {}) {
  const token = normalizeToken(value);
  if (!token) return fallback;
  return METHOD_ALIASES[token] || token;
}

function checkoutChannelsForProvider(provider) {
  const providerKey = normalizeProvider(provider);
  if (providerKey !== "paystack") return [];
  return paystackCheckoutChannels();
}

function makeUnavailableReason(method, provider, channelSet) {
  const providerKey = normalizeProvider(provider);
  if (method === "payshap") return "PayShap is planned, but no PayShap provider is connected yet.";
  if (providerKey !== "paystack") return `${METHOD_LABELS[method] || method} is not available on ${providerKey}.`;
  if (method === "eft" && !channelSet.has("eft")) return "Instant EFT is disabled in the current Paystack checkout channel config.";
  if (method === "card" && !channelSet.has("card")) return "Card checkout is disabled in the current Paystack checkout channel config.";
  return `${METHOD_LABELS[method] || method} is not available yet.`;
}

export function buildCheckoutPaymentMethodCapabilities({ provider = DEFAULT_PAYMENT_PROVIDER } = {}) {
  const providerKey = normalizeProvider(provider);
  const channels = checkoutChannelsForProvider(providerKey);
  const channelSet = new Set(channels);
  const specs = [
    {
      key: "card",
      label: METHOD_LABELS.card,
      provider: "paystack",
      channels: ["card"],
      available: providerKey === "paystack" && channelSet.has("card"),
      recurringSupported: providerKey === "paystack" && channelSet.has("card"),
      savedMethodSupported: providerKey === "paystack" && channelSet.has("card"),
    },
    {
      key: "eft",
      label: METHOD_LABELS.eft,
      provider: "paystack",
      channels: ["eft"],
      available: providerKey === "paystack" && channelSet.has("eft"),
      recurringSupported: false,
      savedMethodSupported: false,
    },
    {
      key: "payshap",
      label: METHOD_LABELS.payshap,
      provider: null,
      channels: [],
      available: false,
      recurringSupported: false,
      savedMethodSupported: false,
    },
  ].map((method) => ({
    ...method,
    unavailableReason: method.available ? null : makeUnavailableReason(method.key, providerKey, channelSet),
  }));

  // Prefer the lower-cost one-time bank rail when it is available. Card remains
  // available and is still required for saved methods and recurring giving.
  const defaultMethod = specs.find((method) => method.key === "eft" && method.available)?.key
    || specs.find((method) => method.available)?.key
    || null;
  return {
    provider: providerKey,
    checkoutChannels: channels,
    defaultMethod,
    methods: specs,
  };
}

export function resolveCheckoutPaymentMethod({ paymentMethod, provider, forceCard = false } = {}) {
  const capabilities = buildCheckoutPaymentMethodCapabilities({ provider });

  if (forceCard) {
    const card = capabilities.methods.find((method) => method.key === "card");
    if (!card || !card.available) {
      throw makeGatewayError(card?.unavailableReason || "Card checkout is not available.", {
        code: "PAYMENT_METHOD_UNAVAILABLE",
        statusCode: 503,
        details: { paymentMethod: "card", provider: capabilities.provider },
      });
    }
    return { key: "card", label: METHOD_LABELS.card, channels: ["card"], requested: normalizeCheckoutPaymentMethod(paymentMethod) };
  }

  const requested = normalizeCheckoutPaymentMethod(paymentMethod, { fallback: null });
  if (!requested) return { key: null, label: "Default checkout", channels: undefined, requested: null };

  const match = capabilities.methods.find((method) => method.key === requested);
  if (!match) {
    throw makeGatewayError("Unsupported payment method. Choose card, EFT, or PayShap.", {
      code: "PAYMENT_METHOD_UNSUPPORTED",
      statusCode: 400,
      details: { paymentMethod: requested },
    });
  }
  if (!match.available) {
    throw makeGatewayError(match.unavailableReason || "Payment method is not available.", {
      code: "PAYMENT_METHOD_UNAVAILABLE",
      statusCode: 503,
      details: { paymentMethod: requested, provider: capabilities.provider },
    });
  }
  return {
    key: match.key,
    label: match.label,
    channels: match.channels,
    requested,
  };
}
