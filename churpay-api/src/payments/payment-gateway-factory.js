import { db } from "../db.js";
import { PaystackGateway } from "./paystack-gateway.js";
import { PeachGateway } from "./peach-gateway.js";
import { OzowGateway } from "./ozow-gateway.js";
import { paystackAllowMainAccountSettlement } from "../paystack-church.js";
import {
  DEFAULT_PAYMENT_PROVIDER,
  isPaymentProviderEnabled,
  isPaymentProviderKnown,
  isPaymentProviderRetired,
  normalizePaymentProvider,
  strictProviderRoutingEnabled,
} from "./payment-provider-config.js";

let hasPaymentProviderColumnPromise = null;
const gatewayCache = new Map();
const providerFallbackWarnings = new Set();

function providerSelectionError(provider, message, { code = "PAYMENT_PROVIDER_DISABLED" } = {}) {
  const err = new Error(message);
  err.code = code;
  err.statusCode = 503;
  err.provider = provider;
  return err;
}

function resolveEnabledProvider(provider, { context = "runtime", strict = strictProviderRoutingEnabled() } = {}) {
  if (isPaymentProviderRetired(provider)) {
    if (strict) {
      throw providerSelectionError(
        String(provider || "").trim().toLowerCase(),
        "PayFast has been retired. ChurPay now processes payments through Paystack.",
        { code: "PAYMENT_PROVIDER_RETIRED" }
      );
    }
    return DEFAULT_PAYMENT_PROVIDER;
  }
  const normalized = normalizePaymentProvider(provider, {
    fallback: DEFAULT_PAYMENT_PROVIDER,
    allowUnknown: true,
  });
  if (isPaymentProviderKnown(normalized) && isPaymentProviderEnabled(normalized)) {
    return normalized;
  }

  if (strict) {
    if (!isPaymentProviderKnown(normalized)) {
      throw providerSelectionError(
        normalized,
        `Unsupported payment provider '${normalized}'. Set payment_provider to paystack or enable a supported provider.`,
        { code: "PAYMENT_PROVIDER_UNSUPPORTED" }
      );
    }
    throw providerSelectionError(
      normalized,
      `Payment provider '${normalized}' is disabled in this environment. Enable its feature flag or switch back to paystack.`
    );
  }

  const warningKey = `${context}:${normalized}`;
  if (!providerFallbackWarnings.has(warningKey)) {
    providerFallbackWarnings.add(warningKey);
    console.warn(
      `[payment-gateway-factory] provider '${normalized}' is unavailable in context '${context}', falling back to '${DEFAULT_PAYMENT_PROVIDER}'`
    );
  }
  return DEFAULT_PAYMENT_PROVIDER;
}

async function hasChurchPaymentProviderColumn() {
  if (!hasPaymentProviderColumnPromise) {
    hasPaymentProviderColumnPromise = db
      .one(
        `
        select exists (
          select 1
          from information_schema.columns
          where table_schema = 'public' and table_name = 'churches' and column_name = 'payment_provider'
        ) as ok
        `
      )
      .then((row) => Boolean(row?.ok))
      .catch((err) => {
        hasPaymentProviderColumnPromise = null;
        throw err;
      });
  }
  return hasPaymentProviderColumnPromise;
}

async function resolveProviderForChurch(churchId, providerHint) {
  const normalizedHint = normalizePaymentProvider(providerHint, { fallback: null, allowUnknown: true });
  if (normalizedHint) return resolveEnabledProvider(normalizedHint, { context: "provider_hint" });

  if (!churchId) {
    return resolveEnabledProvider(process.env.DEFAULT_PAYMENT_PROVIDER || DEFAULT_PAYMENT_PROVIDER, { context: "default_no_church" });
  }
  if (!(await hasChurchPaymentProviderColumn())) {
    return resolveEnabledProvider(process.env.DEFAULT_PAYMENT_PROVIDER || DEFAULT_PAYMENT_PROVIDER, { context: "default_no_column" });
  }

  const row = await db.oneOrNone(
    `
    select
      payment_provider as provider,
      coalesce(paystack_connected, false) as "paystackConnected",
      paystack_subaccount_code as "paystackSubaccountCode"
    from churches
    where id=$1
    limit 1
    `,
    [churchId]
  );
  const envDefault = normalizePaymentProvider(process.env.DEFAULT_PAYMENT_PROVIDER || DEFAULT_PAYMENT_PROVIDER, {
    fallback: DEFAULT_PAYMENT_PROVIDER,
    allowUnknown: true,
  });
  if (envDefault === "paystack" && paystackAllowMainAccountSettlement()) {
    return resolveEnabledProvider("paystack", { context: `church:${churchId}:paystack_test_override` });
  }
  if (
    envDefault === "paystack" &&
    row?.paystackConnected &&
    String(row?.paystackSubaccountCode || "").trim()
  ) {
    return resolveEnabledProvider("paystack", { context: `church:${churchId}:paystack_default` });
  }
  return resolveEnabledProvider(row?.provider || process.env.DEFAULT_PAYMENT_PROVIDER || DEFAULT_PAYMENT_PROVIDER, {
    context: `church:${churchId}`,
  });
}

function getGatewayInstance(provider, options = {}) {
  const normalizedProvider = resolveEnabledProvider(provider, {
    context: "direct_provider",
    strict: options.strict,
  });
  if (gatewayCache.has(normalizedProvider)) {
    return gatewayCache.get(normalizedProvider);
  }
  let gateway = null;
  if (normalizedProvider === "paystack") {
    gateway = new PaystackGateway();
  } else if (normalizedProvider === "peach") {
    gateway = new PeachGateway();
  } else if (normalizedProvider === "ozow") {
    gateway = new OzowGateway();
  } else {
    throw providerSelectionError(normalizedProvider, `Unsupported payment provider '${normalizedProvider}'.`, {
      code: "PAYMENT_PROVIDER_UNSUPPORTED",
    });
  }
  gatewayCache.set(normalizedProvider, gateway);
  return gateway;
}

export const PaymentGatewayFactory = {
  async get(churchId, options = {}) {
    const provider = await resolveProviderForChurch(churchId, options.providerHint);
    return getGatewayInstance(provider);
  },
  async resolveProvider(churchId, options = {}) {
    return resolveProviderForChurch(churchId, options.providerHint);
  },
  getByProvider(provider, options = {}) {
    const strict = typeof options.strict === "boolean" ? options.strict : true;
    return getGatewayInstance(provider, { strict });
  },
};

export default PaymentGatewayFactory;
