import {
  DEFAULT_PAYMENT_PROVIDER,
  isPaymentProviderEnabled,
  isPaymentProviderKnown,
  normalizePaymentProvider,
} from "./payment-provider-config.js";

function normalizeProvider(value) {
  return normalizePaymentProvider(value, {
    fallback: DEFAULT_PAYMENT_PROVIDER,
    allowUnknown: true,
  });
}

function providerDisabledError(provider) {
  const err = new Error(
    `Payment provider '${provider}' is disabled in this environment. Enable its feature flag before connecting credentials.`
  );
  err.code = "PAYMENT_PROVIDER_DISABLED";
  err.statusCode = 503;
  return err;
}

function providerNotImplementedError(provider) {
  const err = new Error(
    `Payment provider '${provider}' credential onboarding is not implemented here. Use the Paystack setup flow.`
  );
  err.code = "PAYMENT_PROVIDER_NOT_IMPLEMENTED";
  err.statusCode = 501;
  return err;
}

function unsupportedProviderError(provider) {
  const err = new Error(`Unsupported payment provider: ${provider}`);
  err.code = "PAYMENT_PROVIDER_UNSUPPORTED";
  err.statusCode = 400;
  return err;
}

export async function connectChurchPaymentProviderCredentials({
  provider = "paystack",
  churchId,
  merchantId,
  merchantKey,
  passphrase = "",
}) {
  const normalizedProvider = normalizeProvider(provider);
  if (!isPaymentProviderKnown(normalizedProvider)) throw unsupportedProviderError(normalizedProvider);
  if (!isPaymentProviderEnabled(normalizedProvider)) throw providerDisabledError(normalizedProvider);
  throw providerNotImplementedError(normalizedProvider);
}

export async function validatePaymentProviderConnection({
  provider = "paystack",
  churchId,
  merchantId,
  merchantKey,
  passphrase = "",
}) {
  const normalizedProvider = normalizeProvider(provider);
  if (!isPaymentProviderKnown(normalizedProvider)) throw unsupportedProviderError(normalizedProvider);
  if (!isPaymentProviderEnabled(normalizedProvider)) throw providerDisabledError(normalizedProvider);
  throw providerNotImplementedError(normalizedProvider);
}
