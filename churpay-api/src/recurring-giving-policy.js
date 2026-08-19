function normalize(value) {
  return String(value || "").trim();
}

export function paystackEventLooksPaid(event) {
  const status = normalize(event?.status).toLowerCase();
  const type = normalize(event?.type).toUpperCase();
  return status === "paid" || type === "PAYMENT_COMPLETED";
}

export function paystackEventLooksFailed(event) {
  const status = normalize(event?.status).toLowerCase();
  const type = normalize(event?.type).toUpperCase();
  return status === "failed" || status === "cancelled" || type === "PAYMENT_FAILED" || type === "PAYMENT_CANCELLED";
}

/**
 * Decide whether this billing cycle may call Paystack chargeAuthorization again.
 * Existing intents for the same recurring_giving_id + cycle must be verified first.
 * Returns: skip | apply | wait | charge
 */
export function decideRecurringChargeAction({ existingIntent, verifiedEvent, verifyError } = {}) {
  if (!existingIntent) return "charge";
  const intentStatus = normalize(existingIntent.status).toUpperCase();
  if (intentStatus === "PAID") return "skip";
  if (paystackEventLooksPaid(verifiedEvent)) return "apply";
  if (paystackEventLooksFailed(verifiedEvent)) return "charge";
  if (verifyError) return "wait";
  if (intentStatus === "PENDING") return "wait";
  if (intentStatus === "FAILED") return "charge";
  return "wait";
}
