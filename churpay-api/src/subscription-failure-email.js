import { buildBrandedInfoEmail, formatEmailDateTime } from "./email-branding.js";

export function subscriptionFailureEmailKey(row) {
  return `EMAIL:SUBSCRIPTION_FAILED:${row.church_id}:${new Date(row.past_due_at).toISOString()}:${Number(row.renewal_retry_count || 0)}:${row.audience}:${row.email.toLowerCase()}`;
}

export function buildSubscriptionFailureEmail(row, { portalBase = "https://api.churpay.com" } = {}) {
  const superAdmin = row.audience === "super";
  const amount = new Intl.NumberFormat("en-ZA", { style: "currency", currency: row.currency || "ZAR" }).format(Number(row.amount_cents) / 100);
  const retry = row.renewal_next_retry_at ? formatEmailDateTime(row.renewal_next_retry_at) : "No further automatic retry scheduled";
  return {
    to: row.email,
    ...buildBrandedInfoEmail({
      subject: `Subscription payment failed — ${row.church_name}`,
      recipientName: superAdmin ? "Super admin" : row.recipient_name || "Church admin",
      headline: "Subscription payment failed",
      intro: superAdmin ? `The subscription payment for ${row.church_name} was unsuccessful.` : `We could not collect your ${row.church_name} subscription payment. Please sign in to pay the outstanding subscription.`,
      statusPill: "PAYMENT REQUIRED",
      accent: "red",
      details: [
        ["Church", row.church_name],
        ["Amount due", amount],
        ["Payment due", formatEmailDateTime(row.current_period_end || row.past_due_at)],
        ["Reason", row.renewal_last_retry_error || "The payment was not completed. Check your available funds and payment details."],
        ["Next automatic retry", retry],
        ["Grace period ends", formatEmailDateTime(row.grace_ends_at)],
      ],
      notes: [superAdmin ? "Review the church’s subscription in the super admin portal." : "Sign in with your church admin account. Payment is only taken when you choose to pay.", "A confirmed payment clears the outstanding balance and stops further retries for this billing period."],
      actionLabel: superAdmin ? "Review failed subscription" : "Pay subscription",
      actionUrl: `${portalBase.replace(/\/+$/, "")}${superAdmin ? `/super/churches/${encodeURIComponent(row.church_id)}` : "/admin/setup?tab=settings#growthSubscriptionCard"}`,
    }),
  };
}
