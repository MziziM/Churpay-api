import { churchSubscriptionPlanConfig } from "./church-subscriptions.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

function normalize(value) {
  return String(value || "").trim();
}

function normalizeWebBaseUrl(value) {
  const base = normalize(value) || "https://churpay.com";
  return base.replace(/\/+$/, "");
}

function formatMoneyFromCents(cents, currency = "ZAR") {
  const amount = Number(cents || 0) / 100;
  if (!Number.isFinite(amount)) return "R 0.00";
  if (String(currency || "ZAR").toUpperCase() === "ZAR") {
    return `R ${amount.toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
  }
  return `${String(currency || "ZAR").toUpperCase()} ${amount.toFixed(2)}`;
}

function formatDateTime(value) {
  const date = new Date(String(value || ""));
  if (!Number.isFinite(date.getTime())) return "";
  try {
    return new Intl.DateTimeFormat("en-ZA", {
      dateStyle: "medium",
      timeStyle: "short",
      timeZone: "Africa/Johannesburg",
    }).format(date);
  } catch (_err) {
    return date.toISOString();
  }
}

export function buildGrowthSubscriptionConfirmationEmail({
  recipientName = "",
  churchName = "",
  planCode = "GROWTH_MONTHLY",
  amountCents = null,
  currency = "ZAR",
  periodEnd = null,
  paymentReference = "",
  webBaseUrl = "https://churpay.com",
}) {
  const plan = churchSubscriptionPlanConfig(planCode);
  const safeName = normalize(recipientName) || "Church admin";
  const safeChurchName = normalize(churchName) || "Your church";
  const intervalLabel = plan.interval === "year" ? "year" : "month";
  const isChurchPlus = String(plan.code || "").startsWith("CHURCH_PLUS");
  const productLabel = isChurchPlus ? "ChurPay Church+" : "ChurPay Growth";
  const planLabel = isChurchPlus
    ? plan.interval === "year" ? "Church+ Annual" : "Church+ Monthly"
    : plan.interval === "year" ? "Growth Annual" : "Growth Monthly";
  const billedAmount = formatMoneyFromCents(
    Number.isFinite(Number(amountCents)) ? Number(amountCents) : Number(plan.priceCents),
    currency || plan.currency
  );
  const nextBillingDate = formatDateTime(periodEnd);
  const reference = normalize(paymentReference);
  const base = normalizeWebBaseUrl(webBaseUrl);
  const subject = `${productLabel} subscription confirmed (${planLabel})`;
  return buildBrandedInfoEmail({
    subject,
    recipientName: safeName,
    headline: `${productLabel.replace("ChurPay ", "")} Subscription Confirmed`,
    intro: `Your ${productLabel} subscription is active for ${safeChurchName}.`,
    statusPill: "SUBSCRIPTION ACTIVE",
    details: [
      ["Church", safeChurchName],
      ["Plan", planLabel],
      ["Billing", `${billedAmount}/${intervalLabel}`],
      nextBillingDate ? ["Current period ends", nextBillingDate] : null,
      reference ? ["Reference", reference] : null,
    ].filter(Boolean),
    notes: ["Need help? Contact support@churpay.com"],
    actionLabel: "Open Admin Portal",
    actionUrl: `${base}/admin/portal#admin/subscription`,
    webBaseUrl: base,
  });
}
