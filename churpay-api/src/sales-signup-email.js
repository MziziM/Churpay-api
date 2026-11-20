// A sign-up is the rep's win (founder 2026-11-20: "i want to make it special for sales rep everytime we get a sign up by
// send email to them"). The moment a church signs up on churpay.com, the rep whose church it is gets this email: the
// church's name large, which sign-up of theirs it is this month, and a button to the church in the CRM.
// The words live here so they can be tested without a database.

/** Set by the CRM routes; the public sign-up route calls it so the email goes at once, not when someone opens the CRM. */
export const salesSignupHook = { run: null };

export const ordinal = (n) => {
  const v = Math.max(1, Math.floor(Number(n) || 1));
  const tens = v % 100;
  const end = tens >= 11 && tens <= 13 ? "th" : { 1: "st", 2: "nd", 3: "rd" }[v % 10] || "th";
  return `${v}${end}`;
};

const PLAN = { STARTER: "Starter", GROWTH: "Growth", CHURCH_PLUS: "Church+" };
export const planLabel = (code) => {
  const c = String(code || "").toUpperCase();
  return c.includes("CHURCH_PLUS") ? PLAN.CHURCH_PLUS : c.includes("GROWTH") ? PLAN.GROWTH : PLAN.STARTER;
};

const clean = (v, max = 160) => String(v ?? "").replace(/\s+/g, " ").trim().slice(0, max);

/** The email to the rep. `monthCount` is how many of their churches have signed up this month, this one included. */
export function repSignupEmailParts({ repFullName, churchName, town, planCode, contactName, signedUpAt, monthCount = 1, monthName = "", crmUrl }) {
  const church = clean(churchName) || "A church";
  const count = Math.max(1, Math.floor(Number(monthCount) || 1));
  const when = signedUpAt
    ? new Date(signedUpAt).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "long", hour: "2-digit", minute: "2-digit", hour12: false })
    : "";
  return {
    subject: `${church} has signed up`,
    recipientName: clean(repFullName).split(" ")[0] || "there",
    headline: `${church} has signed up`,
    intro: count === 1
      ? `Well done. This is your first sign-up${monthName ? ` in ${monthName}` : " this month"}.`
      : `Well done. This is your ${ordinal(count)} sign-up${monthName ? ` in ${monthName}` : " this month"}.`,
    statusPill: "SALES · SIGNED UP",
    details: [
      ["Church", church],
      clean(town) ? ["Town", clean(town)] : null,
      ["Plan", planLabel(planCode)],
      clean(contactName) ? ["Contact", clean(contactName)] : null,
      when ? ["Signed up", when] : null,
    ].filter(Boolean),
    notes: ["Next: help them finish onboarding, so their first gift comes in."],
    actionLabel: "Open the church in the CRM",
    actionUrl: crmUrl,
    webBaseUrl: "https://churpay.com",
  };
}
