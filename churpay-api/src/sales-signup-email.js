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

// Founder 2026-11-21: "so everyemail will say your fisrst sign up even when it is the second to sales rep and why it
// is not celebatory email". The email used to count sign-ups in the calendar month only, so a rep's second church read
// "your first sign-up" whenever the first was in an earlier month. It now leads with the rep's count of ALL their
// churches, shows the month beside it, and is written and laid out as a congratulation: the figures are the same
// tiles the owner's reports use.
const C = { ink: "#121514", muted: "#5B6360", paper: "#F4F5F3" };
const F = "Figtree, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Arial, sans-serif";
const esc = (v) => String(v == null ? "" : v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
function tiles(items) {
  const cells = items.map((t) => `<td class="email-tile" width="${Math.floor(100 / items.length)}%" valign="top" style="padding:5px;"><table role="presentation" cellpadding="0" cellspacing="0" width="100%" class="email-panel" bgcolor="${C.paper}" style="border-collapse:separate;background:${C.paper};border-radius:16px;"><tr><td style="padding:14px 16px 15px;font-family:${F};">
      <div class="email-note" style="font-size:12px;letter-spacing:0.06em;text-transform:uppercase;color:${C.muted};margin:0 0 6px;">${esc(t.label)}</div>
      <div class="email-heading" style="font-size:34px;font-weight:600;letter-spacing:-0.03em;line-height:1.05;color:${C.ink};font-variant-numeric:tabular-nums;">${esc(t.value)}</div>
      <div class="email-note" style="font-size:13px;line-height:1.4;color:${C.muted};margin:6px 0 0;">${esc(t.sub)}</div>
    </td></tr></table></td>`);
  return `<table role="presentation" cellpadding="0" cellspacing="0" width="100%" style="border-collapse:collapse;margin:4px -5px 6px;width:calc(100% + 10px);"><tr>${cells.join("")}</tr></table>`;
}

/**
 * The email to the rep. `totalCount` is how many churches of theirs have signed up in all, this one included;
 * `monthCount` the same for this month; `monthlyTarget` their target of sign-ups a month (0 = none set).
 * `copyFor` is the owner's name: the owner's own copy (founder 2026-11-20: "copy me always"), greeting the owner and
 * saying which rep brought the church in.
 */
export function repSignupEmailParts({ repFullName, churchName, town, planCode, contactName, signedUpAt, monthCount = 1, totalCount = 0, monthlyTarget = 0, monthName = "", crmUrl, copyFor = null }) {
  const church = clean(churchName) || "A church";
  const month = Math.max(1, Math.floor(Number(monthCount) || 1));
  const total = Math.max(month, Math.floor(Number(totalCount) || 0));
  const target = Math.max(0, Math.floor(Number(monthlyTarget) || 0));
  const repFirst = clean(repFullName).split(" ")[0] || "";
  const inMonth = monthName ? `in ${monthName}` : "this month";
  const when = signedUpAt
    ? new Date(signedUpAt).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "long", hour: "2-digit", minute: "2-digit", hour12: false })
    : "";
  const forOwner = copyFor !== null;
  const who = forOwner ? `${repFirst || "A rep"}'s` : "Your";
  return {
    subject: forOwner ? `${repFirst || "A rep"} signed up ${church}` : `Congratulations, ${church} has signed up`,
    recipientName: (forOwner ? clean(copyFor) : clean(repFullName)).split(" ")[0] || "there",
    headline: forOwner ? `${repFirst || "A rep"} signed up ${church}` : `Congratulations${repFirst ? `, ${repFirst}` : ""}!`,
    intro: forOwner
      ? `${church} has signed up on Churpay. It is ${repFirst || "the rep"}'s ${ordinal(total)} church, and their ${month === 1 ? "first" : ordinal(month)} ${inMonth}. This is your copy of the email they got.`
      : `${church} has signed up on Churpay. You brought them in. This is your ${total === 1 ? "first" : ordinal(total)} church${total === 1 ? "" : `, and your ${month === 1 ? "first" : ordinal(month)} ${inMonth}`}. Well done.`,
    statusPill: "NEW CHURCH SIGNED UP",
    illustration: "gift",
    extraHtmlFirst: true,
    extraText: [`${who} churches: ${total}. ${monthName || "This month"}: ${target ? `${month} of ${target}` : month}.`],
    extraHtml: tiles([
      { label: `${who} churches`, value: String(total), sub: total === 1 ? "church signed up" : "churches signed up in all" },
      { label: monthName || "This month", value: target ? `${month} of ${target}` : String(month), sub: target ? "sign-ups against the month's target" : month === 1 ? "sign-up this month" : "sign-ups this month" },
    ]),
    details: [
      ["Church", church],
      forOwner && clean(repFullName) ? ["Rep", clean(repFullName)] : null,
      clean(town) ? ["Town", clean(town)] : null,
      ["Plan", planLabel(planCode)],
      clean(contactName) ? ["Contact", clean(contactName)] : null,
      when ? ["Signed up", when] : null,
    ].filter(Boolean),
    notes: forOwner ? [] : ["Next: help them finish onboarding, so their first gift comes in."],
    actionLabel: "Open the church in the CRM",
    actionUrl: crmUrl,
    webBaseUrl: "https://churpay.com",
  };
}
