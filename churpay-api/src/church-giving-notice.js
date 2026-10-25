// The email a church gets when the owner pauses its online giving, and when it is back on (founder 2026-10-25: 'paused
// the church because of this email but no written email'). Sent from routes.super.js to the church's contact, its
// pastor and its admins and pastors.
import { buildBrandedInfoEmail } from "./email-branding.js";

const when = (d) => new Date(d).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", weekday: "short", day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit", hour12: false });

export function buildChurchGivingNotice({ kind, churchName, reason, at = new Date(), webBaseUrl = "https://churpay.com" }) {
  const name = churchName || "your church";
  if (kind === "RESUMED") {
    return buildBrandedInfoEmail({
      subject: `Online giving is back on for ${name}`,
      recipientName: "there",
      headline: "Online giving is back on",
      intro: `Members can give to ${name} in the app and on the giving page again.`,
      statusPill: "GIVING ON",
      details: [["Church", name], ["Switched back on", when(at)]],
      notes: ["Paystack pays the gifts into the church's bank account the day after each gift.", "Reply to this email if anything looks wrong."],
      webBaseUrl,
    });
  }
  return buildBrandedInfoEmail({
    subject: `Online giving is paused for ${name}`,
    recipientName: "there",
    headline: "Online giving is paused",
    intro: `We have paused online giving for ${name} for now.${reason ? ` ${reason}` : ""}`,
    statusPill: "GIVING PAUSED",
    details: [
      ["Church", name],
      ["Paused", "Card giving in the app and on the giving page"],
      ["Still working", "Cash records, check-in, the app and the admin portal"],
      ["Paused on", when(at)],
    ],
    notes: [
      "Gifts already made are safe: Paystack pays them into the church's account once this is sorted.",
      "To switch giving back on, reply to this email with what changed: the bank has fixed the account, or a new bank account with a bank letter or stamped statement in the church's name.",
      "We will email you as soon as online giving is back on.",
    ],
    webBaseUrl,
  });
}
