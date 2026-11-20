// The owner is told the moment a church verifies its sign-up email (founder 2026-11-20: "so will i be notified" ...
// "yes build it"). Until then the only way to know was to open Onboarding and read the "Email verified" line, while
// verification is the moment an application becomes ready to approve.
// The words live here so they can be tested without a database.

const clean = (v, max = 160) => String(v ?? "").replace(/\s+/g, " ").trim().slice(0, max);

/** The owner's email. Missing details are left out, never shown blank. */
export function signupVerifiedEmailParts({ churchName, requestedJoinCode, adminFullName, adminEmail, adminPhone, planLabel, verifiedAt, reviewUrl, webBaseUrl = "https://churpay.com" }) {
  const church = clean(churchName) || "A church";
  const when = verifiedAt
    ? new Date(verifiedAt).toLocaleString("en-ZA", { timeZone: "Africa/Johannesburg", day: "numeric", month: "long", hour: "2-digit", minute: "2-digit", hour12: false })
    : "";
  return {
    subject: `${church} verified its email: ready to review`,
    recipientName: "Churpay team",
    headline: `${church} is ready to review`,
    intro: `${church} verified its admin email. The application can now be reviewed and approved.`,
    statusPill: "EMAIL VERIFIED",
    details: [
      ["Church", church],
      clean(requestedJoinCode) ? ["Requested join code", clean(requestedJoinCode).toUpperCase()] : null,
      clean(adminFullName) ? ["Admin", clean(adminFullName)] : null,
      clean(adminEmail) ? ["Admin email", clean(adminEmail)] : null,
      clean(adminPhone) ? ["Admin phone", clean(adminPhone)] : null,
      clean(planLabel) ? ["Selected plan", clean(planLabel)] : null,
      when ? ["Verified", when] : null,
    ].filter(Boolean),
    notes: [],
    actionLabel: "Review the application",
    actionUrl: reviewUrl,
    webBaseUrl,
  };
}

/**
 * Sends it to every owner address. Never throws: a failed owner email must not undo or block a church's verification.
 * `row` is the sign-up as stored (snake_case columns).
 */
export async function sendSignupVerifiedNotice({ row, recipients, reviewUrl, webBaseUrl, planLabel, buildEmail, sendEmail, log = console.error }) {
  try {
    const to = [...new Set((recipients || []).map((r) => String(r || "").trim().toLowerCase()).filter(Boolean))];
    if (!row || !to.length) return { ok: false, skipped: true };
    const mail = buildEmail(
      signupVerifiedEmailParts({
        churchName: row.church_name,
        requestedJoinCode: row.requested_join_code,
        adminFullName: row.admin_full_name,
        adminEmail: row.admin_email,
        adminPhone: row.admin_phone,
        planLabel,
        verifiedAt: row.admin_email_verified_at || new Date(),
        reviewUrl,
        webBaseUrl,
      })
    );
    const sent = await Promise.allSettled(to.map((address) => sendEmail({ to: address, ...mail })));
    const failed = sent.filter((s) => s.status === "rejected");
    failed.forEach((s) => log("[onboarding] email-verified notice failed", s.reason?.message || s.reason));
    return { ok: failed.length === 0, recipients: to, failed: failed.length };
  } catch (err) {
    log("[onboarding] email-verified notice failed", err?.message || err);
    return { ok: false, failed: 1 };
  }
}
