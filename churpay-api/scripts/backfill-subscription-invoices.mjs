// Invoice history for card payments made before invoices existed. Safe to run again: one invoice per Paystack payment.
//   node scripts/backfill-subscription-invoices.mjs            every church
//   node scripts/backfill-subscription-invoices.mjs <churchId> one church
const { backfillCardPaymentInvoices } = await import("../src/subscription-invoices.js");
const result = await backfillCardPaymentInvoices({ churchId: process.argv[2] || null });
console.log(JSON.stringify(result, null, 2));
process.exit(result.failed ? 1 : 0);
