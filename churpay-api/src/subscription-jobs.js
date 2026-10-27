import { reconcileSubscriptions, sendSubscriptionLifecycleReminderEmails, syncLapsedSubscriptionFeeTiers } from "./church-subscriptions.js";
import { sendSubscriptionFailureEmails } from "./subscription-failure-jobs.js";
import { sendOverdueInvoiceChasers, sendSubscriptionStageNotices } from "./subscription-notice-jobs.js";
import { runWinBack } from "./subscription-winback.js";

export async function runSubscriptionReconcileJobs({ limit = 1000, reminderLimit = 250 } = {}) {
  // churches told the old prices: the right stage's price on the subscription before anything is billed
  const pricePromises = await import("./price-promise.js").then((m) => m.syncPricePromises())
    .catch((err) => ({ ok: false, error: err?.message || String(err) }));
  // from 1 March 2027: one email each telling them the new price from 1 May 2027 (the terms' 30 days' notice)
  const priceNotices = await import("./price-promise.js").then((m) => m.sendPriceChangeNotices())
    .catch((err) => ({ ok: false, error: err?.message || String(err) }));
  const reconcile = await reconcileSubscriptions({ limit });
  const reminderEmails = await sendSubscriptionLifecycleReminderEmails({ limit: reminderLimit });
  const failureEmails = await sendSubscriptionFailureEmails({ limit: reminderLimit });
  const stageNotices = await sendSubscriptionStageNotices({ limit: reminderLimit }).catch((err) => ({ ok: false, error: err?.message || String(err) }));
  const overdueChasers = await sendOverdueInvoiceChasers({ limit: reminderLimit }).catch((err) => ({ ok: false, error: err?.message || String(err) }));
  const winBack = await runWinBack({ limit: reminderLimit }).catch((err) => ({ ok: false, error: err?.message || String(err) }));
  // Purchase add-on: the next invoice before paid time runs out, a note before a free month ends
  const purchaseAddon = await Promise.all([import("./purchase-billing.js"), import("./payments/paystack-gateway.js")])
    .then(([m, g]) => m.runPurchaseAddonJobs({ paystack: g.paystackApi }))
    .catch((err) => ({ ok: false, error: err?.message || String(err) }));
  // a plan that lapsed with time alone (grace or trial over) moves to Starter pricing until paid
  const lapsedPricing = await syncLapsedSubscriptionFeeTiers().catch((err) => ({ ok: false, error: err?.message || String(err) }));
  return {
    ...reconcile,
    lapsedPricing,
    pricePromises,
    priceNotices,
    purchaseAddon,
    reminderEmails,
    failureEmails,
    stageNotices,
    overdueChasers,
    winBack,
    reminderEmailsSent: Number(reminderEmails?.sent || 0),
    reminderEmailsFailed: Number(reminderEmails?.failed || 0),
  };
}
