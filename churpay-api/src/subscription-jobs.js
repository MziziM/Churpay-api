import { reconcileSubscriptions, sendSubscriptionLifecycleReminderEmails } from "./church-subscriptions.js";
import { sendSubscriptionFailureEmails } from "./subscription-failure-jobs.js";
import { sendSubscriptionStageNotices } from "./subscription-notice-jobs.js";

export async function runSubscriptionReconcileJobs({ limit = 1000, reminderLimit = 250 } = {}) {
  const reconcile = await reconcileSubscriptions({ limit });
  const reminderEmails = await sendSubscriptionLifecycleReminderEmails({ limit: reminderLimit });
  const failureEmails = await sendSubscriptionFailureEmails({ limit: reminderLimit });
  const stageNotices = await sendSubscriptionStageNotices({ limit: reminderLimit }).catch((err) => ({ ok: false, error: err?.message || String(err) }));
  return {
    ...reconcile,
    reminderEmails,
    failureEmails,
    stageNotices,
    reminderEmailsSent: Number(reminderEmails?.sent || 0),
    reminderEmailsFailed: Number(reminderEmails?.failed || 0),
  };
}
