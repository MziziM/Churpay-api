import { reconcileSubscriptions, sendSubscriptionLifecycleReminderEmails } from "./church-subscriptions.js";

export async function runSubscriptionReconcileJobs({ limit = 1000, reminderLimit = 250 } = {}) {
  const reconcile = await reconcileSubscriptions({ limit });
  const reminderEmails = await sendSubscriptionLifecycleReminderEmails({ limit: reminderLimit });
  return {
    ...reconcile,
    reminderEmails,
    reminderEmailsSent: Number(reminderEmails?.sent || 0),
    reminderEmailsFailed: Number(reminderEmails?.failed || 0),
  };
}
