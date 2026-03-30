import { reconcileSubscriptions } from "./church-subscriptions.js";

export async function runSubscriptionReconcileJobs({ limit = 1000 } = {}) {
  return reconcileSubscriptions({ limit });
}

