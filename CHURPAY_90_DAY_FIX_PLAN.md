# Churpay 90-Day Category Fix Plan

Last updated: 2026-07-14

## Objective

Make Churpay the most trusted South African church-finance operating layer by prioritising local payment rails, accurate public proof, fast church activation, reconciliation, and tax compliance over additional product breadth.

North-star metric:

> Percentage of onboarded churches that complete giving, attendance, reconciliation, and follow-up every week after 90 days.

## Current Baseline

Already shipped and not to be rebuilt:

- Starter Free for churches with 0-99 people.
- Guest and anonymous browser giving without an app account.
- Paystack card and hosted Instant EFT checkout.
- Paystack refund initiation, lifecycle tracking, and finance reporting.
- Excel/member import workflows.
- Section 18A donor remediation, IT3(d) validation, draft CSV, SARS BRS PSV export, and audit logs.
- Payment webhook signature validation, idempotency, amount validation, and reconciliation controls.

Still missing or incomplete:

- A connected PayShap Request provider.
- A second production-ready payment provider for rail resilience.
- Direct provider support in the Ozow and Peach gateway adapters.
- SARS production validation and submission workflow beyond IT3(d) file preparation.
- Referenceable case studies and a repeatable lighthouse-church programme.
- Member-facing localisation beyond English.
- Published service commitments, incident history, and measured Sunday close-out time.

## Changes Shipped In The First Fix Batch

- Removed artificial minimums from public platform statistics. The website now displays only values returned by the live API and hides the section if proof is unavailable.
- Corrected the website FAQ: members can give through secure browser links without installing the app or creating an account.
- Changed one-time checkout capabilities to prefer Instant EFT when the church's Paystack configuration enables it. Card remains selectable and remains the recurring/saved-method rail.
- Renamed the checkout fee to `Churpay platform fee` and disclosed that provider fees are separate.
- Added regression tests for truthful statistics, payment-method preference, PayShap gating, and public fee disclosure.

## Days 0-30: Money Rails And Trust

### 1. Select The PayShap Partner

Preferred evaluation order:

1. Peach Payments, because Churpay already has a provider adapter and Peach supports PayShap in its Payments API.
2. Ozow PayShap Request, particularly if it offers cleaner direct-to-church settlement and submerchant onboarding.
3. Standard Bank Merchant PayShap API for a deeper bank partnership.

Commercial acceptance criteria:

- Churpay is accepted as a platform or technical service provider.
- Each church is KYB-verified as the underlying merchant.
- Funds settle directly to the church rather than through Churpay's bank account.
- API supports request creation, expiry, status lookup, signed webhooks, refunds or return payments, and settlement reporting.
- Provider supplies sandbox credentials and production certification steps.
- Pricing, bank-specific limits, dispute responsibility, and support escalation are documented.

Do not enable PayShap in production until these criteria are met.

### 2. Implement PayShap Behind A Feature Flag

Engineering scope after provider approval:

- Complete the selected provider gateway: `createIntent`, `getIntentStatus`, `handleWebhook`, and return-payment/refund behaviour.
- Store provider request ID, payment reference, expiry, payer alias type, and church merchant identifier.
- Reuse the existing payment-intent and idempotent event-processing path.
- Add `PENDING`, `PAID`, `DECLINED`, `EXPIRED`, and provider-error UI states.
- Attribute every payment to church, fund, project, donor/member, and giving link.
- Reconcile PayShap transactions and settlements in finance reports.
- Add webhook replay, amount mismatch, expiry, duplicate, and wrong-church tests.
- Pilot with one internal church, then two lighthouse churches before general release.

Production acceptance:

- No Churpay-held church funds.
- Duplicate webhooks cannot duplicate gifts.
- A confirmed request appears in the church ledger within 10 seconds at p95.
- A failed or expired request never appears as paid.
- Settlement records match provider totals and church bank credits.

### 3. Establish Honest Public Proof

- Display only measured live figures; never floor or inflate counters.
- Publish named church logos only with explicit permission.
- Capture first-gift date, weekly active admin, successful Sunday close-outs, reconciliation exceptions, and support response time.
- Prepare a case-study template covering before state, implementation time, giving outcome, reconciliation time, and a named quote.
- Define support hours and escalation channels before publishing an SLA.

## Days 31-60: Activation And Local Fit

- Turn onboarding into a measured `live in 48 hours` workflow: KYB, funds, roles, import, test gift, first settlement, and training.
- Add an onboarding progress view for both Churpay support and the church administrator.
- Pilot member-facing giving and receipt copy in isiZulu, isiXhosa, and Afrikaans. Keep finance/legal terminology professionally reviewed.
- Test giving on low-end Android hardware and constrained mobile connections.
- Add interrupted-checkout recovery and a clear pending-payment status.
- Measure first gift, first reconciliation, first service check-in, and day-30 admin retention.

## Days 61-90: Lighthouse Churches And Compliance Completion

- Operate a cohort of 10 referenceable lighthouse churches.
- Publish three evidence-based case studies after approval.
- Validate IT3(d) BRS files through the SARS test channel.
- Add rejection remediation, correction/deletion files, null-declaration guidance, and the IT3-02 declaration checklist.
- Decide whether Churpay will remain a file-preparation system or become an authorised IT3(d) submitting entity.
- Establish partnerships with at least two church networks or denominations.
- Publish uptime and incident history only after monitoring data and an incident process are operational.

## Weekly Scorecard

Track by church and for the total cohort:

- Time from approved onboarding to first successful gift.
- Checkout success rate by card, EFT, and PayShap.
- Payment confirmation latency.
- Settlement and reconciliation exception rate.
- Median Sunday close-out time.
- Weekly active church administrators.
- Percentage of churches completing the full weekly operating loop.
- Day-30 and day-90 church retention.
- Support first-response and resolution time.
- Number of referenceable churches and approved case studies.

## Focus Rule

Until the PayShap pilot, first ten lighthouse churches, and 90-day retention baseline are complete, new work should directly improve one of these outcomes:

1. Payment success or cost.
2. Reconciliation accuracy or speed.
3. Church activation or weekly adoption.
4. Trust, compliance, or referenceability.
5. Reliability of the Sunday-to-Monday operating loop.

Projects outside those outcomes require an explicit product decision before implementation.
