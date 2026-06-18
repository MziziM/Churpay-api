# Paystack Compliance Response Draft

Subject: Churpay church onboarding, KYB controls, and settlement flow

Hi Thapelo,

Thank you for the follow-up and for taking the time to review the use case carefully.

Below is a detailed summary of Churpay's church onboarding, KYB checks, and settlement flow. We have also updated our review packet here:

https://churpay.com/paystack-review

## 1. Churpay business model

Churpay is a non-custodial SaaS platform built for churches. Churches use Churpay to manage giving, members, services, events, communications, projects, church operations, finance records, and reconciliation.

Members and visitors give to a selected church through the Churpay app or secure giving links. Churpay records the transaction, fund allocation, receipt, donor reference, provider reference, and reconciliation data for the church.

Churpay does not operate a wallet, stored-value account, lending product, exchange product, remittance service, or deposit-taking service. Churpay does not hold member balances or church balances.

## 2. Church onboarding process

Each church submits an onboarding application from:

https://churpay.com/onboarding

The onboarding application captures:

- Church name and generated join code
- Church physical address
- Church contact person, phone, and email
- Senior pastor or accountable ministry leader details
- Church size category and selected Churpay plan
- Church admin full name, phone, email, and password
- Admin email verification before approval
- Church logo for identity display
- CIPC, NPO, or church registration document where applicable
- Primary representative ID document
- Proof of address for the church or primary representative
- Confirmation that the representative is listed on the church registration papers, or a signed authorization letter/church resolution if they are not listed
- Proof of bank account in the church name, not older than 3 months
- Settlement bank, account holder name, account number, provider bank code, and account type
- Terms, privacy, and cookie consent

The church remains in a pending review state until reviewed by Churpay.

## 3. KYB and settlement checks before activation

Before payment settlement can be activated, Churpay performs the following checks:

- Admin email must be verified.
- Church identity and contact details must be reviewed.
- CIPC, NPO, or church registration document must be uploaded and readable where applicable.
- Primary representative ID and proof-of-address documents must be uploaded and readable.
- The representative must be listed on official registration documents or backed by a signed authorization letter/church resolution.
- Proof of bank account must be uploaded and must be in the church/ministry name.
- Bank proof must be confirmed as dated within the last 3 months.
- Settlement bank must be selected from Paystack's supported South African bank list where available.
- The submitted bank account must be verified through the provider/bank-account resolution flow.
- The account holder name returned by the provider must match the church/ministry name.
- If the account holder name appears personal or does not match the church, settlement activation is blocked.

We recently tightened this control after identifying an onboarding mistake where a church bank detail was linked to an individual's Capitec entrepreneurship account rather than the church/ministry account. We have paused that church's settlement activation and now require corrected church/ministry bank proof before reconnecting settlement.

## 4. Settlement flow

Our intended Paystack flow is direct church settlement through approved church subaccounts:

1. Church submits onboarding and settlement details.
2. Churpay reviews church documents, representative KYC documents, representative authority, and proof of bank account.
3. Churpay verifies the bank account and confirms the provider-returned holder name matches the church/ministry.
4. Only after approval, Churpay creates or connects the church's Paystack subaccount.
5. A giver selects the church, giving fund, and amount.
6. Paystack processes the payment.
7. The payment is linked to the approved church subaccount for direct settlement to the church bank account.
8. Churpay stores transaction, fund, receipt, provider reference, and reconciliation records.
9. Church administrators view the payment, donor, fund, receipt, fees, and settlement data in their admin portal.

Churpay's role is software, reconciliation, reporting, and church administration. We do not collect funds into a Churpay operating bank account for later manual distribution to churches.

## 5. Controls now in place

The following controls are implemented in the Churpay system:

- Public onboarding captures the bank from a supported-bank selector where available.
- Super admin review shows church identity, representative KYC status, document status, bank proof status, account holder match status, and payment-provider settlement status.
- Approval is blocked until representative ID, proof-of-address documents, and representative authority evidence are attached.
- Super admins can verify bank accounts before settlement activation.
- Settlement cannot be connected unless the primary bank account is verified.
- Personal or mismatched account-holder names are blocked.
- Super admins can pause settlement immediately and record the compliance reason.
- Verification metadata is retained for audit, including provider, verification status, returned holder name, returned account number, bank code, timestamp, and error reason.
- All onboarding requests can be approved, rejected, amended, or held pending further documents.

## 6. Demo and review links

- Website: https://churpay.com
- Church onboarding: https://churpay.com/onboarding
- Pricing: https://churpay.com/pricing
- Review packet: https://churpay.com/paystack-review
- Admin portal: https://api.churpay.com/admin/

For security, we do not publish reviewer credentials publicly. We can share a temporary reviewer admin login directly in this email thread or through a secure channel you prefer.

## 7. Suggested closing

Please let us know if you would like us to provide:

- a screen recording of the onboarding and settlement review flow,
- a temporary reviewer admin login,
- sample documents with sensitive details redacted, or
- a technical walkthrough of how Paystack subaccounts are created only after KYB review.

Kind regards,

Mzwakhe Mzizi  
ChurPay (Pty) Ltd
