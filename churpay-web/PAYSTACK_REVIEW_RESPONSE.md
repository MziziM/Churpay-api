# Paystack Activation Response Draft

Subject: Re: Activation Request for ChurPay (Pty) Ltd (1823539)

Hi Paystack Reviews team,

Thank you for the guidance. We have prepared a public review page for Churpay here:

https://churpay.com/paystack-review

The page includes:

- a summary of our SaaS product and intended services
- our pricing structure
- the KYC information collected from churches during onboarding
- the enhanced due diligence checks we perform before activating a church
- our payment flow using Paystack
- our dispute and refund handling process
- our Acceptable Use Policy

For the screen recording/demo request:

- Website: https://churpay.com
- Church onboarding: https://churpay.com/onboarding
- Pricing: https://churpay.com/pricing
- Review packet: https://churpay.com/paystack-review
- Admin portal: https://api.churpay.com/admin/

For security, we do not publish reviewer login credentials publicly. We can share the test login details directly in this email thread or through any secure channel you prefer.

Test login details:

- Admin portal URL: https://api.churpay.com/admin/
- Email: [add reviewer test admin email]
- Password: [add reviewer test admin password]
- OTP / 2FA: [add reviewer OTP instructions if enabled]

Internal command to create/update a reviewer test admin account before replying:

```bash
cd churpay-api
npm run seed:admin -- \
  --church-name "Paystack Review Church" \
  --join-code "PAYSTACK-REVIEW" \
  --admin-name "Paystack Reviewer" \
  --admin-phone "0710000000" \
  --admin-email "[add reviewer test admin email]" \
  --admin-password "[add reviewer test admin password]"
```

Use a temporary password and rotate/delete the reviewer account after the Paystack review is complete.

Business clarification:

Churpay is a non-custodial SaaS platform for churches. Members give to their selected church through the Churpay app or secure giving links. Paystack processes the payment, and Churpay records the transaction, fund, receipt, provider reference, and reconciliation data for the church. Churpay does not operate a stored-value wallet and does not hold member balances.

Churches must submit onboarding details, admin contact details, admin email verification, church documents, and bank proof in the church name before direct settlement is approved. Our super-admin review team can approve, reject, request replacement documents, or disable a church where the application is incomplete or high risk.

Please let us know if you need a specific reviewer role, additional walkthrough video, or further documentation.

Warm regards,

Mzwakhe
ChurPay (Pty) Ltd
