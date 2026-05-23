# Churpay Production Smoke Checklist

Run this after every production deploy.

## Platform

- Confirm [https://api.churpay.com/health](https://api.churpay.com/health) returns `{"ok":true}`.
- Confirm the admin portal loads and authenticates.
- Confirm the super portal loads and authenticates.
- Confirm no PM2 process is restarting unexpectedly.

## Super Admin

- Sign in with the current password.
- If 2FA is enabled, confirm the verification email arrives and the code works.
- Trigger `Forgot password?` and confirm the reset email arrives.
- Open the reset link and change the password successfully.
- Confirm the old password fails.
- Confirm the new password works.
- Confirm the same reset link no longer works after the password is changed.

## Admin Portal

- Sign in as an admin user.
- Open `Finance -> Transactions` and confirm rows load.
- Open `Finance -> Statements` and confirm a statement generates.
- Open `Church Life -> Members` and confirm member details load.
- Open `Check-ins` and confirm service/event selectors populate.

## Payments

- Run one real low-value PayFast payment.
- Confirm the donor/member sees a success state.
- Confirm the transaction appears in Admin transactions.
- Confirm the church totals update correctly.
- Confirm the webhook event is reflected in platform records.

## Mobile App

- Sign in with email and password.
- If biometrics are enabled, confirm biometric unlock works.
- Confirm church switching works.
- Confirm giving opens the payment flow correctly.

## Content / Legal

- Confirm privacy policy and terms pages load publicly.
- Confirm support email and public contact details are correct.

## Release Gate

Do not announce a release until:

- health checks pass
- auth works
- one real payment works
- reset flow works
- no critical console or server errors appear during smoke testing
