# Churpay Secrets Hygiene Checklist

Use this checklist before every release, app-store upload, production deploy, or finance-provider change.

## Never Commit

- `.env`, `.env.*`, service-account JSON, private keys, certificates, provisioning profiles, keystores, API tokens, bank files, payout exports, and raw webhook payload dumps.
- Screenshots or PDFs that expose secret keys, one-time codes, customer IDs, bank account numbers, or provider dashboard tokens.
- Temporary credential folders copied from hosting, EAS, Apple, Google, Paystack, Twilio, WhatsApp, or Afrihost/cPanel.

## Store Secrets

- Production runtime secrets live only in the server environment or approved provider secret stores.
- Mobile build credentials live in EAS/Apple/Google credential stores, not in the repo.
- Local developer secrets stay in ignored `.env` files and are rotated when shared outside the machine.
- Any exported credential file is deleted after use and confirmed absent from `git status --short`.

## Pre-Release Check

- Run a secret scan before deploy or commit.
- Review `git status --short` for unexpected credential, export, or report files.
- Confirm `.gitignore` covers generated credential folders and build artifacts.
- Confirm public `.well-known` files contain only app IDs, package names, fingerprints, and public association data.
- Confirm logs redact passwords, private keys, OTPs, bank numbers, and provider authorization headers.

## Rotation Rules

- Rotate a secret immediately if it was pasted in chat, email, screenshots, support tickets, logs, or git.
- Rotate provider webhook secrets after changing payment gateway configuration.
- Rotate staff/admin credentials when a contractor, support helper, or device loses access rights.
- Record who rotated the secret, when, where it was updated, and what smoke test passed afterward.

## Incident Response

- Stop using the exposed secret immediately.
- Revoke or rotate it at the provider.
- Search the repo history, logs, deploy archives, and shared documents for copies.
- Redeploy with the new secret.
- Add a test, ignore rule, or checklist item that would have caught the exposure.
