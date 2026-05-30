# Churpay Demo Runbook

Same-day pastor walkthrough mode. This uses the built-in simulated payment route, creates no real payment-provider checkout, and must run against a demo/staging database only.

## Safety Rules
- Do not run with `NODE_ENV=production`.
- Do not point `DATABASE_URL` at production.
- Do not enable Paystack or PayFast for this walkthrough.
- Demo mode is intentionally inert in production builds:
  - API: `/api/simulate-payment` returns `404` when `NODE_ENV=production`.
  - Web: `VITE_DEMO_MODE=true` is ignored by production Vite builds.
  - Mobile: `EXPO_PUBLIC_DEMO_MODE=true` is ignored when `NODE_ENV=production`.

## Demo Data

Run this once, and rerun safely if needed. It upserts the same church, users, funds, project, and deterministic simulated gifts.

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api
NODE_ENV=development DEMO_SEED_CONFIRM=YES npm run seed:admin -- --demo true
```

Seeded logins:
- Pastor/admin: `pastor@gracefamily.demo` / `DemoPastor123!`
- Giver: `giver@gracefamily.demo` / `DemoGiver123!`

Seeded church:
- Name: `Grace Family Church`
- Join code: `GFC-DEMO`
- Funds: `Tithe`, `Building fund`, `Missions`
- Project: `New children's church wing`, target `R900,000`, building-fund raised total about `R612,400`

## Start API

Use the demo/staging `.env` values for `DATABASE_URL`, not production.

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api
NODE_ENV=development npm run dev
```

Expected local API base:

```text
http://localhost:4000/api
```

## Start Web Demo

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web
VITE_API_BASE_URL=http://localhost:4000 VITE_DEMO_MODE=true npm run dev
```

Open the Vite URL and use the member portal flow with the giver login.

## Start Mobile Demo

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo
NODE_ENV=development EXPO_PUBLIC_API_BASE_URL=http://localhost:4000/api EXPO_PUBLIC_DEMO_MODE=true npm start
```

If testing on a physical phone, replace `localhost` with the Mac LAN IP address, for example:

```text
EXPO_PUBLIC_API_BASE_URL=http://192.168.x.x:4000/api
```

## Walkthrough Script

1. Sign in as `giver@gracefamily.demo`.
2. Show the giver home/giving summary and recent giving history.
3. Tap `Give Now`, choose `Building fund`, and enter `R100`.
4. Continue to confirmation and press the Pay/secure giving action.
5. Confirm the app shows the simulated payment as paid/pending-complete without opening Paystack.
6. Sign in as `pastor@gracefamily.demo`, open the admin overview/transactions, and show the new simulated gift in recent activity and fund totals.

## What Success Looks Like
- The giver completes a gift with zero calls to Paystack/PayFast.
- A `PAID` payment intent and `simulated` transaction are created.
- The gift appears in the member giving history.
- The gift appears in church admin recent transactions and totals.
- Rebuilding with production mode disables the simulator path.
