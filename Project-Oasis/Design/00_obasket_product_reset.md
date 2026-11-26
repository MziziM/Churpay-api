# oBasket Product Reset

Status: proposed product direction  
Date: 14 July 2026  
Decision owner: Churpay  

## 1. The decision

Build oBasket first as a **connected offering vessel**, not as a cash-counting machine.

The first product should preserve the normal act of passing an offering basket while connecting three things to Churpay:

1. the live church service and offering session;
2. digital giving through one basket QR/NFC link; and
3. the custody trail for the physical cash bag after the offering.

Cash continues to be counted after the service by two authorised people using Churpay's existing cash-count workflow. oBasket supplies the missing physical context: which basket, which service, which sealed bag, who handed it over, and which count closed it.

This removes the note validator, coin validator, display, modem, battery, GPS, custom PCB, and firmware from the first pilot.

## 2. Product promise

> Pass the basket as usual. Give by cash, scan, or tap. Churpay keeps the service and handover connected.

The product is not a vending machine, POS terminal, or safe. It is a familiar church object with a verifiable Churpay identity.

## 3. Why the previous concept should not be the MVP

The earlier oBasket Lite concept tried to authenticate every banknote while the basket moved through the sanctuary. That creates several product risks before it proves demand:

- A note validator makes giving sequential and can slow a row of people.
- Coins, folded notes, envelopes, and multiple notes create jams or inconsistent handling.
- The earlier cost documents disagree materially: roughly R3,300-R5,500 in one estimate versus roughly R13,000-R17,500 in the deeper build estimate.
- A validator, battery, modem, screen, metal cashbox, and enclosure make the unit harder to carry and pass.
- Counting a note does not deposit or settle the cash. The church still needs custody, dual counting, approval, and bank-deposit matching.
- Member lookup or identity prompts during the offering add privacy and worship-flow friction.
- A custom card reader introduces payment certification and provider dependencies before the core church workflow is proven.

The valuable problem is not "Can a basket recognise R100?" The valuable problem is "Can Churpay connect the offering moment to a trustworthy service record without disrupting worship?"

## 4. The redesigned system

```mermaid
flowchart LR
  A[Admin starts offering session in Churpay] --> B[Scan each oBasket to assign it]
  B --> C[oBasket is passed normally]
  C --> D[Cash or envelope goes into removable inner bag]
  C --> E[Member scans QR or taps NFC]
  E --> F[Churpay mobile giving flow]
  F --> G[Existing Paystack payment and receipt flow]
  D --> H[Usher removes and seals bag]
  H --> I[Bag and seal scanned into Churpay]
  I --> J[Two counters submit amount in existing kiosk flow]
  J --> K[Admin approves and matches bank deposit]
  G --> L[One service-level giving view]
  K --> L
```

## 5. Sunday user journey

### Before the service

1. A church admin opens the service in Churpay.
2. They tap **Start offering** and choose the default fund, normally General Offering.
3. They scan the permanent ID on each oBasket being used.
4. Churpay shows all baskets as **Ready**.

The permanent public QR/NFC URL on each basket resolves through Churpay. While assigned, it opens the active church/service giving flow. When not assigned, it safely falls back to the church's normal giving page.

### During the offering

- A cash giver places cash or an envelope into the basket normally.
- A digital giver scans the large QR or taps the NFC mark with their phone.
- Churpay opens with the church and service already selected and General Offering preselected.
- The giver may change fund, choose an amount, pay, and receive the normal Churpay receipt.
- No donor identity is shown on the basket and no giver waits for the basket to obtain network signal.

### After the offering

1. Two ushers return the baskets to the finance point.
2. The removable inner bag is closed and given a single-use serial seal.
3. An usher scans the basket, bag, and seal into Churpay and records the handover.
4. Two authorised counters open the bag and use the existing **Count together. Submit once.** kiosk flow.
5. The cash count is linked to the service, oBasket session, bag, and seal.
6. An admin approves the count and later matches it to a bank deposit.

## 6. MVP hardware

### Required

- Lightweight, dignified basket shell with comfortable two-hand passing
- Removable washable liner or tamper-evident cash pouch
- Permanent oBasket ID as a durable QR label
- NFC tag containing the same Churpay URL
- Large, high-contrast **Scan or tap to give** surface
- Bag ID and space for a single-use numbered seal
- Church branding insert that does not obscure the giving instructions

### Explicitly excluded from MVP

- Banknote validator
- Coin validator or coin sorter
- Touchscreen or amount buttons
- Built-in card reader
- Battery, charging dock, modem, GPS, LEDs, or buzzer
- Donor/member lookup on the basket
- Live cash total or claimed cash amount before the dual count
- Automatic Section 18A receipt for anonymous cash

### Design targets

- Under 900 g empty
- Comfortable for an elderly usher to carry and for members to pass
- No exposed electronics and no charging routine
- Basket assignment completed in under 15 seconds per unit
- Public QR readable at arm's length and under typical sanctuary lighting
- Replaceable liner/pouch without replacing the basket
- Prototype build target below R1,000 per basket, excluding reusable phones/tablets already owned by the church

## 7. Churpay software changes

The current platform already provides the hardest finance controls: two different counters, personal counter PINs, a submitted cash count, admin review, and deposit matching. The oBasket MVP should extend that flow instead of creating a parallel hardware ledger.

### New records

- `offering_sessions`
- `offering_session_baskets`
- `obaskets`
- `obasket_cash_bags`
- `obasket_custody_events`

### Extensions to current records

- Add optional `offering_session_id`, `obasket_id`, `cash_bag_id`, and `seal_code` context to `church_cash_counts`.
- Attach digital payment intents to the offering session and originating basket link.
- Keep the existing payment provider, receipt, fund, transaction, and reconciliation records as the financial source of truth.

### Minimum routes

- `POST /api/admin/offering-sessions`
- `POST /api/admin/offering-sessions/:id/baskets`
- `POST /api/admin/offering-sessions/:id/handover`
- `GET /api/public/obaskets/:publicCode/context`
- Existing public giving payment-intent route with `offeringSessionId` and `obasketId` metadata
- Existing cash-count route with optional bag/custody context

### Security rules

- Public basket codes must be random, revocable identifiers, not sequential database IDs.
- Scanning a public basket link must never reveal donor names, cash totals, staff names, or internal device data.
- Admin assignment and custody actions require an authenticated church role.
- A basket can belong to only one church and one active offering session at a time.
- A sealed bag can close only one cash count.
- All assignment, seal, handover, opening, count, approval, and rejection events remain auditable.

## 8. What can come later

### oBasket Tap

A certified payment terminal or phone-based Tap to Pay can be tested as a separate module after a provider supplies a South African integration and settlement path that fits Churpay. It should not be built as a custom card reader.

### oBasket Sense

Low-power tamper, proximity, or weight sensing may be tested only if the custody pilot reveals a real control gap. Weight can indicate that contents changed; it must never be presented as an exact Rand count.

### oCount Station

A fixed finance-room accessory could scan bags/seals, guide denomination counting, print labels, and support deposits. This is a better location for serious cash-handling hardware than a passed-around basket.

### oStand

A foyer terminal remains a separate self-service product. Unlike the passed oBasket, oStand should be a stationary **hybrid South African giving point**:

- validated ZAR banknotes into a locked removable cassette;
- a separate locked drop path for coins and offering envelopes, counted later under dual control;
- Churpay QR and Paystack Scan to Pay;
- a certified contactless/card module when the provider integration is available;
- local cash-event persistence, battery backup, tamper logging, and later sync during connectivity or load-shedding failures; and
- optional donor identification only when the giver deliberately scans their member code or requests a receipt.

The first cash-capable prototype should prioritise banknotes. Coin validators are slower and more jam-prone, so loose coins can enter a sealed unverified container and be reconciled through the existing dual-counter workflow. oStand's weight, fixed position, power, and locked service access make it the appropriate place for serious cash-handling hardware. It should not dictate the ergonomics or electronics of oBasket.

## 9. Pilot plan

Pilot with 3 churches representing small, medium, and multi-service operations.

- 4 oBaskets per church
- 4 consecutive Sundays
- One default offering fund with optional fund change on the phone
- Existing Churpay/Paystack checkout for digital gifts
- Existing dual-counter kiosk flow for cash
- Serialized bags/seals and a complete custody timeline

### Success measures

- At least 95% of basket assignments completed without support
- Median setup time below 15 seconds per basket after the first Sunday
- No material delay to the normal offering movement
- 100% of sealed pilot bags linked to one submitted or explicitly voided cash count
- No duplicate digital gifts caused by basket/session metadata
- Finance team can explain the full custody trail without using a spreadsheet
- At least 2 of 3 churches ask to keep using the system after the pilot

### Stop or redesign signals

- Churches experience the scan/seal process as more work than the audit value it creates.
- Members cannot reliably scan the basket while it is moving.
- Basket assignment is frequently skipped or assigned to the wrong service.
- Physical liners or pouches are awkward, noisy, undignified, or difficult to clean.
- Churches primarily want a fixed foyer terminal rather than a passed offering basket.

## 10. Immediate prototype sequence

1. Make two non-electronic form prototypes: a traditional woven form and a clean moulded/soft-touch form.
2. Add one permanent Churpay QR/NFC identity and a removable numbered bag to each.
3. Prototype the Churpay screens for **Start offering**, **Scan baskets**, **Seal and hand over**, and the linked cash-count receipt.
4. Run a simulated service with 20-30 people before changing the production backend.
5. Use observed pass time, scan behaviour, bag handling, and counter feedback to choose the physical form.
6. Build the minimum session/custody API and run the 3-church pilot.

## 11. External constraints checked for this reset

- Paystack's programmable physical terminal is currently limited to Nigeria, so the South African MVP should not depend on it: <https://support.paystack.com/en/articles/2132994>
- Paystack supports Scan to Pay for South African businesses and customers at checkout: <https://support.paystack.com/en/articles/2128514>
- Yoco offers South African in-person payment devices and Tap to Pay on iPhone, but using it inside oBasket would require a deliberate settlement and reconciliation integration with Churpay: <https://www.yoco.com/za/blog/iphone-tap-to-pay/> and <https://www.yoco.com/za/point-of-sale/handheld-pos/>
- GoodBox validates demand for portable contactless donation hardware, but that does not remove the need to prove the South African church offering and cash-custody workflow first: <https://www.goodbox.com/product/gbx-flex/>

## 12. Working name and positioning

Keep **oBasket** as the physical product name.

Use **Project Oasis** only as the internal hardware-family programme. For churches and members, the hierarchy should stay simple:

- Churpay - the platform
- oBasket - the connected offering basket
- oStand - a future fixed giving point

Do not launch Lite, Pro, Mini, Dock, Carry, and Box variants until the first oBasket proves repeatable demand.
