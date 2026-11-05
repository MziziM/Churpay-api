# Churpay card machine

Churpay's app for WAPPoint card machines (PrintPOS / MiniPOS). It runs next to WAPPoint's payment app, WiseCashier. An usher picks the giver, the amount and the fund, and WiseCashier takes the card. The gift then lands in Churpay like any other gift, with the member, fund, receipt and 18A.

## How a gift is recorded

1. The app asks the API to start a gift: `POST /api/card-machine/gifts`. This creates a PENDING payment intent with provider `wappoint` and channel `card_machine`.
2. The app hands the amount to WiseCashier through the intent `com.wiseasy.transaction.call` (SALE, amount in cents, our order number, notifyUrl).
3. WiseCashier's answer is shown to the giver and sent to the API: `POST /api/card-machine/gifts/:id/terminal-result`. That answer **never** marks a gift as paid. A decline or a cancel only closes the gift.
4. WAPPoint's server sends the signed result to `POST /webhooks/paycloud`. Only that signed notice makes the gift PAID. It goes through the same handler as Paystack gifts, so receipts, WhatsApp and 18A work as usual.

Churpay adds no fee to these gifts. WAPPoint pays the money out to the church directly, so these gifts are never part of Churpay's own payouts.

## Look

The app uses the member app's own pieces: `../src/components/ui` (theme, tiles, rows, avatars, buttons) and `../src/illustrations`. It shows them in the church's picture palette, with the church's logo and cover photo. `metro.config.js` lets it read those folders. Every package comes from this folder's `node_modules`.

## Switching it on (server env)

- `CARD_MACHINE_CHURCH_IDS=<church id,…>` turns it on for pilot churches. `CARD_MACHINE_ENABLED=1` turns it on for all churches.
- `PAYCLOUD_APP_ID` is the 18-character appId from WAPPoint. Without it, every machine runs in **practice mode**: no card is charged and nothing is recorded.
- `PAYCLOUD_GATEWAY_PUBLIC_KEY` is WAPPoint's gateway public key (PEM, or the bare base64). Without it, `/webhooks/paycloud` refuses every notice.

Each machine signs in once with a church device login in mode `CARD` (`POST /api/admin/device-accounts` with `deviceMode: "CARD"`, allowed only while switched on). Ushers then sign in on the machine with their personal counter PIN.

## Still to confirm with WAPPoint (first live test)

- The field names in the result notice. They are not in the public docs; `readPaycloudNotice()` in `churpay-api/src/card-machine.js` accepts the likely names.
- Whether `sign` is base64 or base64url. Both are accepted.
- Printing a slip (WiseCashier `PRINT`), which is not built yet.

## Run

```bash
npm install
EXPO_PUBLIC_API_BASE_URL=http://localhost:4017/api npx expo start --web --port 8095   # browser preview, practice mode
npx expo prebuild -p android && cd android && ./gradlew assembleRelease              # APK for the terminal
npm test                                                                              # money/keypad tests
```
