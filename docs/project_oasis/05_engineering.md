# 05 Engineering

Engineering goal: build hardware that is simple for churches, serviceable for ChurPay, and realistic for manufacturers.

![oBasket Lite Annotated Engineering Sheet](../../assets/product_renders/obasket_lite_annotated.svg)

## System Architecture

```mermaid
flowchart TD
  A[Church admin creates service session] --> B[Device downloads session config]
  B --> C[Usher or user starts giving flow]
  C --> D{Input type}
  D -- Cash --> E[Coin tray or note validator event]
  D -- QR --> F[ChurPay QR flow]
  D -- NFC --> G[NFC/member lookup]
  D -- Card TBD --> H[Provider payment flow]
  E --> I[Local event queue]
  F --> I
  G --> I
  H --> I
  I --> J{Online?}
  J -- Yes --> K[Sync to ChurPay]
  J -- No --> L[Encrypted offline queue]
  L --> K
  K --> M[Admin dashboard and reconciliation]
```

## Engineering Requirements

| Area | Requirement |
|---|---|
| Device identity | Each device must be uniquely identified and paired to one church |
| Offline mode | Events must continue when internet is unavailable |
| Event sync | Events must be idempotent and safe to replay |
| Battery | Portable devices need visible battery state |
| Tamper | Enclosure and drawer tamper events must be logged |
| Cash | Cash must be physically isolated from electronics |
| Serviceability | Battery, display, scanner, lock, and drawer should be replaceable |
| Security | Device credentials must be revocable |

## oBasket Lite Engineering Focus

- Keep the top electronics bay separate from the cash path.
- Keep drawer removal separate from electronics access.
- Protect display and scanner from coin debris.
- Use keyed internal connectors.
- Use service panels with threaded inserts.
- Add clear manufacturing test points.

## Reliability Targets

Initial targets:

- 8 to 12 hour service-day battery life
- 100 percent event persistence during offline mode
- No event duplication after replay
- Tamper event generated within one second of trigger
- Drawer removal event generated reliably

Final production targets: TBD after pilot data.

## Engineering Risks

- Device weight exceeds usher comfort.
- Note validator increases depth and cost.
- Coin counting is unreliable in MVP.
- Battery pack certification adds time.
- Card-present payment path creates compliance dependency.
- Church Wi-Fi causes delayed sync.

## Risk Reduction

- Pilot QR-first and cash-tracking-first.
- Use finance cash count as source of truth for anonymous cash.
- Add card-present payments only after provider path is confirmed.
- Start with 3D printed and CNC prototypes before tooling.
