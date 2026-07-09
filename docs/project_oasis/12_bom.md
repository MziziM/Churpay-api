# 12 BOM

The bill of materials is currently estimate-level. It should be updated after supplier quotes, prototype builds, and component selection.

## Source BOM Files

- `bom/obasket_lite_bom.csv`
- `bom/ostand_bom.csv`

## oBasket Lite BOM Summary

| Category | Major Items | Cost Risk |
|---|---|---|
| Enclosure | Main shell, top lid, LED diffuser | Medium to high until tooling known |
| Cash handling | Coin tray, note validator, drawer, lock | High |
| Electronics | Controller, display, QR, NFC, storage | Medium |
| Power | Battery, BMS, USB-C charging | Medium to high |
| Security | Tamper switch, drawer sensor, secure element TBD | Medium |
| Feedback | Teal LED, speaker/buzzer | Low |
| Assembly | Harnesses, screws, inserts, labor, QC | Medium |

## oStand BOM Summary

| Category | Major Items | Cost Risk |
|---|---|---|
| Structure | Kiosk stand, base plate, head unit | High due to metalwork/shipping |
| Display | Tablet or touchscreen | High |
| Payment/input | QR, NFC/card reader | Medium to high |
| Power | Mains PSU, optional UPS | Medium |
| Security | Locking panel, cable routing, tamper switch | Medium |
| Assembly | Kiosk assembly and test | Medium |

## BOM Control Rules

- Every component must have a supplier, part number, or TBD marker.
- Avoid single-source parts where possible.
- Separate prototype BOM from production BOM.
- Keep payment-provider parts in a separate category.
- Track lead time and MOQ.
- Track replacement parts separately.

## Open BOM Decisions

- Final note validator model
- Coin validation vs coin intake sensor
- Controller architecture
- Battery pack
- Display size
- Secure element
- Cellular module
- Cash drawer material
- Injection moulding approach

