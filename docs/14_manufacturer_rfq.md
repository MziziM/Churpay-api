# 14 - Manufacturer RFQ

Project: Project Oasis by ChurPay  
Document: Manufacturer Request for Quote  
Version: Draft v1.0  
Primary product for RFQ: oBasket Lite  
Secondary products: oStand, oBox, oMini, oDock, oCarry  

## RFQ Purpose

ChurPay is requesting manufacturing input and indicative pricing for the Project Oasis hardware ecosystem. The first priority is oBasket Lite, a portable smart offering basket for church ushers that supports cash handling, QR/NFC/member lookup, offline mode, battery monitoring, tamper detection, and ChurPay cloud sync.

This RFQ is for feasibility, prototype cost, small-batch cost, tooling guidance, and manufacturing risk assessment. It is not a final production order.

## Confidentiality

Supplier NDA status: TBD  
Do not share drawings, product names, device concepts, software flows, or pricing outside the quoting team without written approval from ChurPay.

## Product Scope

### oBasket Lite

Portable smart offering basket with:

- Matte black enclosure
- Teal LED feedback
- Carry handle
- Top display
- Pour-style coin tray
- Note validator slot
- QR scanner or QR handoff
- NFC reader
- Main electronics bay
- Rechargeable battery
- Removable locked cash drawer
- Tamper detection
- Offline event queue

### oStand

Self-service foyer giving kiosk with touchscreen, QR/NFC/card support where available, and secure kiosk mode.

### oBox

Wall-mounted digital giving terminal. MVP excludes open cash handling.

### oMini

Child-friendly giving station with adult-controlled workflow.

### oDock

Charging and storage dock for multiple portable devices.

### oCarry

Protective transport case.

## Requested Quote Outputs

Please provide:

1. Prototype cost estimate
2. Small-batch cost estimate at 10 units, 25 units, 50 units, 100 units
3. Production cost estimate at 500 units and 1,000 units
4. Tooling estimate if injection moulding is recommended
5. Lead time for prototype, tooling, pilot, and production
6. Recommended materials
7. Recommended manufacturing process
8. Recommended payment and cash modules
9. Assembly cost estimate
10. Quality control process
11. Packaging estimate
12. Warranty and failure handling proposal
13. Known risks and design changes recommended by supplier

## Required Supplier Capabilities

Please mark each as Yes, No, or Partner Required.

| Capability | Supplier Response |
|---|---|
| Industrial design for electronics enclosure | TBD |
| CAD design for injection moulding | TBD |
| 3D printed or CNC prototypes | TBD |
| Plastic injection moulding | TBD |
| Sheet metal or internal bracket fabrication | TBD |
| PCB assembly | TBD |
| Cable harness assembly | TBD |
| Battery pack sourcing | TBD |
| Note validator sourcing | TBD |
| Coin validator or coin tray design | TBD |
| Kiosk fabrication | TBD |
| Final box-build assembly | TBD |
| Functional test fixture design | TBD |
| Packaging design | TBD |
| Export to South Africa | TBD |

## oBasket Lite Mechanical Questions

Please answer:

1. Can the target size of 260 mm x 260 mm x 315 mm support the required components?
2. Is a sub-2 kg target realistic with a note validator, battery, handle, lock, and drawer?
3. Which material is recommended for a matte black body: ABS, PC-ABS, or another material?
4. What wall thickness do you recommend for durability and tooling?
5. Can the cash drawer be removable without exposing electronics?
6. How should the handle be mounted to survive weekly carrying?
7. What process do you recommend before injection tooling?
8. What parts should be modular for service and repair?

## Electronics Questions

Please answer:

1. Which controller architecture do you recommend for this device class?
2. Can you support ESP32-class firmware development or only hardware assembly?
3. Can you source or integrate NFC, QR scanner, note validator, and battery modules?
4. Can you build PCB assemblies and harnesses?
5. Can you support functional testing and firmware flashing?
6. What battery capacity do you recommend for up to 12 hours of service-day use?
7. What safety documents can be supplied for battery packs?

## Cash Handling Questions

Please answer:

1. Can you source a note validator that supports South African Rand?
2. What is the minimum internal space required for the note validator?
3. What jam-clearing access does the note validator require?
4. Do you recommend a full coin validator or a poured coin tray plus manual finance count for MVP?
5. Can the drawer be designed with rails, lock, and removal sensor?

## Compliance And Certification

Do not assume or quote fake certifications. Please list only certifications you can document.

Areas to identify:

- Battery safety and transport
- Radio module documentation
- Electrical safety
- Material safety
- Payment hardware requirements if relevant
- South African import/labelling needs

Final compliance plan: TBD.

## Quote Assumptions

Unless otherwise stated:

- Color: matte black body with teal accent
- Currency: quote in ZAR or USD, clearly marked
- Payment integration: QR/NFC/member lookup first; card-present support TBD
- Certification: not included unless explicitly itemized
- Packaging: individual protective packaging required
- ChurPay software/cloud development not included in manufacturing quote

## Evaluation Criteria

ChurPay will evaluate suppliers by:

- Engineering honesty and clarity
- Ability to prototype quickly
- Manufacturing experience
- Cost realism
- Quality control process
- Communication speed
- Willingness to flag risks
- Ability to support South African deployment
- Long-term support/spares plan

## Attachments To Include With RFQ

- `README.md`
- `docs/03_obasket_lite.md`
- `docs/07_electronics.md`
- `docs/08_mechanical_design.md`
- `docs/09_manufacturing.md`
- `bom/obasket_lite_bom.csv`
- `diagrams/wiring_notes.md`
- `assets/diagrams/hardware_architecture.mmd`

