---
title: Project Oasis Hardware Design Bible v1.0
author: ChurPay
status: PDF-ready export
generated: 2026-06-28T17:13:48.625Z
---

<style>
@page { size: A4; margin: 18mm; }
body { font-family: Arial, sans-serif; line-height: 1.45; color: #111; }
h1, h2, h3 { page-break-after: avoid; }
table { width: 100%; border-collapse: collapse; font-size: 0.9em; }
th, td { border: 1px solid #d7dddc; padding: 6px 8px; vertical-align: top; }
th { background: #eef7f5; }
code, pre { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }
pre { white-space: pre-wrap; background: #f6f8f7; border: 1px solid #d7dddc; padding: 12px; border-radius: 6px; }
.page-break { page-break-before: always; break-before: page; }
</style>

# Project Oasis Hardware Design Bible v1.0

ChurPay hardware ecosystem

Generated: 2026-06-28T17:13:48.625Z

## Table Of Contents

1. Cover - `docs/project_oasis/01_cover.md`
2. Executive Summary - `docs/project_oasis/02_executive_summary.md`
3. Product Family - `docs/project_oasis/03_product_family.md`
4. Industrial Design - `docs/project_oasis/04_industrial_design.md`
5. Engineering - `docs/project_oasis/05_engineering.md`
6. PCB - `docs/project_oasis/06_pcb.md`
7. Electronics - `docs/project_oasis/07_electronics.md`
8. Manufacturing - `docs/project_oasis/08_manufacturing.md`
9. Assembly - `docs/project_oasis/09_assembly.md`
10. Packaging - `docs/project_oasis/10_packaging.md`
11. Factory Requirements - `docs/project_oasis/11_factory_requirements.md`
12. BOM - `docs/project_oasis/12_bom.md`
13. Cost Analysis - `docs/project_oasis/13_cost_analysis.md`
14. Quality Control - `docs/project_oasis/14_quality_control.md`
15. Shipping - `docs/project_oasis/15_shipping.md`
16. Warranty - `docs/project_oasis/16_warranty.md`
17. ChurPay Software - `docs/project_oasis/17_churpay_software.md`
18. Investor Deck - `docs/project_oasis/18_investor_deck.md`

<div class="page-break"></div>

# 1. Cover

_Source: `docs/project_oasis/01_cover.md`_

# 01 Cover

Project Oasis by ChurPay  
Hardware Design Bible v1.0  
PDF-ready manufacturer and investor pack  

## Document Control

| Field | Value |
|---|---|
| Project | Project Oasis |
| Company | ChurPay |
| Product family | oBasket Lite, oBasket Pro, oStand, oBox, oMini, oDock, oCarry |
| Version | v1.0 |
| Status | Concept and MVP engineering package |
| Date | 2026-06-28 |
| Primary audience | Manufacturers, electronics engineers, investors, ChurPay product team |

## Brand Colors

- Matte black
- Teal
- White

## Primary MVP

oBasket Lite is the first recommended MVP. It is a portable smart offering basket carried by ushers during church services. It supports cash intake, QR/NFC/member lookup, offline sync, tamper logging, battery monitoring, and ChurPay cloud connection.

## Visual Direction

The visual pack should feel like a premium manufacturer brief: matte black product boards, teal status accents, white engineering panels, and direct callouts for dimensions, access points, BOM, materials, suppliers, and commercial model.

![oBasket Design and Engineering Master Pack Cover](../assets/product_renders/obasket_master_pack_cover.svg)

![oBasket Design and Engineering Master Pack Board](../assets/product_renders/obasket_master_pack_board.svg)

## Important Note

This package is not a certification claim, final manufacturing drawing, or purchase order. All certifications, supplier claims, final tooling choices, payment provider support, and battery compliance requirements are TBD until verified with qualified partners.

<div class="page-break"></div>

# 2. Executive Summary

_Source: `docs/project_oasis/02_executive_summary.md`_

# 02 Executive Summary

Project Oasis brings ChurPay into the physical spaces where churches already receive giving. The system combines smart offering hardware, kiosk hardware, wall terminals, child-safe giving stations, charging/storage accessories, and ChurPay cloud software.

## Problem

Churches often collect giving through multiple disconnected methods:

- Cash baskets
- EFT references
- QR codes
- Card machines
- Spreadsheets
- Manual finance counts

This creates slow reconciliation, fragmented donor records, weak service-level reporting, and unnecessary finance admin.

## Solution

Project Oasis turns physical giving moments into structured ChurPay records. It does not force churches to abandon familiar worship flows. Instead, it adds hardware that connects those flows to finance, member records, service sessions, and audit logs.

## Product Family

| Product | Role |
|---|---|
| oBasket Lite | Portable smart offering basket for ushers |
| oBasket Pro | Premium portable version for larger churches and events |
| oStand | Foyer self-service giving kiosk |
| oBox | Wall-mounted giving terminal |
| oMini | Children's giving station |
| oDock | Charging and storage dock |
| oCarry | Protective carry case |

## Recommended MVP Path

1. Build oBasket Lite alpha prototype.
2. Pilot QR, NFC/member lookup, cash session tracking, offline sync, tamper logging, and battery monitoring.
3. Keep full card-present payment and full coin validation as later-stage features until provider and supplier paths are verified.
4. Build oStand next using more available kiosk manufacturing methods.
5. Add oBox, oMini, oDock, and oCarry after core device management is stable.

## Commercial Model

Possible models:

- Once-off hardware purchase
- Monthly hardware rental
- Device management subscription
- ChurPay Growth/Church+ bundle
- Premium support and replacement plan

## Key Unknowns

- Final payment certification path
- Final card/NFC provider integration
- Final note validator model for South African Rand
- Final battery pack and transport requirements
- Final tooling and enclosure cost
- Final supplier selection

## Success Criteria

The first oBasket Lite pilot should prove:

- Ushers can carry the device comfortably.
- Givers understand how to give without training.
- Cash can be handled securely.
- Offline mode works during real services.
- Device events sync to ChurPay without duplicates.
- Finance teams can reconcile faster than their current process.

<div class="page-break"></div>

# 3. Product Family

_Source: `docs/project_oasis/03_product_family.md`_

# 03 Product Family

Project Oasis is a family, not one device. The products share brand, software, device management, and reporting infrastructure.

![oBasket Product Family Master Pack Board](../assets/product_renders/obasket_master_pack_board.svg)

## Family Map

| Product | Placement | Primary User | Primary Job | MVP Priority |
|---|---|---|---|---|
| oBasket Lite | Sanctuary rows | Ushers and members | Portable offering collection | 1 |
| oBasket Pro | Sanctuary/events | Larger church teams | Premium portable collection | 6 |
| oStand | Foyer | Members and visitors | Self-service giving kiosk | 2 |
| oBox | Wall | Members and visitors | Permanent digital giving point | 3 |
| oMini | Children's ministry | Children, parents, teachers | Child-safe giving education | 4 |
| oDock | Finance room | Finance/facilities team | Charging and storage | 5 |
| oCarry | Transport/storage | Ushers and support teams | Protective movement and storage | 5 |

## oBasket Lite

Purpose: portable smart offering basket for ushers.

Core features:

- Carry handle
- Top display
- Pour-style coin tray
- Note validator path
- QR/NFC/member lookup
- Removable locked cash drawer
- Offline event queue
- Teal LED feedback
- Battery monitoring

## oBasket Pro

Purpose: premium portable version for larger churches, conferences, and events.

Potential upgrades:

- Larger display
- Stronger enclosure
- Larger battery
- Better scanner
- Optional printer
- Optional cellular
- Stronger tamper system

## oStand

Purpose: foyer self-service kiosk.

Use cases:

- Giving
- Projects
- Event payments
- Pledges
- Member lookup
- Visitor giving

## oBox

Purpose: wall-mounted giving terminal.

MVP direction:

- Avoid open cash handling.
- Focus on QR, NFC/member lookup, and digital giving.
- Use tamper detection and wall mounting.

## oMini

Purpose: child-friendly giving station for children's ministry.

Rules:

- Parent/teacher controlled.
- No unsupervised card payments.
- Locked coin area.
- Gentle feedback.
- Clear child safety review before launch.

## oDock

Purpose: charge and store multiple portable devices.

Core requirements:

- Per-slot charging
- Per-slot status LED
- Heat management
- Optional lock bar
- Optional overnight sync

## oCarry

Purpose: protect devices during transport and storage.

Core requirements:

- Foam insert
- Accessory pouch
- Label window
- Lock loop
- Durable handle

<div class="page-break"></div>

# 4. Industrial Design

_Source: `docs/project_oasis/04_industrial_design.md`_

# 04 Industrial Design

Project Oasis hardware should look trustworthy, calm, and church-appropriate. It must not feel like a toy, generic POS terminal, or overdesigned gadget.

## Design Language

![oBasket Lite Annotated Industrial Design Sheet](../assets/product_renders/obasket_lite_annotated.svg)

| Attribute | Direction |
|---|---|
| Body | Matte black |
| Accent | Teal LED and brand signal |
| Contrast | White display and instruction areas |
| Surfaces | Fine matte texture |
| Edges | Soft radius, easy to carry and clean |
| Hardware | Satin dark metal or brushed metal where required |

## Brand Rules

- Matte black is the main product body.
- Teal is used for status, success, active states, and brand accents.
- White is used for readable display areas and high-contrast labels.
- Avoid excessive lighting.
- Avoid glossy high-touch surfaces.
- Avoid decorative panels that complicate cleaning.

## oBasket Lite Form

Target envelope:

- Width: 260 mm
- Depth: 260 mm
- Height: 315 mm excluding raised handle
- Target weight: under 2 kg if possible

Key form elements:

- Rounded cube body
- Raised carry handle
- Recessed top display
- Coin tray sized for poured coins
- Note slot similar to vending machine note intake
- Teal LED line or status bar
- Bottom removable locked drawer

## Human Factors

The device must work for volunteers, elderly members, visitors, and finance teams.

Design checks:

- One-hand carry
- Two-hand pass
- Table placement
- Top screen readability
- Note insertion angle
- Coin pouring angle
- Drawer removal by finance team
- Cleaning after coin/cash use

## Accessibility

- Large touch targets
- High contrast display
- Text confirmation, not only color
- Low-volume sound feedback
- Clear offline and low battery states
- No small removable parts on public surfaces

## Product Consistency

All Project Oasis devices should share:

- Matte black body
- Teal status cue
- ChurPay/oBasket mark placement
- Simple screen language
- Durable serviceable hardware

<div class="page-break"></div>

# 5. Engineering

_Source: `docs/project_oasis/05_engineering.md`_

# 05 Engineering

Engineering goal: build hardware that is simple for churches, serviceable for ChurPay, and realistic for manufacturers.

![oBasket Lite Annotated Engineering Sheet](../assets/product_renders/obasket_lite_annotated.svg)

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

<div class="page-break"></div>

# 6. PCB

_Source: `docs/project_oasis/06_pcb.md`_

# 06 PCB

PCB work should be staged. Do not design a final custom board until component choices and enclosure layout are stable.

## PCB Strategy

| Stage | PCB Approach |
|---|---|
| Bench prototype | Development boards and breakout modules |
| Alpha prototype | Small interface PCB for sensors, LEDs, and power distribution |
| Pilot build | Custom controller/interface PCB with test points |
| Production | DFM-reviewed PCB with manufacturing test fixture |

## Recommended Boards

### Main Controller Board

Purpose:

- Host controller or interface to controller module
- Local storage
- Secure element TBD
- Communication buses
- Sensor inputs
- LED/speaker outputs

### Power Board

Purpose:

- Battery input
- BMS/fuel gauge interface
- Charging input
- Dock charging input TBD
- Protected power rails

### Sensor Interface Board

Purpose:

- Drawer switch
- Enclosure tamper switch
- Coin tray sensor
- Note validator signal interface
- Optional shock sensor TBD

### LED/Status Board

Purpose:

- Teal LED feedback
- Status points
- Cable reduction around top lid

## PCB Design Requirements

- Use keyed connectors.
- Include clear silkscreen labels.
- Include test pads for factory QC.
- Keep high-current traces separate from signal lines.
- Protect exposed external interfaces.
- Add reverse polarity and overcurrent protection where practical.
- Use mounting holes and strain relief support.

## Test Points

Required test points:

- Battery voltage
- 5V rail
- 3.3V rail
- Charge status
- Tamper input
- Drawer sensor input
- LED output
- NFC communication
- QR scanner communication
- Note validator communication

## Unknowns

- Final controller architecture
- Final secure element
- Final note validator interface
- Final NFC/payment provider interface
- Final dock charging strategy
- Final PCB stackup
- Final compliance requirements

<div class="page-break"></div>

# 7. Electronics

_Source: `docs/project_oasis/07_electronics.md`_

# 07 Electronics

Electronics must support reliable weekly use, offline behavior, cash security, and clear serviceability.

## Electronics Blocks

```mermaid
flowchart LR
  BAT[Battery Pack] --> BMS[BMS and Fuel Gauge]
  USB[USB-C Charging] --> BMS
  BMS --> MCU[Main Controller]
  MCU --> DISP[Display]
  MCU --> QR[QR Scanner or Camera]
  MCU --> NFC[NFC Reader]
  MCU --> NOTE[Note Validator]
  MCU --> COIN[Coin Tray Sensor]
  MCU --> DRAWER[Drawer Sensor]
  MCU --> TAMPER[Tamper Switch]
  MCU --> LED[Teal LED Feedback]
  MCU --> SPK[Speaker or Buzzer]
  MCU --> STORE[Local Event Storage]
  MCU <--> CLOUD[ChurPay Device API]
```

## Controller Options

| Option | Best For | Notes |
|---|---|---|
| ESP32-class MCU | oBasket Lite MVP, oMini, simple oBox | Low cost, wireless included, limited rich UI |
| Linux SBC | oStand, oBasket Pro | Better UI and camera support, higher power |
| Commercial Android terminal | Payment-heavy version | Faster payment path, less industrial design control |

Final controller choice: TBD.

## Power

Portable devices:

- Rechargeable lithium battery
- BMS and fuel gauge
- USB-C charging
- Low battery warning
- Critical battery shutdown
- Dock charging path TBD

Fixed devices:

- Mains power supply
- Optional UPS/battery backup
- Concealed power routing

Battery compliance and shipping requirements: TBD.

## Inputs

- Touch display
- QR scanner or camera
- NFC reader
- Note validator
- Coin tray sensor
- Drawer sensor
- Tamper switch
- Optional shock sensor TBD

## Outputs

- Teal LED feedback
- Display confirmation
- Speaker or buzzer
- Admin dashboard event

## Cash Handling Notes

- Coin tray should support pouring coins.
- Full coin validation is optional and likely later-stage.
- Note validator should support South African Rand if selected.
- MVP may use note/cash intake events plus finance count as source of truth.

## Connectivity

Minimum:

- Wi-Fi
- Bluetooth for setup/pairing

Optional:

- 4G/LTE
- Ethernet for fixed devices

## Electronics Risks

- Note validator power requirements
- Battery heat during charging
- Weak Wi-Fi in church buildings
- NFC/payment provider constraints
- Cable damage from drawer movement
- Coin debris entering connectors

<div class="page-break"></div>

# 8. Manufacturing

_Source: `docs/project_oasis/08_manufacturing.md`_

# 08 Manufacturing

Manufacturing should start with learning, not tooling. Project Oasis has cash handling, electronics, battery, and church workflow risk. Those must be validated before committing to injection mould tooling.

## Recommended Manufacturing Stages

| Stage | Quantity | Purpose |
|---|---:|---|
| Bench prototype | 1 - 2 | Prove electronics and sync |
| Form prototype | 1 - 3 | Prove size, handle, drawer, cash path |
| Alpha prototype | 3 - 5 | Integrated device testing |
| Church pilot | 10 - 20 | Real service validation |
| EVT | 25 - 50 | Engineering validation |
| DVT | 50 - 100 | Design validation |
| PVT | TBD | Production validation |

## Prototype Process

Recommended:

- 3D printed enclosure
- CNC or laser-cut internal brackets
- Off-the-shelf handle, lock, and drawer hardware
- Off-the-shelf display, NFC, QR, and battery modules
- Optional off-the-shelf note validator

Avoid:

- Injection tooling before alpha pilot
- Custom PCB before component layout stabilizes
- Custom battery pack before runtime requirements are measured

## Production Process Options

| Part | Prototype | Production |
|---|---|---|
| Main shell | 3D print/CNC | Injection moulded ABS or PC-ABS |
| Internal frame | Laser-cut metal | Stamped or CNC metal |
| Cash drawer | Fabricated box | Metal or reinforced moulded drawer |
| Top lens | CNC polycarbonate | Tool-cut polycarbonate |
| Handle | Off-the-shelf | Custom or semi-custom metal/silicone |
| Kiosk body | Off-the-shelf stand | Powder-coated steel fabrication |

## Material Notes

- Matte black finish must be consistent across batches.
- PC-ABS may be preferred for durability, final selection TBD.
- Cash drawer material should resist bending and tampering.
- LED diffuser should not create harsh glare in dark sanctuary settings.

## DFM Priorities

- Reduce part count.
- Keep cash path serviceable.
- Use screws and threaded inserts in service areas.
- Avoid glue for repairable parts.
- Keep electronics away from dust and coins.
- Add factory test access.
- Standardize connectors across product family where possible.

## Manufacturing Risks

- Note validator dimensions change late.
- Battery pack lead time delays pilot.
- Matte finish inconsistency.
- Cash drawer tolerance issues.
- Handle boss cracking.
- Tooling before church workflow is proven.

<div class="page-break"></div>

# 9. Assembly

_Source: `docs/project_oasis/09_assembly.md`_

# 09 Assembly

Assembly instructions must be simple enough for repeatable small-batch builds and strict enough for factory QC.

## oBasket Lite Assembly Sequence

1. Inspect enclosure parts and internal brackets.
2. Install threaded inserts.
3. Install handle bosses and handle assembly.
4. Install top display and display lens.
5. Install QR scanner/camera.
6. Install NFC reader.
7. Install note validator and validate note path.
8. Install coin tray and sensor.
9. Install LED diffuser and LED board.
10. Install speaker/buzzer.
11. Install battery pack, BMS, and power board.
12. Install main controller board.
13. Connect sensor harnesses.
14. Install drawer rails and drawer sensor.
15. Fit lockable cash drawer.
16. Close service panels.
17. Flash firmware.
18. Run functional QC.
19. Apply serial number label.
20. Package device.

## Assembly Principles

- Use keyed connectors.
- Label internal harnesses.
- Keep power wiring away from moving drawer parts.
- Keep cash path separate from electronics bay.
- Use torque guidance for handle and bracket screws, final values TBD.
- Record serial number and firmware version at final test.

## Serviceable Parts

Design for replacement of:

- Battery
- Display
- QR scanner
- NFC reader
- Note validator
- Lock
- Drawer
- Handle
- LED board
- Speaker/buzzer

## Factory Test During Assembly

Minimum tests:

- Power-on
- Charging
- Battery percentage reporting
- Display
- QR scan
- NFC read
- Note validator accept signal where fitted
- Coin tray sensor
- Drawer inserted/removed
- Tamper switch
- LED states
- Speaker/buzzer
- Wi-Fi connection
- Offline queue
- Sync to test server

## Assembly Risks

- Wrong connector orientation
- Display cable damage
- Drawer sensor misalignment
- Note validator jam due to poor alignment
- Handle weakness
- Battery cable strain

<div class="page-break"></div>

# 10. Packaging

_Source: `docs/project_oasis/10_packaging.md`_

# 10 Packaging

Packaging must protect hardware in local transport, courier delivery, storage rooms, and event movement.

## Packaging Goals

- Protect display, handle, lock, and drawer.
- Keep accessories organized.
- Show model and serial number clearly.
- Include safe setup instructions.
- Support returns and warranty inspections.

## oBasket Lite Packaging

Recommended contents:

- oBasket Lite device
- Charger or power supply
- Quick start guide
- Admin pairing card
- Drawer key or key management envelope
- Cleaning guidance
- Warranty/support card
- Serial number label

Protective design:

- Molded pulp or foam inserts
- Handle protection
- Screen protection film
- Drawer locked during transport
- Separate accessory pocket

## oStand Packaging

oStand is larger and may require:

- Split packaging for base and head unit
- Corner protection
- Screen protection
- Bolt/fastener pack
- Assembly instructions
- Installation checklist

## Label Requirements

Labels should include:

- Product name
- Serial number
- Model
- ChurPay support contact
- Power input
- Battery warning if applicable
- Certification marks only if verified

Final regulatory text: TBD.

## Packaging Test Ideas

- Drop test procedure TBD
- Vibration/courier handling simulation TBD
- Screen protection test
- Handle protection test
- Accessory retention check

## Packaging Risks

- Heavy kiosk shipping cost
- Battery shipping restrictions
- Drawer key loss
- Screen damage
- Accessories separated from device

<div class="page-break"></div>

# 11. Factory Requirements

_Source: `docs/project_oasis/11_factory_requirements.md`_

# 11 Factory Requirements

This section defines what ChurPay should expect from a manufacturing partner.

## Required Capabilities

| Capability | Required For |
|---|---|
| Electronics enclosure DFM | oBasket Lite, oBox, oMini |
| 3D printed/CNC prototypes | Alpha builds |
| Plastic injection moulding | Production enclosures |
| Sheet metal fabrication | oStand, internal brackets, drawers |
| PCB assembly | Controller and sensor boards |
| Cable harness assembly | All connected devices |
| Battery sourcing | Portable devices |
| Functional test fixture | Production QC |
| Box-build assembly | Final hardware |
| Packaging design | All products |

## Factory Documentation Required

Supplier should provide:

- Quote assumptions
- Lead times
- MOQ
- Material recommendations
- Tooling estimate
- Sample photos
- Datasheets for modules
- Battery documents
- QC procedure
- Warranty terms
- Packaging proposal

## RFQ Questions

Ask every factory:

1. Can you build prototypes before tooling?
2. Can you support matte black PC-ABS or ABS?
3. Can you source note validators supporting South African Rand?
4. Can you support QR/NFC module integration?
5. Can you assemble and test battery-powered devices?
6. Can you export to South Africa?
7. Can you provide replacement parts?
8. Can you support serial number tracking?
9. Can you provide functional test records per device?
10. What certifications can you document?

## Factory Acceptance Criteria

Before pilot production, factory must demonstrate:

- Working sample unit
- Repeatable assembly process
- Functional test pass records
- Stable matte finish sample
- Drawer and lock alignment
- Battery charge test
- Sensor test
- Packaging sample

## Red Flags

- Claims of certification without documents
- Refusal to provide datasheets
- No sample process
- Unclear lead times
- High MOQ before prototype
- No support for service parts
- Poor communication on engineering risks

<div class="page-break"></div>

# 12. BOM

_Source: `docs/project_oasis/12_bom.md`_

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

<div class="page-break"></div>

# 13. Cost Analysis

_Source: `docs/project_oasis/13_cost_analysis.md`_

# 13 Cost Analysis

Currency: South African Rand (ZAR)  
Status: Estimate only  

## Cost Principles

- Prototype costs are not production costs.
- Final pricing requires supplier quotes.
- Hardware rental must include warranty, support, replacement, and financing risk.
- Payment-provider costs are not included unless explicitly stated.
- Certifications and tooling are TBD.

## Product Cost Summary

| Product | Estimated MVP Build Cost | Possible Retail Price | Possible Rental |
|---|---:|---:|---:|
| oBasket Lite | R3,300 - R5,500 | R3,999 - R6,999 | R199 - R399/mo |
| oBasket Pro | R6,500 - R11,000 | R9,999 - R16,999 | R499 - R899/mo |
| oStand | R7,500 - R18,000 | R14,999 - R29,999 | R799 - R1,999/mo |
| oBox | R2,800 - R6,500 | R5,999 - R11,999 | R299 - R699/mo |
| oMini | R1,200 - R3,000 | R2,499 - R5,999 | R149 - R299/mo |
| oDock | R1,800 - R4,500 | R3,999 - R8,999 | R199 - R499/mo |
| oCarry | R450 - R1,500 | R999 - R2,499 | Bundled |

## oBasket Lite Cost Drivers

High:

- Note validator
- Custom enclosure
- Battery and BMS
- Display
- Lockable drawer

Medium:

- QR/NFC hardware
- Assembly labor
- QC testing
- Packaging

Low:

- LED feedback
- Buzzer
- Labels

## Cost Reduction Levers

- QR-first MVP
- Manual cash count instead of full coin validation
- Off-the-shelf battery during prototype
- Smaller display
- No printer in early builds
- Optional cellular instead of standard cellular
- Delay injection tooling until pilot success

## Pricing Risks

- Import duties and shipping
- Warranty replacements
- Battery documentation
- Payment-provider hardware
- Tooling amortization
- Support labor
- Low-volume assembly cost

<div class="page-break"></div>

# 14. Quality Control

_Source: `docs/project_oasis/14_quality_control.md`_

# 14 Quality Control

Quality control must be built into the device process before pilot deployment.

## Incoming QC

Check:

- Enclosure finish
- Display modules
- Battery packs
- Locks and drawers
- Note validators
- QR scanner/camera modules
- NFC modules
- PCB assemblies
- Cable harnesses

## In-Process QC

During assembly:

- Verify connector orientation.
- Verify cable strain relief.
- Verify drawer sensor alignment.
- Verify tamper switch contact.
- Verify handle mount strength.
- Verify display fit and lens cleanliness.

## Final Functional QC

Minimum final test:

- Power on
- Charge
- Battery percent
- Display
- QR scan
- NFC read
- Note validator signal where fitted
- Coin tray sensor
- Drawer open/remove
- Tamper switch
- Teal LED states
- Speaker/buzzer
- Wi-Fi
- Offline queue
- Sync to test server
- Serial number record

## Pilot Acceptance Test

Before sending a pilot device to a church:

- Run a simulated full service session.
- Queue events offline and replay them.
- Confirm no duplicate events.
- Remove and reinsert drawer.
- Trigger tamper event.
- Charge to full and discharge under normal use.
- Confirm dashboard shows battery, network, and last sync.

## Quality Records

Each device should have:

- Serial number
- Assembly date
- Firmware version
- QC operator
- Test result
- Battery test result
- Known deviations
- Shipped date

## Failure Categories

- Dead on arrival
- Power/charging failure
- Sync failure
- Sensor failure
- Drawer/lock failure
- Display failure
- Physical damage
- User workflow issue

<div class="page-break"></div>

# 15. Shipping

_Source: `docs/project_oasis/15_shipping.md`_

# 15 Shipping

Shipping strategy must account for batteries, fragile displays, locks, keys, and heavy kiosk hardware.

## Shipping Modes

| Product | Likely Shipping Method |
|---|---|
| oBasket Lite | Courier parcel with protective inserts |
| oBasket Pro | Courier parcel or small freight |
| oStand | Freight or split cartons |
| oBox | Courier parcel |
| oMini | Courier parcel |
| oDock | Courier parcel |
| oCarry | Courier parcel |

## South Africa Deployment Notes

- Confirm plug type and power adapter requirements.
- Confirm battery transport requirements.
- Keep serial number visible on carton and device.
- Include setup and support card.
- Track device assignment before shipping to church.

## China To South Africa Notes

If manufacturing in China:

- Confirm Incoterms: TBD.
- Confirm battery documentation.
- Confirm export packaging.
- Confirm spare parts shipment plan.
- Confirm customs classification.
- Confirm landed cost estimate.
- Inspect samples before bulk shipment.

## Shipping Checklist

- Device serial number recorded
- Firmware version recorded
- QC passed
- Accessories included
- Drawer locked
- Keys included in controlled envelope
- Charger included
- Printed quick start included
- Packaging photos stored
- Tracking number stored

## Shipping Risks

- Battery shipping delays
- Screen damage
- Handle impact damage
- Missing drawer keys
- Kiosk freight damage
- Customs delay
- Supplier packaging below courier standard

<div class="page-break"></div>

# 16. Warranty

_Source: `docs/project_oasis/16_warranty.md`_

# 16 Warranty

Warranty terms are TBD. This section defines practical warranty planning for pilots and production.

## Warranty Goals

- Protect churches from early hardware failures.
- Protect ChurPay from misuse and unmanaged repair cost.
- Keep replacement and repair workflows clear.
- Track failure patterns for design improvement.

## Suggested Pilot Warranty

For pilot devices:

- ChurPay-managed support
- Replacement or repair for manufacturing defects
- Manual review for damage, misuse, or loss
- Support period: TBD

## Suggested Production Warranty

TBD after pilot data.

Potential coverage:

- Manufacturing defect
- Battery failure within normal use
- Display failure not caused by impact
- Lock/drawer failure under normal use
- Charging failure

Potential exclusions:

- Water damage
- Unauthorized repair
- Physical abuse
- Lost keys
- Lost/stolen device
- Damage from unsupported power supply

## RMA Flow

1. Church reports issue.
2. ChurPay captures device serial number.
3. Admin dashboard logs are reviewed.
4. ChurPay determines remote fix, replacement, or return.
5. Device is returned with accessories where required.
6. Failure reason is recorded.
7. Repaired/replaced device is assigned back to church.

## Spare Parts

Recommended spares:

- Battery packs
- Displays
- QR scanner modules
- NFC modules
- Locks
- Drawers
- Handles
- LED boards
- Chargers

## Warranty Risks

- High failure rate from early prototypes
- Churches using wrong chargers
- Drawer/lock wear
- Battery degradation
- No local repair process
- Supplier does not provide replacement parts

<div class="page-break"></div>

# 17. ChurPay Software

_Source: `docs/project_oasis/17_churpay_software.md`_

# 17 ChurPay Software

Project Oasis hardware depends on ChurPay software for device pairing, sessions, sync, reconciliation, reporting, and support.

## Core Software Jobs

- Register device
- Pair device to church
- Assign device to service session
- Configure active funds
- Receive device events
- Handle offline replay
- Reconcile cash and digital giving
- Show device health
- Log tamper events
- Disable lost devices

## Sync Flow

```mermaid
sequenceDiagram
  participant Device as Oasis Device
  participant API as ChurPay Device API
  participant Cloud as ChurPay Cloud
  participant Admin as Admin Dashboard

  Device->>API: Heartbeat with battery, network, sensors
  API-->>Device: Config and remote actions
  Admin->>Cloud: Create offering session
  Device->>API: Fetch assigned session
  API-->>Device: Funds and feature flags
  Device->>Device: Record cash, QR, NFC, lookup events
  alt Online
    Device->>API: Sync event batch
    API->>Cloud: Validate and store
    Cloud-->>Admin: Update live totals
  else Offline
    Device->>Device: Store signed local queue
    Device->>API: Replay on reconnect
    API->>Cloud: Deduplicate by event ID
    Cloud-->>Admin: Update sync status
  end
  Admin->>Cloud: Submit cash count
  Cloud-->>Admin: Reconciled report
```

## Device Entities

Recommended backend entities:

- `hardware_devices`
- `hardware_device_events`
- `hardware_device_assignments`
- `offering_sessions`
- `offering_session_devices`
- `offering_cash_counts`
- `device_sync_batches`
- `device_tamper_incidents`
- `device_firmware_versions`

## Device Health Fields

- Device ID
- Serial number
- Model
- Firmware version
- Church
- Campus
- Battery percent
- Charging state
- Network state
- Last sync
- Queued events
- Tamper state
- Drawer state
- Assigned session

## Cash Attribution Rule

Cash must only sync to a member profile when the giver is explicitly identified.

Accepted methods:

- Member QR
- Phone lookup
- NFC member token
- Admin/usher lookup with permission

Anonymous cash remains service-level cash until manually reconciled.

## API Reference

Detailed draft API: `api/device_api_spec.md`

## Software Risks

- Duplicate offline events
- Device clock drift
- Weak Wi-Fi
- Token compromise
- Lost device
- Member privacy issues
- Firmware update failure

<div class="page-break"></div>

# 18. Investor Deck

_Source: `docs/project_oasis/18_investor_deck.md`_

# 18 Investor Deck

This section is a practical investor deck outline that can become slides.

## Slide 1 - Project Oasis

ChurPay hardware for connected church giving.

Products:

- oBasket Lite
- oBasket Pro
- oStand
- oBox
- oMini
- oDock
- oCarry

## Slide 2 - Problem

Church giving is fragmented across cash, EFT, QR codes, card machines, spreadsheets, and manual reports. Churches need better records without disrupting worship.

## Slide 3 - Solution

Project Oasis connects physical giving points to ChurPay cloud software. Churches keep familiar giving flows while gaining structured records, reconciliation, device health, and audit history.

## Slide 4 - Flagship Product

oBasket Lite is a portable smart offering basket carried by ushers.

Core features:

- Cash intake
- Locked drawer
- QR/NFC/member lookup
- Offline sync
- Tamper logging
- Battery monitoring
- Teal LED feedback

## Slide 5 - Product Family

| Product | Use |
|---|---|
| oBasket Lite | Offering collection |
| oStand | Foyer giving |
| oBox | Wall giving |
| oMini | Children's ministry |
| oDock | Charging/storage |
| oCarry | Transport |

## Slide 6 - Why ChurPay Can Win

- Existing church giving platform
- Existing finance and member context
- Natural extension from software to hardware
- Hardware increases retention
- Device data improves reconciliation

## Slide 7 - MVP Plan

1. Build 3 - 5 oBasket Lite alpha prototypes.
2. Pilot with selected churches.
3. Validate service flow and reconciliation.
4. Launch rental/fleet model.
5. Add oStand and oBox.

## Slide 8 - Business Model

- Hardware purchase
- Monthly rental
- Device management subscription
- Support/replacement plan
- Growth/Church+ bundle

## Slide 9 - Indicative Economics

| Product | Build Cost | Retail | Rental |
|---|---:|---:|---:|
| oBasket Lite | R3,300 - R5,500 | R3,999 - R6,999 | R199 - R399/mo |
| oStand | R7,500 - R18,000 | R14,999 - R29,999 | R799 - R1,999/mo |
| oBox | R2,800 - R6,500 | R5,999 - R11,999 | R299 - R699/mo |

Figures are estimates pending supplier quotes.

## Slide 10 - Risks

- Hardware weight
- Note validator reliability
- Battery compliance
- Payment provider certification
- Supplier quality
- Field support

## Slide 11 - Risk Reduction

- QR-first MVP
- Cash tracking before full coin validation
- Pilot before tooling
- Keep certifications marked TBD
- Use ChurPay cloud for device control

## Slide 12 - Funding Use

Funding supports:

- Industrial design
- Electronics engineering
- Prototype builds
- Supplier samples
- Firmware
- Backend integration
- Pilot deployments
- Manufacturing readiness

## Slide 13 - Ask

Investment ask: TBD  
Use of funds: TBD  
Pilot churches: TBD  
Manufacturing partner: TBD

