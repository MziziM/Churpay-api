---
title: ChurPay Hardware Design Bible v1.0
author: ChurPay
status: PDF-ready export
generated: 2026-06-28T16:35:57.373Z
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

# ChurPay Hardware Design Bible v1.0

Project Oasis by ChurPay

Generated: 2026-06-28T16:35:57.373Z

## Table Of Contents

1. Overview - `README.md`
2. PDF-Ready Documentation Site - `docs/00_documentation_site.md`
3. Product Family Render Placeholder - `assets/product_renders/product_family_placeholder.svg`
4. Brand DNA - `docs/01_brand_dna.md`
5. Product Family - `docs/02_product_family.md`
6. oBasket Lite - `docs/03_obasket_lite.md`
7. oStand - `docs/04_ostand.md`
8. oBox - `docs/05_obox.md`
9. oMini - `docs/06_omini.md`
10. Electronics Architecture - `docs/07_electronics.md`
11. Mechanical Design - `docs/08_mechanical_design.md`
12. Manufacturing Plan - `docs/09_manufacturing.md`
13. Software Integration - `docs/10_software_integration.md`
14. Costing - `docs/11_costing.md`
15. Supplier Categories - `docs/12_suppliers.md`
16. Investor Summary - `docs/13_investor_summary.md`
17. Manufacturer RFQ - `docs/14_manufacturer_rfq.md`
18. Investor One-Page Summary - `docs/15_investor_one_page.md`
19. Church Sales Brochure - `docs/16_church_sales_brochure.md`
20. Mermaid Diagram - Device Flow - `assets/diagrams/device_flow.mmd`
21. Mermaid Diagram - ChurPay Sync Flow - `assets/diagrams/churpay_sync_flow.mmd`
22. Mermaid Diagram - Hardware Architecture - `assets/diagrams/hardware_architecture.mmd`
23. Wiring Notes - `diagrams/wiring_notes.md`
24. Device API Specification - `api/device_api_spec.md`
25. oBasket Lite BOM - `bom/obasket_lite_bom.csv`
26. oStand BOM - `bom/ostand_bom.csv`

<div class="page-break"></div>

# 1. Overview

_Source: `README.md`_

# ChurPay Hardware Design Bible v1.0

Project Oasis is the ChurPay hardware ecosystem for church giving. It extends ChurPay from mobile and web workflows into trusted physical collection points for services, foyers, children, events, and finance teams.

Version: 1.0  
Status: Concept and MVP engineering documentation  
Last updated: 2026-06-28  
Owner: ChurPay  

## Product Family

1. oBasket Lite - portable smart offering basket for ushers
2. oBasket Pro - premium portable version
3. oStand - foyer self-service giving kiosk
4. oBox - wall-mounted giving terminal
5. oMini - children's giving station
6. oDock - charging and storage dock
7. oCarry - protective carry case

## Brand System

Primary colors:

- Matte black
- Teal
- White

Design intent: physical devices should feel secure, calm, church-appropriate, and easy to trust. The product must not look like a nightclub device, consumer toy, or generic payment terminal. It should look like a ChurPay object.

## Folder Structure

```text
.
+-- README.md
+-- scripts
|   +-- build_hardware_bible_export.mjs
+-- exports
|   +-- README.md
+-- assets
|   +-- diagrams
|   |   +-- churpay_sync_flow.mmd
|   |   +-- device_flow.mmd
|   |   +-- hardware_architecture.mmd
|   +-- product_renders
|       +-- product_family_placeholder.svg
+-- api
|   +-- device_api_spec.md
+-- bom
|   +-- obasket_lite_bom.csv
|   +-- ostand_bom.csv
+-- diagrams
|   +-- wiring_notes.md
+-- docs
    +-- 00_documentation_site.md
    +-- 01_brand_dna.md
    +-- 02_product_family.md
    +-- 03_obasket_lite.md
    +-- 04_ostand.md
    +-- 05_obox.md
    +-- 06_omini.md
    +-- 07_electronics.md
    +-- 08_mechanical_design.md
    +-- 09_manufacturing.md
    +-- 10_software_integration.md
    +-- 11_costing.md
    +-- 12_suppliers.md
    +-- 13_investor_summary.md
    +-- 14_manufacturer_rfq.md
    +-- 15_investor_one_page.md
    +-- 16_church_sales_brochure.md
```

## How To Use This Bible

- Manufacturers should start with `docs/08_mechanical_design.md`, `docs/09_manufacturing.md`, and the BOM files.
- Electronics engineers should start with `docs/07_electronics.md`, `diagrams/wiring_notes.md`, and `api/device_api_spec.md`.
- ChurPay software engineers should start with `docs/10_software_integration.md`.
- Investors and partners should start with `docs/02_product_family.md`, `docs/11_costing.md`, and `docs/13_investor_summary.md`.
- Manufacturers requesting quotes should use `docs/14_manufacturer_rfq.md`.
- Church-facing sales conversations should use `docs/16_church_sales_brochure.md`.

## PDF-Ready Export

Run:

```bash
node scripts/build_hardware_bible_export.mjs
```

The script combines the documentation system into:

- `exports/churpay_hardware_design_bible_v1_pdf_ready.md`
- `exports/churpay_hardware_design_bible_v1_pdf_ready.html`

The Markdown export includes Mermaid source blocks. The HTML export includes print CSS and Mermaid rendering through a browser module import.

## Diagrams

Mermaid source diagrams live in `assets/diagrams/`:

- `device_flow.mmd`
- `churpay_sync_flow.mmd`
- `hardware_architecture.mmd`

These are included automatically in the combined export.

## MVP Priority

The recommended first build is oBasket Lite because it proves the most important Project Oasis idea: keep the familiar offering moment while connecting the collection to ChurPay records.

MVP order:

1. oBasket Lite alpha prototype with QR, member lookup, cash session tracking, tamper logging, battery monitoring, and offline sync.
2. oStand foyer kiosk using more available kiosk hardware patterns.
3. oBox wall terminal for fixed placement.
4. oMini for children's ministry giving education and parent-approved giving.
5. oDock and oCarry for fleet operations.
6. oBasket Pro after Lite ergonomics and church workflow are validated.

## Important Unknowns

These are deliberately marked as TBD until engineering validation:

- Final payment certification path
- Final card/NFC provider integration
- Final coin and note validator models
- Final battery certification and transport requirements
- Final enclosure wall thickness and tooling approach
- Final exact weights after component selection
- Final retail pricing after supplier quotes
- Final manufacturing partner

No fake certifications are claimed in this document set.

<div class="page-break"></div>

# 2. PDF-Ready Documentation Site

_Source: `docs/00_documentation_site.md`_

# 00 - PDF-Ready Documentation Site

Project Oasis by ChurPay  
Documentation package: Hardware Design Bible v1.0  
Audience: manufacturers, electronics engineers, ChurPay software engineers, investors, church buyers

## Purpose

This documentation site is the source package for Project Oasis hardware planning. It is designed to be readable as separate files and also exportable as one PDF-ready document.

## How To Navigate

| Audience | Start Here | Then Read |
|---|---|---|
| Manufacturer | `docs/14_manufacturer_rfq.md` | `docs/08_mechanical_design.md`, `docs/09_manufacturing.md`, BOM files |
| Electronics engineer | `docs/07_electronics.md` | `diagrams/wiring_notes.md`, `api/device_api_spec.md` |
| ChurPay software engineer | `docs/10_software_integration.md` | `api/device_api_spec.md`, Mermaid sync flow |
| Investor | `docs/15_investor_one_page.md` | `docs/13_investor_summary.md`, `docs/11_costing.md` |
| Church buyer | `docs/16_church_sales_brochure.md` | `docs/02_product_family.md`, `docs/03_obasket_lite.md` |

## Export Workflow

Run:

```bash
node scripts/build_hardware_bible_export.mjs
```

The script writes:

- `exports/churpay_hardware_design_bible_v1_pdf_ready.md`
- `exports/churpay_hardware_design_bible_v1_pdf_ready.html`

The Markdown export is the safest source for PDF conversion in tools that render Mermaid. The HTML export includes print CSS and is intended for browser print-to-PDF.

## Diagram Sources

Mermaid source diagrams live in `assets/diagrams/`:

- `assets/diagrams/device_flow.mmd`
- `assets/diagrams/churpay_sync_flow.mmd`
- `assets/diagrams/hardware_architecture.mmd`

These are included in the combined export as Mermaid blocks.

## Render Assets

Product render placeholders and briefs live in `assets/product_renders/`. Replace placeholder visuals with CAD renders, industrial design sketches, or production photography as the design matures.

## Version Control

Treat this documentation set as an engineering source of truth:

- Update `TBD` fields as decisions are made.
- Do not remove risk notes simply to make the project look cleaner.
- Keep supplier claims evidence-backed.
- Keep pricing marked as estimates until quotes are received.

<div class="page-break"></div>

# 3. Product Family Render Placeholder

_Source: `assets/product_renders/product_family_placeholder.svg`_

![Product Family Render Placeholder](../assets/product_renders/product_family_placeholder.svg)

<div class="page-break"></div>

# 4. Brand DNA

_Source: `docs/01_brand_dna.md`_

# 01 - Brand DNA

Project: Project Oasis by ChurPay  
Document: Hardware Design Bible v1.0  
Status: Concept and MVP guidance

## Purpose

Project Oasis gives ChurPay a physical presence in the church. The hardware should make giving easier without making worship feel commercial. The device family must feel secure, respectful, modern, and unmistakably connected to ChurPay.

## Brand Principles

1. Trust before spectacle
   - The device should look secure and reliable before it looks futuristic.
   - Avoid gimmicks, excessive glow, loud animations, or toy-like shapes.

2. Familiar church moment, better record
   - oBasket should preserve the familiar offering flow.
   - The innovation is the connection to ChurPay, not a complicated user journey.

3. Calm physical design
   - Use matte black as the core hardware body.
   - Use teal as feedback, status, and brand accent.
   - Use white for readable display surfaces, instruction labels, and confirmation states.

4. Simple operator language
   - Use words like "Offering", "Tithe", "Cash counted", "Synced", "Offline", and "Ready".
   - Avoid technical language on user-facing screens.

5. Real-world church durability
   - Devices will be carried, dropped, locked away, charged in batches, and used by volunteers.
   - Design must support cleaning, rough handling, and quick troubleshooting.

## Color System

| Role | Color | Usage |
|---|---|---|
| Primary body | Matte black | Main enclosure, kiosk shell, cash box, mounting plates |
| Brand signal | Teal | LED feedback, accent line, active state, sync success, ChurPay mark |
| Surface contrast | White | Display backgrounds, QR plates, printed labels, high contrast variants |
| Secondary metal | Brushed or satin dark metal | Handle, locks, mounting hardware, internal bracketry |

Exact color values:

- Matte black: TBD after material sample approval
- Teal: ChurPay teal, target `#09A895` unless updated by brand tokens
- White: TBD, should be warm neutral white for plastic and display UI

## Materials Language

Recommended look and feel:

- Fine matte texture on plastic parts
- Soft radiused edges for hand contact
- Satin metal handle and lock hardware
- Recessed display and payment surfaces
- Teal LED line or small status points, not full decorative lighting

Avoid:

- Glossy black plastic on high-touch areas
- Chrome-heavy styling
- Aggressive gamer-style lighting
- Sharp edges near cash slots or handles
- Decorative panels that complicate cleaning

## Product Naming

| Product | Name Meaning | Tone |
|---|---|---|
| oBasket Lite | Portable smart offering basket | Simple, accessible, MVP-ready |
| oBasket Pro | Premium portable offering basket | Larger churches and stronger features |
| oStand | Self-service foyer giving kiosk | Stable, visible, public |
| oBox | Wall-mounted giving terminal | Compact, permanent, secure |
| oMini | Children's giving station | Safe, playful, parent-controlled |
| oDock | Charging and storage dock | Operational, fleet-ready |
| oCarry | Protective carry case | Transport, storage, field support |

## Industrial Design Rules

- All devices should share a matte black base with teal feedback.
- The ChurPay/oBasket mark should be visible but not oversized.
- Devices should be readable from 1 meter away in church lighting.
- Physical inputs must have obvious affordance: slot, tray, tap area, QR area, lock.
- Any cash-handling component must be physically distinct from user-facing payment controls.
- Screws should be hidden from the public side where practical, but service panels must remain accessible.

## Accessibility And Inclusion

- Touch targets should be large enough for elderly users and volunteers.
- Display contrast must be high in bright foyer light and dim sanctuary light.
- Sound feedback must be optional and low volume by default.
- LED feedback must not rely on color alone; display text should also confirm status.
- oMini must require parent or teacher controls for any real payment flow.

## Voice And UI Copy

Use:

- "Ready"
- "Tap or scan"
- "Cash accepted"
- "Synced"
- "Offline - will sync"
- "Battery low"
- "Drawer locked"
- "Tamper alert"

Avoid:

- "Transaction failed" without explanation
- "Error 402"
- "Payment stack unavailable"
- "Unreconciled exception"

## Non-Negotiables

- No fake certification claims.
- No open cash access without a lock and audit flow.
- No device should require a trained engineer to start a Sunday service session.
- Offline mode must be clear to the operator.
- Tamper events must be logged.
- Battery state must be visible.
- Cash attribution to a member must be explicit, not guessed.

<div class="page-break"></div>

# 5. Product Family

_Source: `docs/02_product_family.md`_

# 02 - Product Family

Project Oasis is a connected family of ChurPay hardware products. The family is designed around different church spaces: sanctuary rows, foyer, wall placement, children's ministry, charging/storage, and transport.

## Family Overview

| Product | Placement | Primary Job | MVP Priority |
|---|---|---|---|
| oBasket Lite | Carried by ushers | Portable offering collection | 1 |
| oBasket Pro | Carried or placed | Premium portable giving and reporting | 6 |
| oStand | Foyer or welcome area | Self-service giving kiosk | 2 |
| oBox | Wall-mounted | Fixed giving terminal | 3 |
| oMini | Children's ministry | Child-friendly giving station | 4 |
| oDock | Office, vestry, finance room | Charging and fleet storage | 5 |
| oCarry | Transport and storage | Protective case | 5 |

## 1. oBasket Lite

### Purpose

Portable smart offering basket carried by ushers during services.

### Target Users

- Ushers
- Finance team
- Members
- Visitors
- Pastors who need cleaner offering reporting

### Use Case

Used during offering moments in church services. Members can give cash, tap, card, QR, or identify themselves before giving cash. The device syncs service collection activity into ChurPay.

### Physical Dimensions

- Target: 260 mm x 260 mm x 315 mm
- Weight target: under 2 kg if possible
- Final weight: TBD after validator, battery, lock, and cash box selection

### Materials

- Matte black ABS or PC-ABS enclosure
- Internal aluminium or steel bracketry
- Removable metal or reinforced plastic cash drawer
- Silicone or soft-touch handle grip
- Teal LED diffuser

### Components

- Touchscreen or OLED display
- Coin tray
- Note validator
- QR scanner or camera module
- NFC reader
- Member lookup input
- Battery pack
- Battery monitor
- Main controller
- Tamper switch
- Lockable removable cash drawer
- Wi-Fi/Bluetooth, optional cellular

### User Journey

1. Finance team creates service session in ChurPay.
2. Usher powers on oBasket Lite.
3. Device shows active church, service, fund, battery, and sync status.
4. Member gives using cash, QR, NFC, card, or member lookup.
5. Device gives teal LED feedback.
6. Digital events sync immediately where online.
7. Offline events queue securely when network is unavailable.
8. Finance team removes locked cash drawer and counts cash.
9. Cash count is reconciled to service session in ChurPay.

### Security Features

- Locked cash drawer
- Tamper switch
- Drawer removal event log
- Offline signed event queue
- Battery status logging
- Operator role assignment
- Device pairing to church account

### Manufacturing Notes

- Must be easy to carry one-handed.
- Coin tray must support pouring coins, not one-by-one insertion.
- Note validator integration will strongly affect enclosure depth and weight.
- Weight target under 2 kg may require staged MVP choices.
- Build alpha prototype using 3D printed or CNC enclosure before injection tooling.

### Estimated Cost

- MVP target build cost: R3,300 - R5,500 per unit
- Production target after tooling: TBD

### Possible Retail Price

- Once-off: R3,999 - R6,999
- Rental: R199 - R399 per month

### Subscription Model

- Device management included in ChurPay Growth or Church+
- Optional oBasket fleet subscription for support, warranty, replacement, and analytics

### Risks And Improvements

- Note validator adds weight and cost.
- Cash/member attribution can create privacy concerns if not explicit.
- Coin validation may be expensive; MVP may record poured cash by finance count instead.
- Cellular module improves reliability but increases recurring cost.

## 2. oBasket Pro

### Purpose

Premium portable version for larger churches, conferences, and events where higher throughput, stronger build quality, and richer payment methods are required.

### Target Users

- Large church ushers
- Event finance teams
- Conference hosts
- ChurPay field support teams

### Use Case

Used as a high-capacity portable collection device with better screen, more durable body, stronger battery, optional printer, better scanner, and stronger tamper detection.

### Physical Dimensions

- Target: 280 mm x 280 mm x 330 mm
- Weight target: 2.5 kg - 3.5 kg
- Final dimensions: TBD

### Materials

- PC-ABS shell
- Reinforced internal frame
- Rubberized corner protection
- Metal cash drawer
- Satin metal handle

### Components

- Larger touchscreen
- Integrated scanner
- NFC/card reader
- Improved note validator
- Optional receipt printer
- Larger battery
- Cellular module
- GPS or location tagging: TBD

### User Journey

1. Finance team assigns oBasket Pro to a service or event.
2. Operator selects fund or campaign.
3. Device handles cash and digital giving.
4. Device syncs payment and activity events to ChurPay.
5. Finance reconciles cash drawer and exports event report.

### Security Features

- Stronger tamper sensors
- Drawer lock and seal workflow
- Device geofence: TBD
- Encrypted local storage
- Role-based operator unlock

### Manufacturing Notes

- Build after oBasket Lite workflow is validated.
- Consider modular top plate for different payment providers.
- Design for field repair of handle, screen, lock, and battery.

### Estimated Cost

- Early build: R6,500 - R11,000
- Production target: TBD

### Possible Retail Price

- Once-off: R9,999 - R16,999
- Rental: R499 - R899 per month

### Subscription Model

- ChurPay Church+ hardware fleet plan
- Optional premium support and replacement pool

### Risks And Improvements

- More expensive device may slow adoption.
- Must not be too heavy for ushers.
- Could cannibalize oStand if positioned poorly.

## 3. oStand

### Purpose

Self-service foyer kiosk for giving, pledges, event payments, project support, and member profile lookup.

### Target Users

- Members
- Visitors
- Welcome team
- Finance team
- Event volunteers

### Use Case

Placed in foyer, welcome area, book table, or conference registration zone. Users can scan, tap, search, give, register, or receive giving instructions.

### Physical Dimensions

- Target: 450 mm width x 450 mm depth x 1,400 mm height
- Screen height and angle: TBD after accessibility mockup

### Materials

- Powder-coated steel stand
- Matte black kiosk shell
- Tempered glass or polycarbonate screen protection
- Teal accent panel or LED status strip

### Components

- Touchscreen tablet or embedded display
- QR scanner/camera
- NFC/card reader
- Optional receipt printer
- Speaker
- Power supply
- Optional UPS battery
- Locking access panel

### User Journey

1. User approaches oStand.
2. Selects Give, Project, Event, Pledge, or Member Lookup.
3. Identifies by phone, QR, NFC, or visitor mode.
4. Completes payment or receives QR handoff.
5. ChurPay records the action.
6. Admin sees transaction or lead in dashboard.

### Security Features

- Locked enclosure
- Secure browser or kiosk mode
- Cable lock and internal power routing
- Admin-only settings access
- Device health monitoring

### Manufacturing Notes

- Easier to manufacture than oBasket because cash-handling can be optional.
- Can use existing kiosk manufacturing methods.
- Must be stable and difficult to tip.

### Estimated Cost

- MVP build: R7,500 - R18,000 depending on screen and payment hardware

### Possible Retail Price

- Once-off: R14,999 - R29,999
- Rental: R799 - R1,999 per month

### Subscription Model

- Kiosk device management add-on
- Event and project campaign support included in Growth/Church+

### Risks And Improvements

- Public kiosk must be locked down against browser escape.
- Needs reliable power and network.
- May need anti-tip testing and accessibility review.

## 4. oBox

### Purpose

Wall-mounted giving terminal for permanent placement in church buildings.

### Target Users

- Members
- Visitors
- Finance team
- Facilities team

### Use Case

Mounted near entrances, foyer walls, offices, or resource desks for quick giving and pledge capture.

### Physical Dimensions

- Target: 180 mm x 60 mm x 260 mm
- Final mounting depth: TBD

### Materials

- Matte black PC-ABS or metal enclosure
- Reinforced wall mounting plate
- Tamper-resistant screws
- White or teal label plate

### Components

- Small touchscreen or e-ink/LED display
- QR code display
- NFC reader
- Optional card reader
- Speaker/buzzer
- Tamper switch
- Mains power with backup battery: TBD

### User Journey

1. User selects fund or scans QR.
2. User taps, scans, or enters phone number.
3. Transaction is completed digitally.
4. ChurPay records giving.
5. Device returns to idle campaign screen.

### Security Features

- Tamper switch
- Wall anchor detection: TBD
- Locked service access
- Encrypted device credentials

### Manufacturing Notes

- Avoid physical cash handling in MVP.
- Design for wall mounting and cable concealment.
- Requires clear installation guide.

### Estimated Cost

- MVP build: R2,800 - R6,500

### Possible Retail Price

- Once-off: R5,999 - R11,999
- Rental: R299 - R699 per month

### Subscription Model

- Device management and analytics add-on

### Risks And Improvements

- Installation quality affects reliability.
- Public wall terminals must resist tampering.
- Card-present payments may trigger compliance complexity.

## 5. oMini

### Purpose

Child-friendly giving station for children's ministry, teaching generosity in a safe and parent-controlled way.

### Target Users

- Children
- Parents
- Children's church teachers
- Church finance team

### Use Case

Placed in children's ministry check-in or classroom. Children can place coins, scan a parent-approved code, or trigger a symbolic giving animation.

### Physical Dimensions

- Target: 220 mm x 180 mm x 160 mm
- Final child-safe geometry: TBD

### Materials

- Matte black base with white and teal accent
- Rounded impact-resistant plastic
- No sharp metal contact points
- Optional transparent coin viewing window

### Components

- Small display
- Coin drop or coin tray
- QR scanner
- Speaker
- LED feedback
- Battery or low-voltage power
- Teacher lock mode

### User Journey

1. Teacher starts child giving session.
2. Child chooses offering, missions, or project.
3. Child gives coin or scans parent-approved QR.
4. Device gives gentle teal feedback.
5. Session closes and cash is counted by adults.

### Security Features

- Teacher/admin mode
- No open cash access by children
- No unsupervised card payment in MVP
- Parent-approved digital giving only

### Manufacturing Notes

- Must prioritize safety and simplicity.
- Avoid small removable parts.
- Speaker volume must be limited.

### Estimated Cost

- MVP build: R1,200 - R3,000

### Possible Retail Price

- Once-off: R2,499 - R5,999
- Rental: R149 - R299 per month

### Subscription Model

- Included in children's ministry or Church+ hardware add-on

### Risks And Improvements

- Must avoid encouraging unsupervised spending by children.
- Must be easy for teachers to reset.
- Parent consent and reporting must be clear.

## 6. oDock

### Purpose

Charging and storage dock for multiple oBasket Lite or oBasket Pro devices.

### Target Users

- Finance team
- Facilities team
- Ushers
- ChurPay support

### Use Case

Stores and charges devices before and after services. Shows charging state and optionally syncs devices overnight.

### Physical Dimensions

- Target: 580 mm x 320 mm x 120 mm for 4 Lite devices
- Final geometry: TBD after oBasket final dimensions

### Materials

- Matte black dock body
- Rubber feet
- Teal charging indicators
- Metal-reinforced slots

### Components

- Multi-port power supply
- Charging contacts or USB-C harness
- LED charging indicators
- Optional Ethernet sync module
- Fuse protection

### User Journey

1. Finance team places devices into dock.
2. Dock charges devices.
3. LED shows charging and ready state.
4. Devices optionally sync logs and firmware.

### Security Features

- Optional lock bar
- Overcurrent protection
- Device inventory tracking: TBD

### Manufacturing Notes

- Must avoid overheating when all devices charge.
- Contact alignment must be robust.
- Design should support cable replacement.

### Estimated Cost

- MVP build: R1,800 - R4,500

### Possible Retail Price

- Once-off: R3,999 - R8,999
- Rental: R199 - R499 per month

### Subscription Model

- Fleet management add-on

### Risks And Improvements

- Charging contact reliability is a risk.
- Heat and battery safety must be validated.

## 7. oCarry

### Purpose

Protective carry case for transport, storage, and field deployment.

### Target Users

- Ushers
- Finance team
- Event teams
- ChurPay support

### Use Case

Used to carry one or more oBasket devices between storage, sanctuary, campuses, and events.

### Physical Dimensions

- Single-device case target: 340 mm x 340 mm x 400 mm
- Multi-device case: TBD

### Materials

- Hard-shell plastic or reinforced soft case
- Foam insert
- Zipper or latch system
- Teal ChurPay tag or handle stitch

### Components

- Custom foam insert
- Accessory pocket
- Cable pouch
- Label window
- Optional lock loop

### User Journey

1. Device is placed in oCarry after charging.
2. Accessories and keys are stored in labeled pouch.
3. Usher or finance team transports device safely.
4. Device returns to dock or finance room.

### Security Features

- Lock loop
- Asset label
- Accessory checklist

### Manufacturing Notes

- Can be sourced from case manufacturers before custom tooling.
- Foam insert should be CNC cut or die cut after device dimensions freeze.

### Estimated Cost

- MVP build: R450 - R1,500

### Possible Retail Price

- Once-off: R999 - R2,499
- Rental: bundled with hardware plan

### Subscription Model

- Included in hardware rental and support plans

### Risks And Improvements

- Case dimensions depend on final oBasket dimensions.
- Poor foam fit can damage devices during transport.

<div class="page-break"></div>

# 6. oBasket Lite

_Source: `docs/03_obasket_lite.md`_

# 03 - oBasket Lite

Project Oasis product: oBasket Lite  
Status: Priority MVP  
Design intent: portable smart offering basket carried by ushers

## Purpose

oBasket Lite is a portable smart offering basket for churches. It keeps the familiar act of passing an offering basket while adding ChurPay-connected tracking, cash reconciliation, QR/NFC/member lookup, tamper detection, battery monitoring, offline mode, and teal LED feedback.

## Target Users

- Ushers carrying the basket during a service
- Members giving cash or digital gifts
- Visitors giving without an app
- Finance teams reconciling cash and digital totals
- Pastors and administrators reviewing giving reports

## Use Case

During a church offering moment, an usher carries oBasket Lite down the rows. A giver can:

- Pour coins into the coin tray
- Insert notes through a note validator
- Tap NFC
- Scan a QR code
- Search or identify by phone/member profile before giving
- Give anonymously

The basket records the collection session and syncs to ChurPay when online. If offline, it queues events locally and syncs later.

## Product Requirements

| Area | Requirement |
|---|---|
| Portability | Must be carried comfortably by an usher |
| Target weight | Under 2 kg if possible |
| Cash handling | Coin tray plus vending-machine-style note validator |
| Cash storage | Bottom removable locked cash drawer |
| Digital giving | QR, NFC, member lookup, optional card-present provider |
| Connectivity | Wi-Fi, Bluetooth, optional 4G/LTE |
| Offline mode | Must continue recording service events without internet |
| Feedback | Teal LED for ready, success, error, offline, low battery |
| Security | Tamper detection, locked drawer, event audit log |
| Battery | Rechargeable battery with visible battery monitoring |
| Cloud | Connects to ChurPay app/cloud |

## Physical Dimensions

Target envelope:

- Width: 260 mm
- Depth: 260 mm
- Height: 315 mm including basket body, excluding raised handle
- Handle height: TBD
- Minimum cash drawer volume: TBD after cash volume estimate

Weight:

- Target: under 2 kg if possible
- Risk: note validator, lock, drawer, and battery may push MVP above 2 kg
- Acceptable alpha range: TBD, likely 2.2 kg - 2.8 kg if full cash validation is included

## Physical Architecture

### Top Section

The top section contains:

- Touchscreen or OLED display
- Coin tray for poured coins
- Note slot and note validator path
- QR scanner or camera
- NFC reader zone
- Main electronics bay
- LED feedback strip or status points
- Speaker/buzzer

Design notes:

- Coin tray must allow users to pour coins, not insert one coin at a time.
- Coin tray should slope toward internal counting or collection path.
- If full coin validation is too costly, MVP can use a coin intake tray and count cash after service.
- Note validator should accept notes like a vending machine.
- Note path must be obvious, protected, and easy to clear.

### Bottom Section

The bottom section contains:

- Removable locked cash drawer
- Internal guide rails
- Drawer-open sensor
- Drawer-removed sensor or switch
- Lock cylinder or cam lock
- Tamper switch
- Seal area for finance team: TBD

Design notes:

- Cash drawer must not be removable by ordinary members.
- Drawer removal must create a ChurPay event.
- Drawer should be counted by finance staff after service.
- Drawer should be shaped so coins and notes do not jam the lock mechanism.

## Materials

Recommended:

- Main enclosure: matte black PC-ABS or ABS
- Internal structural frame: aluminium or thin-gauge steel
- Cash drawer: metal or reinforced plastic with metal lock plate
- Handle: aluminium or stainless rod with silicone grip
- Lens/display cover: polycarbonate or tempered glass
- LED diffuser: frosted polycarbonate
- Feet/contact pads: silicone or rubber

Material unknowns:

- Exact plastic grade: TBD
- Flame-retardant requirements: TBD
- Cleaning chemical resistance: TBD

## Components

Core MVP components:

- Main microcontroller or SBC: ESP32-class controller or Linux SBC, TBD
- Secure element: TBD
- Touch display: 2.8 inch - 5 inch, TBD
- QR scanner or camera module
- NFC reader
- Coin tray sensor
- Note validator
- Battery pack
- Battery management system
- Tamper switch
- Drawer switch
- Lock
- LED strip or status LED
- Speaker/buzzer
- USB-C charging port
- Wi-Fi/Bluetooth
- Optional cellular module

Payment components:

- QR handoff to ChurPay app/cloud
- NFC/member identification
- Card-present payment integration: TBD, depends on provider certification path

## User Journey

### Operator Setup

1. Finance or admin creates a service session in ChurPay.
2. Admin selects active funds: General Offering, Tithe, Building, Missions, Welfare, or custom funds.
3. oBasket Lite is assigned to the service session.
4. Device displays church name, service, active fund, battery state, network state, and drawer locked state.
5. Usher confirms "Ready".

### Member Giving

1. Member sees oBasket Lite arrive.
2. Member gives anonymously or identifies with member lookup, QR, or NFC.
3. Member gives cash, tap, QR, or card where supported.
4. Device gives teal LED success feedback.
5. If online, event syncs immediately.
6. If offline, event is stored in a signed local queue.

### Cash Reconciliation

1. Finance team closes the service session.
2. Device records drawer unlock/removal event.
3. Finance team counts cash.
4. Count is entered in ChurPay.
5. Cash count is reconciled against device session and optional member-attributed cash entries.
6. Admin exports report if needed.

## Cash Amount Sync To Member Profile

Cash should sync to a member profile only when there is explicit identification.

Supported cases:

- Member identifies before inserting notes or pouring coins.
- Usher selects member on behalf of giver with permission.
- Member scans a personal QR before cash deposit.
- Finance team manually allocates a counted envelope or known cash gift after service.

Unsupported or risky case:

- Guessing member identity from proximity, seating, or device movement.

Unidentified cash must remain anonymous or service-level cash until manually reconciled.

## Security Features

- Device pairing to a specific church
- Operator login or service assignment
- Tamper switch in enclosure
- Drawer open/removal event
- Lockable removable cash drawer
- Encrypted local event queue
- Signed sync payloads
- Battery state logging
- Offline state indicator
- Admin audit trail
- Optional device disable command from ChurPay cloud

## Tamper Detection

Minimum sensors:

- Enclosure open switch
- Drawer removed switch
- Unexpected reboot event
- Lock state event: TBD
- Shock/drop sensor: TBD

Tamper event behavior:

- Flash teal/red or display warning: final color behavior TBD
- Store local tamper event immediately
- Sync event on next connection
- Notify admin dashboard
- Do not erase local event queue

## Battery Monitoring

Required:

- Battery percentage display
- Low battery warning
- Critical battery warning
- Charging status
- Charge cycle count: TBD
- Battery health: TBD

Target:

- Up to 12 hours service-day battery life
- USB-C charging
- Dock charging support in future

## LED Feedback

Teal LED feedback states:

| State | LED Behavior |
|---|---|
| Ready | Soft teal pulse |
| Payment/cash accepted | Short teal sweep |
| Sync success | Teal double blink |
| Offline | Slow teal pulse with display label |
| Low battery | Teal/white alternating, final behavior TBD |
| Tamper | Warning behavior TBD |

## Manufacturing Notes

- Start with 3D printed or CNC prototype.
- Validate handle strength before adding full electronics.
- Validate note validator angle and service access.
- Keep electronics in a sealed top bay away from loose coins.
- Add drain/cleaning strategy for dust and coin debris.
- Use threaded inserts for service panels.
- Avoid adhesive-only assemblies for high-wear areas.
- Design cash drawer and top electronics as separate modules.

## Estimated Cost

Alpha prototype:

- R4,500 - R9,000 depending on display, validator, battery, and fabrication method

MVP small-batch target:

- R3,300 - R5,500 per unit

Production target:

- TBD after supplier quotes and tooling estimate

## Possible Retail Price

- Once-off purchase: R3,999 - R6,999
- Rental: R199 - R399 per month
- Bundle: Included in Growth/Church+ hardware plan, TBD

## Subscription Model

Recommended model:

- ChurPay Growth or Church+ required for admin workflows
- Device management add-on for each active device
- Optional support plan covering warranty, replacement, firmware management, and analytics

Possible pricing:

- Starter hardware management: TBD
- Lite device subscription: R99 - R199 per month
- Fleet plan: TBD

## Risks And Improvements

| Risk | Impact | Mitigation |
|---|---|---|
| Weight exceeds 2 kg | Usher fatigue | Use staged MVP, lighter validator, smaller battery, stronger handle ergonomics |
| Note validator jams | Service disruption | Use proven module, add access door, test note path |
| Coin counting complexity | Cost and reliability risk | MVP can accept poured coins and reconcile by finance count |
| Cash/member attribution confusion | Privacy and trust risk | Require explicit identification |
| Offline sync conflicts | Bad records | Use idempotent signed event IDs |
| Tamper false positives | Admin noise | Tune switch placement and event thresholds |
| Battery degradation | Device downtime | Use visible battery health and dock workflow |

## Prototype Milestones

1. Foam model for size and carry feel
2. 3D printed shell with handle and drawer
3. Electronics bench prototype
4. Integrated alpha with display, QR, NFC, battery, and tamper
5. Cash path prototype with coin tray and note validator
6. Church pilot without real card-present payments
7. Provider-certified payment version, if required and approved

<div class="page-break"></div>

# 7. oStand

_Source: `docs/04_ostand.md`_

# 04 - oStand

Project Oasis product: oStand  
Status: Secondary MVP candidate  
Design intent: self-service foyer giving kiosk

## Purpose

oStand is a self-service giving kiosk for church foyers, welcome areas, conference venues, and event registration spaces. It helps members and visitors give without needing an usher, banking details, or a staff member.

## Target Users

- Members giving before or after service
- Visitors who do not have the ChurPay app
- Welcome team
- Event volunteers
- Finance administrators

## Use Case

oStand is placed in a public area. A person can select Give, Project, Event, Pledge, or Member Lookup. The kiosk can process a digital action directly or hand off to a mobile QR flow.

## Physical Dimensions

Target:

- Height: 1,400 mm
- Width: 450 mm
- Depth: 450 mm
- Screen size: 10 inch - 15 inch, TBD
- Screen angle: TBD after accessibility test

## Materials

- Matte black powder-coated steel base
- Matte black kiosk shell
- Tempered glass or polycarbonate display cover
- Teal LED or accent strip
- Internal steel mounting bracket
- Rubber anti-slip feet

## Components

- Touch display or tablet
- NFC/card reader: TBD provider
- QR scanner or camera
- Speaker/buzzer
- Locking access panel
- Power supply
- Optional UPS battery
- Optional receipt printer
- Wi-Fi, Ethernet, optional cellular

## User Journey

1. User approaches oStand.
2. Screen shows Give, Projects, Events, Pledges, and Help.
3. User selects a fund or campaign.
4. User identifies by phone/member profile or continues as guest.
5. User pays, taps, scans, or receives QR mobile handoff.
6. ChurPay records the action.
7. Kiosk returns to idle screen.

## Security Features

- Locked kiosk enclosure
- Kiosk-mode software
- No open browser access
- Device pairing to church account
- Admin-only settings mode
- Tamper event logging
- Internal cable routing
- Optional floor anchor

## Manufacturing Notes

- Easier to prototype than oBasket Lite because cash handling can be excluded.
- Can start with a commercial tablet kiosk enclosure.
- Needs anti-tip stability.
- Needs cable concealment.
- Needs service door access for power, screen, and payment hardware.

## Estimated Cost

| Build Type | Estimated Cost |
|---|---|
| Prototype using off-the-shelf kiosk stand | R7,500 - R12,000 |
| Custom MVP kiosk | R12,000 - R18,000 |
| Production target | TBD |

## Possible Retail Price

- Once-off: R14,999 - R29,999
- Rental: R799 - R1,999 per month

## Subscription Model

- ChurPay kiosk management add-on
- Event/project campaign analytics included in Growth/Church+
- Optional cellular data pass-through, TBD

## Risks And Improvements

- Kiosk security must prevent app escape.
- Public hardware can be scratched or tampered with.
- Needs uptime monitoring.
- Receipt printer can add maintenance burden.
- Accessibility review is required before final height and angle are frozen.

<div class="page-break"></div>

# 8. oBox

_Source: `docs/05_obox.md`_

# 05 - oBox

Project Oasis product: oBox  
Status: Concept specification  
Design intent: compact wall-mounted giving terminal

## Purpose

oBox is a wall-mounted giving terminal for churches that want a permanent giving point without a full kiosk. It is designed for foyers, corridors, church offices, resource desks, and multi-campus buildings.

## Target Users

- Members
- Visitors
- Church office staff
- Finance team
- Facilities team

## Use Case

A person approaches oBox, selects or scans a giving flow, and completes a digital gift through QR, NFC, or card-present integration where supported. oBox is not intended for open cash handling in the MVP.

## Physical Dimensions

Target:

- Height: 260 mm
- Width: 180 mm
- Depth: 60 mm
- Wall plate depth: TBD
- Cable exit position: TBD

## Materials

- Matte black PC-ABS or powder-coated metal enclosure
- Reinforced wall mounting plate
- Tamper-resistant fasteners
- Polycarbonate display lens
- Teal LED diffuser or small status light

## Components

- Small touchscreen or display
- NFC reader
- QR display or QR scanner
- Optional card reader
- Speaker/buzzer
- Tamper switch
- Mains power adapter
- Backup battery: TBD
- Wi-Fi, optional Ethernet or cellular

## User Journey

1. User selects fund or scans static/dynamic QR.
2. User gives as member or guest.
3. User taps, scans, or follows mobile handoff.
4. Device confirms success.
5. ChurPay records fund, device, church, and timestamp.
6. Device returns to idle campaign screen.

## Security Features

- Wall tamper switch
- Enclosure tamper switch
- Locked or tamper-resistant service panel
- Encrypted device credentials
- Device pairing and remote disable
- Offline mode for display and event queue where applicable

## Manufacturing Notes

- Avoid cash in MVP to reduce security and service complexity.
- Design installation plate before enclosure tooling.
- Provide installer template for drill points.
- Cable routing should support concealed conduit and visible cable raceway.
- Use replaceable front lens if public scratching becomes common.

## Estimated Cost

- MVP build: R2,800 - R6,500
- Production target: TBD

## Possible Retail Price

- Once-off: R5,999 - R11,999
- Rental: R299 - R699 per month

## Subscription Model

- Per-device management fee
- Included analytics in ChurPay Growth/Church+
- Optional installation/support plan, TBD

## Risks And Improvements

- Wall installation quality affects device safety.
- Public terminals require strong anti-tamper design.
- Card-present integration may introduce certification dependencies.
- Backup battery requirements are TBD.

<div class="page-break"></div>

# 9. oMini

_Source: `docs/06_omini.md`_

# 06 - oMini

Project Oasis product: oMini  
Status: Concept specification  
Design intent: children's giving station

## Purpose

oMini is a child-friendly giving station for children's ministry. It should teach generosity safely while keeping all real money movement controlled by parents, teachers, and church finance rules.

## Target Users

- Children
- Parents
- Children's ministry teachers
- Finance team
- Church administrators

## Use Case

oMini can be placed near children's church check-in, classrooms, or family ministry areas. Children can drop coins, scan a parent-approved QR code, or participate in a symbolic giving moment. The MVP should avoid unsupervised card or NFC spending by children.

## Physical Dimensions

Target:

- Width: 220 mm
- Depth: 180 mm
- Height: 160 mm
- Final child-safe geometry: TBD

## Materials

- Impact-resistant rounded plastic
- Matte black base
- White instruction surface
- Teal LED feedback
- Transparent coin window: optional, TBD
- Rubber feet

## Components

- Small display
- Coin tray or coin drop
- QR scanner or printed QR plate
- Speaker/buzzer
- LED feedback
- Teacher/admin button
- Low-voltage power or battery
- Locked coin compartment

## User Journey

1. Teacher starts a giving session.
2. Child selects a simple category such as Offering, Missions, or Project.
3. Child drops coins or scans a parent-approved QR.
4. oMini gives gentle teal feedback.
5. Teacher closes session.
6. Finance team counts cash and reconciles in ChurPay.

## Security Features

- Teacher-controlled session start/stop
- Locked coin compartment
- No open cash access by children
- Parent-approved digital giving only
- No unsupervised card-present payment in MVP
- Session audit log

## Manufacturing Notes

- Must not include small removable parts.
- Avoid sharp edges, pinch points, and exposed metal.
- Speaker volume must be limited.
- LED animation should be gentle.
- Cleaning and classroom durability matter.

## Estimated Cost

- MVP build: R1,200 - R3,000
- Production target: TBD

## Possible Retail Price

- Once-off: R2,499 - R5,999
- Rental: R149 - R299 per month

## Subscription Model

- Included in family ministry hardware plan, TBD
- Can be bundled with ChurPay Church+ or children's ministry module

## Risks And Improvements

- Product must not pressure children into giving.
- Parent consent and teacher supervision must be built into the workflow.
- Cash counting is manual unless coin validation is added later.
- Needs safety review before public child use.

<div class="page-break"></div>

# 10. Electronics Architecture

_Source: `docs/07_electronics.md`_

# 07 - Electronics Architecture

Status: Concept engineering guidance  
Applies to: oBasket Lite, oBasket Pro, oStand, oBox, oMini, oDock

## Architecture Goals

- Reliable offline operation
- Secure device identity
- Simple field service
- Low power consumption for portable products
- Clear sensor logging for cash and tamper events
- Modular payment integrations
- Clean separation between cash-handling sensors and payment-provider components

## Reference Electronics Blocks

```text
Battery / PSU
  -> Power management and charging
  -> Main controller
      -> Display
      -> QR scanner / camera
      -> NFC reader
      -> Coin tray sensor
      -> Note validator
      -> Tamper switches
      -> Drawer sensor
      -> LED feedback
      -> Speaker/buzzer
      -> Local storage
      -> Wi-Fi / Bluetooth / cellular
      -> Secure element, TBD
```

## Main Controller Options

| Option | Use | Notes |
|---|---|---|
| ESP32-class MCU | oBasket Lite MVP, oMini, simple oBox | Low cost, good wireless, limited UI complexity |
| Linux SBC | oStand, oBasket Pro | Better UI, browser kiosk, camera support, higher power |
| Commercial Android terminal | Payment-heavy builds | Faster payment path but limits industrial design |

Final controller choice: TBD per product after payment-provider selection.

## Power System

Portable devices:

- Rechargeable lithium battery pack
- Battery management system
- USB-C charging
- Fuel gauge for battery percentage
- Low battery warning
- Critical shutdown protection
- Dock charging support for oBasket Lite/Pro

Fixed devices:

- Mains power supply
- Optional UPS/battery backup
- Surge protection: TBD
- Cable strain relief

Battery compliance and transport requirements: TBD.

## Connectivity

Minimum:

- Wi-Fi
- Bluetooth for setup/pairing

Optional:

- 4G/LTE for churches with weak Wi-Fi
- Ethernet for oStand/oBox

Device must show:

- Online
- Offline
- Syncing
- Last sync time
- Battery state

## Cash Sensors

oBasket Lite:

- Coin tray detection
- Note validator accept/reject signal
- Drawer open switch
- Drawer removed switch
- Enclosure tamper switch
- Optional weight sensor: TBD

Notes:

- Coin counting by sensor may be unreliable and expensive.
- MVP can record "cash intake event" and rely on finance count for final cash amount.
- Note validator can provide accepted note values if a compatible South African note module is sourced.

## Payment Inputs

| Input | MVP Recommendation |
|---|---|
| QR | Highest priority, easiest to integrate with ChurPay |
| NFC | Use for member lookup or payment where provider supports it |
| Card reader | TBD based on provider certification and hardware SDK |
| Cash | Accept and reconcile through ChurPay cash ledger |

Do not claim PCI or card-present certification until provider and certification path are confirmed.

## Local Storage

Devices must store events locally when offline:

- Service session ID
- Device ID
- Event ID
- Event type
- Timestamp
- Local sequence number
- Payload hash
- Sync status

Storage should be encrypted where practical. Secure element approach: TBD.

## Firmware And OTA

Required:

- Firmware version reporting
- Remote update plan
- Rollback plan: TBD
- Device log upload
- Crash/reboot reason logging

OTA should not interrupt a live offering session unless forced by admin.

## Electrical Safety Notes

- Use fused battery circuits.
- Separate charging path from high-current LED/display loads.
- Protect external ports from strain and short circuits.
- Avoid exposed conductive surfaces near coin path.
- Use keyed connectors in internal harnesses.
- Provide test pads for manufacturing.

## Validation Tests

- 8-hour and 12-hour battery test
- Repeated power cycle test
- Offline sync replay test
- Note validator jam and recovery test
- Coin debris/dust test
- Tamper switch test
- Drawer removal event test
- Drop/shock test: TBD procedure
- Thermal test during dock charging

<div class="page-break"></div>

# 11. Mechanical Design

_Source: `docs/08_mechanical_design.md`_

# 08 - Mechanical Design

Status: Concept engineering guidance  
Applies to: full Project Oasis hardware ecosystem

## Mechanical Design Goals

- Secure cash and electronics
- Easy to carry, mount, or service
- Durable enough for weekly church use
- Simple to clean
- Manufacturable at MVP and scale
- Consistent ChurPay hardware identity

## Shared Design Language

- Matte black enclosure
- Teal status/brand accent
- White display and instruction surfaces where needed
- Soft radii on touch points
- Recessed screens and scanners
- Hidden fasteners where public-facing
- Service access from protected/internal side

## oBasket Lite Mechanical Structure

Recommended modules:

1. Top electronics lid
   - Display
   - Coin tray
   - Note slot
   - QR/NFC zone
   - LED diffuser

2. Main body shell
   - Cash intake path
   - Internal ribs
   - Handle mount points
   - Electronics isolation from coin debris

3. Removable cash drawer
   - Lock
   - Drawer rails
   - Sensor tab
   - Count-friendly internal shape

4. Handle assembly
   - Metal handle
   - Soft grip
   - Reinforced mounting bosses

## Ergonomics

oBasket Lite must be validated through physical mockups:

- One-hand carry
- Two-hand pass
- Table placement
- Drawer removal by finance team
- Coin pouring angle
- Note insertion angle
- Screen readability from above

Target ergonomic constraints:

- No sharp corners near handle or cash slots
- Handle must clear fingers comfortably
- Device should not tip when placed on a table
- Cash drawer should not slide out accidentally

## Materials And Processes

Prototype:

- 3D printed shell
- CNC acrylic/polycarbonate panels
- Off-the-shelf locks and handles
- Laser-cut internal brackets

Small batch:

- Vacuum formed or CNC plastic shells: TBD
- Sheet metal brackets
- Off-the-shelf validators and display modules

Production:

- Injection moulded PC-ABS or ABS
- Custom internal bracketry
- Tooling and DFM review required

## Tolerances

TBD after component selection. Areas needing tighter control:

- Drawer rail fit
- Lock alignment
- Note validator path
- Display lens fit
- LED diffuser fit
- Handle bosses
- Charging dock contact alignment

## Serviceability

Devices should allow replacement of:

- Battery
- Display
- QR scanner
- NFC reader
- Note validator
- Lock
- Drawer
- Handle
- LED strip

Service panels should use screws and inserts, not glue.

## Cash Path Design

Key rules:

- Coins and notes must not reach electronics.
- Coin tray must tolerate dust and mixed coin sizes.
- Note validator must be accessible for jam clearing.
- Drawer must be removable only after unlock.
- Drawer removal must not expose electronics.

## Mounting Design

oBox:

- Wall plate with screw template
- Concealed cable path
- Tamper switch against wall

oStand:

- Weighted base or floor anchoring
- Internal cable routing
- Lockable rear access

oDock:

- Stable tabletop design
- Heat ventilation
- Device slot alignment

## CAD Deliverables

Required before manufacturer quote:

- STEP files
- Exploded assembly
- 2D drawings with tolerances
- Material and finish schedule
- Fastener schedule
- Component placement drawings
- Assembly instructions
- Packaging dimensions

## Mechanical Risks

- Underestimating weight
- Note validator causing enclosure height increase
- Handle mount failure
- Cash drawer jamming
- Coin debris entering electronics
- Heat during charging
- Early tooling before workflow validation

<div class="page-break"></div>

# 12. Manufacturing Plan

_Source: `docs/09_manufacturing.md`_

# 09 - Manufacturing Plan

Status: Concept manufacturing plan  
Scope: Project Oasis hardware ecosystem

## Manufacturing Strategy

Project Oasis should move in controlled stages:

1. Proof-of-concept bench prototypes
2. Mechanical foam and 3D print models
3. Integrated alpha prototypes
4. Church pilot builds
5. Engineering validation test builds
6. Design validation test builds
7. Pilot production
8. Production release

Do not move to injection mould tooling until oBasket Lite workflow, dimensions, component stack, and church handling are validated.

## Development Stages

### POC

Goal: prove sensor, sync, QR, battery, and display flow.

Build method:

- Off-the-shelf electronics
- Breadboard or dev boards
- Temporary housing

Exit criteria:

- Device can create events
- Device can sync to ChurPay test endpoint
- Offline queue works
- Battery reporting works

### Alpha Prototype

Goal: prove physical form and basic service use.

Build method:

- 3D printed shell
- Basic cash drawer
- Off-the-shelf note validator if available
- Real display and NFC/QR modules

Exit criteria:

- Usher can carry device comfortably
- Cash can be inserted and drawer removed
- Tamper and drawer events work
- Admin can see device events

### EVT

Engineering validation test.

Focus:

- Electrical reliability
- Battery life
- Offline sync
- Note validator behavior
- Thermal behavior
- Charging
- Tamper detection

### DVT

Design validation test.

Focus:

- Enclosure durability
- User journey
- Cleaning
- Cable routing
- Serviceability
- Pilot church feedback

### PVT

Production validation test.

Focus:

- Assembly repeatability
- Manufacturing test fixtures
- Packaging
- Batch QC
- Supplier lead times

## Quality Control

Recommended device QC checklist:

- Visual inspection
- Power-on test
- Battery charge/discharge check
- Display test
- QR scan test
- NFC read test
- Note validator test where fitted
- Coin tray detection test where fitted
- LED feedback test
- Speaker test
- Tamper switch test
- Drawer removal test
- Wi-Fi/Bluetooth setup test
- Device pairing test
- Offline queue test
- Sync test

## Packaging

Packaging should include:

- Device
- Charger or power supply
- Quick start guide
- Admin setup card
- Cleaning guidance
- Safety notices
- Serial number label
- Warranty/support card

oBasket Lite packaging must protect:

- Handle
- Display
- Lock
- Cash drawer
- Note slot

## Compliance And Certifications

No certifications are claimed in this bible.

Potential areas to investigate:

- Electrical safety
- Battery safety and transport
- Radio approvals
- Payment-provider hardware requirements
- Card-present payment compliance
- Accessibility requirements
- Local South African import and labelling rules

Final requirements: TBD with manufacturing and legal partners.

## Manufacturing Risks

- Starting tooling too early
- Supplier module changes after enclosure design
- Note validator availability
- Battery certification complexity
- Payment provider dependency
- Poor serviceability
- Inconsistent matte black finish between suppliers

## Recommended First Production Quantity

- Alpha: 3 - 5 units
- Pilot: 10 - 20 units
- EVT/DVT combined: 25 - 50 units
- First commercial batch: TBD after demand validation

<div class="page-break"></div>

# 13. Software Integration

_Source: `docs/10_software_integration.md`_

# 10 - Software Integration

Status: Concept software architecture  
Scope: Device firmware, ChurPay cloud, admin portal, and member workflows

## Integration Goals

- Pair every hardware device to a church.
- Assign devices to service sessions.
- Track cash and digital giving activity.
- Support offline operation.
- Sync events idempotently.
- Show device health in ChurPay.
- Keep member cash attribution explicit.
- Keep audit logs for finance teams.

## Device Lifecycle

1. Manufactured
2. Provisioned with serial number and device key
3. Shipped to church
4. Paired by admin
5. Assigned to campus/location
6. Assigned to service session
7. Used for collection
8. Synced and reconciled
9. Updated or serviced
10. Retired or disabled

## Pairing Flow

1. Admin opens ChurPay admin portal.
2. Admin selects Add Device.
3. Device displays pairing QR or code.
4. Admin scans or enters code.
5. ChurPay binds device to church.
6. Device receives scoped token or credentials.
7. Device appears in device fleet list.

Pairing credentials and secure element implementation: TBD.

## Service Session Flow

1. Admin creates service session.
2. Admin selects date, campus, service name, and active funds.
3. Admin assigns one or more devices.
4. Device downloads session configuration.
5. Usher starts collection.
6. Device logs collection events.
7. Admin closes service session.
8. Finance enters cash count.
9. ChurPay reconciles digital, cash, and manual entries.

## Event Types

Recommended event types:

- `device.booted`
- `device.shutdown`
- `device.heartbeat`
- `device.battery_low`
- `device.offline`
- `device.online`
- `device.tamper_detected`
- `drawer.opened`
- `drawer.removed`
- `drawer.inserted`
- `session.started`
- `session.closed`
- `cash.intake_detected`
- `cash.note_accepted`
- `cash.count_submitted`
- `member.lookup_started`
- `member.identified`
- `qr.presented`
- `qr.scanned`
- `nfc.read`
- `payment.started`
- `payment.confirmed`
- `sync.completed`
- `sync.failed`

## Offline Mode

Required behavior:

- Device continues operating during service.
- Device clearly displays offline state.
- Events are written to local queue.
- Events include local sequence number.
- Sync retries automatically.
- Server deduplicates by event ID.
- Admin sees last sync time.

Events that require live provider authorization, such as card-present payment, may need online mode depending on provider. Final behavior: TBD.

## Member Lookup

Supported methods:

- Phone number
- Member QR
- NFC member token
- Admin/usher lookup: TBD
- Anonymous mode

Cash attribution rule:

Cash is linked to a member only after explicit member identification. Anonymous cash remains session-level cash until manually reconciled.

## Admin Dashboard Requirements

Device fleet:

- Device name
- Serial number
- Model
- Firmware version
- Church/campus
- Battery level
- Network status
- Last sync
- Last tamper event
- Assigned session

Service session:

- Total digital giving
- Cash count
- Cash variance
- Device events
- Fund breakdown
- Member-attributed cash
- Anonymous cash
- Export CSV/PDF

## Security Requirements

- Device credentials must be scoped to one church.
- Device tokens must be revocable.
- Event payloads should be signed or integrity checked.
- Local queue should be encrypted where practical.
- Admin actions must be audit logged.
- Firmware update channel must be protected.
- Lost devices must be remotely disabled.

## Data Model Concepts

Recommended tables or entities:

- `hardware_devices`
- `hardware_device_assignments`
- `hardware_device_events`
- `offering_sessions`
- `offering_session_devices`
- `offering_cash_counts`
- `offering_cash_count_lines`
- `device_firmware_versions`
- `device_sync_batches`
- `device_tamper_incidents`

Exact schema: TBD after backend implementation.

## Firmware UI Screens

oBasket Lite:

- Boot
- Pairing
- Select service
- Ready
- Member lookup
- Cash accepted
- QR/NFC
- Offline
- Battery low
- Drawer locked/unlocked
- Syncing
- Error

oStand:

- Idle
- Give
- Projects
- Events
- Member lookup
- QR handoff
- Payment status
- Admin lock screen

## Integration Risks

- Offline duplicate events
- Provider limitations for card-present payments
- Member attribution confusion
- Device clock drift
- Weak church Wi-Fi
- Firmware update failures
- Lost/stolen devices

<div class="page-break"></div>

# 14. Costing

_Source: `docs/11_costing.md`_

# 11 - Costing

Status: Estimate only  
Currency: South African Rand (ZAR)  
Important: Pricing is based on rough component and manufacturing assumptions. Final costs require supplier quotes, tooling estimates, logistics, duties, VAT handling, warranty assumptions, and payment-provider requirements.

## Costing Principles

- Separate prototype cost from production cost.
- Do not price as if tooling already exists.
- Include support, warranty, spares, and returns in commercial pricing.
- Treat note validators, card readers, and batteries as high-risk cost items.
- Revisit costing after supplier quotes.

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

Highest cost drivers:

- Note validator
- Display
- Battery pack and BMS
- Custom enclosure
- Lockable cash drawer
- NFC/card hardware
- Cellular module if included

Cost reduction levers:

- Use QR-first MVP
- Use manual cash count instead of full coin validation
- Use smaller display
- Use off-the-shelf battery pack in prototype
- Use 3D printed/CNC body before tooling
- Make cellular optional

## oStand Cost Drivers

Highest cost drivers:

- Touchscreen/tablet
- Kiosk stand fabrication
- Payment reader
- Printer if included
- Power backup
- Shipping and packaging

Cost reduction levers:

- Start with tablet kiosk mode
- Use QR handoff instead of full card-present payment
- Remove printer from MVP
- Use off-the-shelf stand for pilot

## Revenue Model Options

### Once-Off Hardware Sale

Church buys hardware upfront and pays ChurPay software subscription separately.

Pros:

- Faster cash recovery
- Simple accounting

Cons:

- Higher upfront barrier for churches
- Less control over lifecycle and support

### Rental Model

Church pays monthly hardware rental.

Pros:

- Lower adoption barrier
- Recurring revenue
- Easier replacement/support packaging

Cons:

- ChurPay carries inventory and financing risk
- Requires repair and replacement operations

### Bundled Hardware Plan

Hardware is included in Growth/Church+ or a hardware fleet add-on.

Pros:

- Strong product ecosystem
- Easier for larger churches
- Supports fleet analytics

Cons:

- Requires careful margin control
- Hardware support must be operationally mature

## Subscription Model Recommendation

Recommended starting model:

- oBasket Lite pilot rental: R199 - R399 per month
- Device management included in ChurPay Growth/Church+
- Optional support and replacement plan
- Hardware purchase option for churches that prefer capex

## Costing Unknowns

- Tooling cost
- Final supplier pricing
- Import duties
- Shipping cost
- Battery certification requirements
- Payment-provider hardware cost
- Warranty return rate
- Support labor cost
- Spares inventory

<div class="page-break"></div>

# 15. Supplier Categories

_Source: `docs/12_suppliers.md`_

# 12 - Supplier Categories

Status: Supplier category guide  
Important: This document lists supplier categories and sourcing approach. Specific supplier names, certifications, prices, and lead times are TBD and must be verified directly.

## Sourcing Strategy

Use two sourcing tracks:

1. South African suppliers for rapid prototyping, service support, kiosk fabrication, local assembly, and pilot modifications.
2. Chinese suppliers for component sourcing, PCB assembly, display modules, payment peripherals, plastic tooling, and production scaling.

Final supplier selection should depend on:

- Quality
- Lead time
- Payment terms
- MOQ
- Engineering support
- Warranty terms
- Ability to provide documentation
- Export/import reliability
- Fit with ChurPay support model

## South African Supplier Categories

### Electronics Manufacturers

Look for:

- Embedded electronics design houses
- IoT device builders
- Low-volume electronics assembly companies
- Firmware development partners

Use for:

- Alpha prototype wiring
- Test fixtures
- Field repair procedures
- Local support

### Plastic Injection Moulding Companies

Look for:

- Companies with PC-ABS/ABS experience
- Design-for-manufacture support
- Prototype tooling options
- Texture and matte finish sample capability

Use for:

- Later-stage enclosure tooling
- Small batch production if cost allows

### Kiosk Manufacturers

Look for:

- Self-service kiosk builders
- Tablet stand fabricators
- POS enclosure manufacturers
- Powder-coated steel fabrication shops

Use for:

- oStand MVP
- oBox mounting plates
- Public-facing enclosure design

### PCB Assembly Suppliers

Look for:

- SMT assembly
- Through-hole assembly
- Small-batch prototyping
- Test fixture support
- Conformal coating option: TBD

Use for:

- Controller board
- LED/status board
- Sensor interface board
- Dock power board

### Coin Validator Suppliers

Look for:

- Vending machine parts distributors
- Amusement/payment machine suppliers
- Coin acceptor importers

Use for:

- Coin detection/validation research
- oBasket Pro later builds

Note: For oBasket Lite MVP, poured coin tray plus finance count may be more realistic than full coin validation.

### Note Validator Suppliers

Look for:

- Vending machine suppliers
- Cash automation distributors
- Bill acceptor importers

Use for:

- South African Rand note validation
- Jam-clearing mechanism research
- Cash path mechanical sizing

### Display Suppliers

Look for:

- Industrial display distributors
- Tablet suppliers
- Embedded touchscreen importers
- Repairable screen module suppliers

Use for:

- oBasket Lite screen
- oStand display
- oBox display

### Battery Suppliers

Look for:

- Lithium battery pack assemblers
- Certified battery importers
- UPS/battery backup suppliers

Use for:

- oBasket Lite battery pack
- oDock charging requirements
- oBox backup power

## Chinese Supplier Categories

### Electronics Manufacturers

Look for:

- IoT device OEM/ODM manufacturers
- Embedded hardware design houses
- Payment accessory manufacturers
- Smart vending device manufacturers

Use for:

- Scale manufacturing
- Component integration
- Custom board development

### Plastic Injection Moulding Companies

Look for:

- Tooling houses with consumer electronics experience
- ABS/PC-ABS enclosure factories
- Surface texture and matte black finishing capability
- Insert moulding capability: TBD

Use for:

- Production enclosure tooling
- oBasket Lite and oBox shells
- oMini child-safe shell

### Kiosk Manufacturers

Look for:

- Self-service kiosk OEMs
- Payment kiosk manufacturers
- Tablet kiosk stand factories
- Wall terminal enclosure manufacturers

Use for:

- oStand production options
- oBox enclosure references

### PCB Assembly Suppliers

Look for:

- PCB fabrication and SMT assembly
- Low-to-mid-volume runs
- Functional testing
- Box-build assembly
- Firmware flashing support

Use for:

- Production controller boards
- Sensor boards
- LED boards
- Dock boards

### Coin Validator Suppliers

Look for:

- Vending coin acceptor manufacturers
- Multi-currency coin validator factories
- Custom firmware/configuration support

Use for:

- Coin validation research
- Cost comparison
- Mechanical fit testing

### Note Validator Suppliers

Look for:

- Bill acceptor manufacturers
- Vending payment module suppliers
- Multi-currency note validator providers

Use for:

- South African note support validation
- Reliability testing
- Mechanical integration

### Display Suppliers

Look for:

- TFT/OLED display module manufacturers
- Touchscreen module suppliers
- Industrial tablet OEMs

Use for:

- oBasket Lite top display
- oStand touchscreen
- oBox display

### Battery Suppliers

Look for:

- Lithium pack factories
- BMS module suppliers
- Certified pack assemblers
- Charging dock power suppliers

Use for:

- Battery pack design
- Dock charging design
- Replacement battery supply

## Supplier Questions

Ask every supplier:

- What is MOQ?
- What is lead time for prototype and production?
- Can you provide drawings and datasheets?
- Can you provide samples?
- What certifications do you already hold?
- Can you support matte black finish samples?
- Can you support South African voltage and plug requirements?
- What warranty terms apply?
- Can replacement parts be ordered separately?
- Can firmware or configuration be customized?

## Supplier Risks

- Fake or unverifiable certifications
- Module dimensions changing after quote
- Long lead times
- High MOQ
- Poor matte black finish consistency
- No support for South African banknotes
- Battery shipping restrictions
- Communication gaps during tooling

<div class="page-break"></div>

# 16. Investor Summary

_Source: `docs/13_investor_summary.md`_

# 13 - Investor Summary

Project Oasis by ChurPay  
Hardware Design Bible v1.0  
Status: Concept and MVP plan

## Summary

Project Oasis is ChurPay's hardware ecosystem for connected church giving. It brings ChurPay into the physical spaces where churches already collect offerings: sanctuary rows, foyers, walls, children's ministry rooms, and event venues.

The flagship product is oBasket Lite, a portable smart offering basket for ushers. It preserves the familiar offering moment while connecting cash, QR, NFC, member lookup, tamper logs, offline mode, and reconciliation into ChurPay.

## Why This Matters

Church giving still happens in physical spaces. Many churches use a mix of cash baskets, EFT details, QR codes, card machines, spreadsheets, and manual finance reports. This creates friction, weak reporting, and slow reconciliation.

Project Oasis turns physical giving into structured ChurPay data without forcing churches to abandon their worship flow.

## Product Family

- oBasket Lite: portable smart offering basket
- oBasket Pro: premium portable version for larger churches/events
- oStand: foyer self-service giving kiosk
- oBox: wall-mounted giving terminal
- oMini: children's giving station
- oDock: charging and storage dock
- oCarry: protective carry case

## MVP Recommendation

Start with oBasket Lite.

The first version should focus on:

- Portable usher-carried design
- QR giving
- Member lookup
- Cash intake tracking
- Removable locked cash drawer
- Offline event queue
- Tamper events
- Battery monitoring
- ChurPay cloud sync

Card-present and full coin validation should be treated as later-stage features unless a payment provider and validator supplier path is confirmed early.

## Business Model

Possible models:

- Once-off hardware sale
- Monthly rental
- Device management subscription
- Fleet support plan for larger churches
- Bundled hardware for ChurPay Growth/Church+

Recommended early model:

- Pilot rental for oBasket Lite
- Device management tied to ChurPay Growth/Church+
- Optional support and replacement plan

## Estimated Economics

| Product | MVP Build Cost | Retail Potential | Rental Potential |
|---|---:|---:|---:|
| oBasket Lite | R3,300 - R5,500 | R3,999 - R6,999 | R199 - R399/mo |
| oStand | R7,500 - R18,000 | R14,999 - R29,999 | R799 - R1,999/mo |
| oBox | R2,800 - R6,500 | R5,999 - R11,999 | R299 - R699/mo |
| oMini | R1,200 - R3,000 | R2,499 - R5,999 | R149 - R299/mo |

All figures are estimates and require supplier quotes.

## Strategic Advantage

Project Oasis can make ChurPay more than a payment platform:

- Physical touchpoint inside church services
- Stronger finance reporting
- Higher member engagement
- Hardware subscription revenue
- Better retention for ChurPay Growth and Church+
- Differentiation from generic payment links and card machines

## Key Risks

- Hardware cost overruns
- Weight and ergonomics of oBasket Lite
- Note validator reliability
- Payment-provider certification path
- Battery safety and logistics
- Supplier quality
- Field support burden
- Church Wi-Fi reliability

## Risk Reduction Plan

1. Prototype QR-first oBasket Lite.
2. Validate with 3 - 5 churches before tooling.
3. Keep card-present payments optional until provider path is clear.
4. Use explicit member attribution for cash.
5. Build admin dashboard workflows before scaling hardware.
6. Use oStand/off-the-shelf kiosk hardware as lower-risk second product.

## Funding Use Cases

Potential funding can support:

- Industrial design
- Electronics engineering
- Prototype builds
- Supplier sampling
- Firmware development
- ChurPay backend integration
- Pilot deployments
- Tooling readiness
- Compliance investigation

## Current Status

- Product family defined
- oBasket Lite MVP requirements defined
- Supplier categories identified
- Cost ranges estimated
- API and software integration direction defined
- Final vendors, certifications, and production details are TBD

<div class="page-break"></div>

# 17. Manufacturer RFQ

_Source: `docs/14_manufacturer_rfq.md`_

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

<div class="page-break"></div>

# 18. Investor One-Page Summary

_Source: `docs/15_investor_one_page.md`_

# 15 - Investor One-Page Summary

Project Oasis by ChurPay  
One-page investor summary  
Version: v1.0

## What We Are Building

Project Oasis is ChurPay's hardware ecosystem for connected church giving. It turns physical church giving moments into structured ChurPay records through smart offering baskets, foyer kiosks, wall terminals, children's giving stations, charging docks, and carry cases.

## Flagship Product

oBasket Lite is a portable smart offering basket carried by ushers. It keeps the familiar offering moment while adding:

- Cash intake tracking
- Removable locked cash drawer
- QR/NFC/member lookup
- Offline mode
- Tamper detection
- Battery monitoring
- Teal LED feedback
- ChurPay cloud sync

## Why Now

Churches still collect giving across cash, QR codes, EFT references, card machines, and spreadsheets. The result is fragmented records, slow reconciliation, and weak visibility. ChurPay already owns the software layer for giving and church operations. Project Oasis extends that platform into the physical church environment.

## Product Family

| Product | Role |
|---|---|
| oBasket Lite | Portable smart offering basket |
| oBasket Pro | Premium portable version |
| oStand | Foyer self-service kiosk |
| oBox | Wall-mounted giving terminal |
| oMini | Children's giving station |
| oDock | Charging/storage dock |
| oCarry | Protective carry case |

## Business Model

Possible revenue streams:

- Hardware sale
- Monthly hardware rental
- Device management subscription
- Fleet support plan
- ChurPay Growth/Church+ bundle

Recommended early model:

- oBasket Lite pilot rental
- Device management tied to Growth/Church+
- Optional support and replacement plan

## Indicative Economics

| Product | MVP Build Cost | Retail Potential | Rental Potential |
|---|---:|---:|---:|
| oBasket Lite | R3,300 - R5,500 | R3,999 - R6,999 | R199 - R399/mo |
| oStand | R7,500 - R18,000 | R14,999 - R29,999 | R799 - R1,999/mo |
| oBox | R2,800 - R6,500 | R5,999 - R11,999 | R299 - R699/mo |

All figures are estimates pending supplier quotes.

## Go-To-Market

1. Build 3 - 5 oBasket Lite alpha prototypes.
2. Pilot with selected ChurPay churches.
3. Validate offering workflow, cash reconciliation, offline mode, and device handling.
4. Convert successful pilots into rental/fleet plans.
5. Add oStand and oBox after oBasket Lite workflow proves demand.

## Key Risks

- Hardware weight and ergonomics
- Note validator reliability
- Payment-provider certification path
- Battery safety and logistics
- Supplier quality
- Field support burden

## Risk Reduction

Start QR-first and cash-tracking-first. Do not depend on full card-present certification or full coin validation for the earliest pilot. Validate church workflow before tooling.

## Investment Use

Funding supports industrial design, electronics engineering, prototypes, supplier sampling, backend integration, pilot deployment, and manufacturing readiness.

<div class="page-break"></div>

# 19. Church Sales Brochure

_Source: `docs/16_church_sales_brochure.md`_

# 16 - Church Sales Brochure

Project Oasis by ChurPay  
Church-facing brochure draft  
Version: v1.0

## Smart Giving Hardware For The Moments That Still Happen In Church

ChurPay helps churches receive giving, manage records, and see cleaner reports. Project Oasis brings that same system into the physical church building through smart offering baskets, kiosks, wall terminals, and family ministry giving stations.

## Meet oBasket Lite

oBasket Lite is a portable smart offering basket carried by ushers during services.

It is designed to support:

- Cash giving
- QR giving
- NFC/member lookup
- Offline mode
- Battery monitoring
- Locked cash drawer
- ChurPay sync
- Tamper event logging

It keeps the offering moment familiar, while helping the church finance team reconcile faster.

## Why Churches Need This

Many churches collect giving through cash baskets, EFT references, QR codes, card machines, and manual spreadsheets. That can make finance reporting slow and unclear.

Project Oasis helps churches:

- Keep giving records in one place
- See service-level giving activity
- Reconcile cash and digital giving
- Reduce manual admin
- Support visitors and members
- Improve transparency for leaders

## Product Options

| Product | Best For |
|---|---|
| oBasket Lite | Ushers collecting offerings during services |
| oStand | Foyer self-service giving and event payments |
| oBox | Fixed wall giving point |
| oMini | Children's ministry giving education |
| oDock | Charging and storing multiple devices |
| oCarry | Protecting devices between services and campuses |

## Typical Sunday Flow

1. Finance opens a service session in ChurPay.
2. Ushers carry oBasket Lite during offering.
3. Members give by cash, QR, NFC/member lookup, or supported digital flow.
4. The device records activity and syncs to ChurPay.
5. Finance counts the locked cash drawer after service.
6. ChurPay shows digital giving, cash count, fund breakdown, and device activity.

## Built For Churches

Project Oasis hardware is designed around church realities:

- Volunteers operate it
- Wi-Fi can be unreliable
- Cash still matters
- Members may want privacy
- Finance needs audit trails
- Devices must be easy to charge, carry, and store

## Pricing Direction

Final pricing is TBD after pilot builds and supplier quotes.

Indicative oBasket Lite options:

- Once-off purchase: R3,999 - R6,999
- Monthly rental: R199 - R399 per month
- Device management subscription: TBD

## Pilot Invitation

ChurPay should pilot oBasket Lite with selected churches before full rollout. Pilot churches help validate:

- Usher handling
- Service flow
- Cash counting
- Offline sync
- Battery life
- Reporting needs

## Important Note

Project Oasis is currently in concept and MVP planning. Final device specifications, certifications, payment-provider support, and retail pricing are TBD.

<div class="page-break"></div>

# 20. Mermaid Diagram - Device Flow

_Source: `assets/diagrams/device_flow.mmd`_

```mermaid
flowchart TD
  A[Finance creates offering session in ChurPay] --> B[Assign device to service and active funds]
  B --> C[Usher powers on oBasket Lite]
  C --> D{Device online?}
  D -- Yes --> E[Download session config]
  D -- No --> F[Use cached assigned session]
  E --> G[Basket ready for offering]
  F --> G
  G --> H{Giver action}
  H -- Cash --> I[Coin tray or note validator event]
  H -- QR --> J[Show or scan ChurPay QR flow]
  H -- NFC --> K[Read member token or supported tap flow]
  H -- Member lookup --> L[Identify member explicitly]
  I --> M[Store local event with sequence number]
  J --> M
  K --> M
  L --> M
  M --> N{Network available?}
  N -- Yes --> O[Sync event batch to ChurPay]
  N -- No --> P[Queue encrypted offline event]
  P --> Q[Retry sync when online]
  Q --> O
  O --> R[Admin dashboard updates]
  R --> S[Finance closes session and counts drawer]
```

<div class="page-break"></div>

# 21. Mermaid Diagram - ChurPay Sync Flow

_Source: `assets/diagrams/churpay_sync_flow.mmd`_

```mermaid
sequenceDiagram
  participant Device as Oasis Device
  participant API as ChurPay Device API
  participant Cloud as ChurPay Cloud
  participant Admin as Admin Dashboard

  Device->>API: Pairing challenge request
  API-->>Device: Pairing code and expiry
  Admin->>Cloud: Confirm device pairing
  Cloud-->>Device: Scoped device credential
  Device->>API: Heartbeat with battery/network/sensors
  API-->>Device: Config and remote actions
  Admin->>Cloud: Create offering session
  Device->>API: Fetch active session config
  API-->>Device: Session funds and feature flags
  Device->>Device: Record cash/QR/NFC/member events
  alt Online
    Device->>API: POST idempotent event batch
    API->>Cloud: Validate and store events
    Cloud-->>Admin: Live totals and device status
  else Offline
    Device->>Device: Store signed local queue
    Device->>API: Replay event batch on reconnect
    API->>Cloud: Deduplicate by event ID
    Cloud-->>Admin: Updated totals and sync status
  end
  Admin->>Cloud: Submit cash count
  Cloud-->>Admin: Reconciled service report
```

<div class="page-break"></div>

# 22. Mermaid Diagram - Hardware Architecture

_Source: `assets/diagrams/hardware_architecture.mmd`_

```mermaid
flowchart LR
  subgraph Power[Power System]
    BAT[Battery Pack]
    BMS[BMS and Fuel Gauge]
    USB[USB-C Charging]
    DOCK[oDock Contacts TBD]
  end

  subgraph Control[Controller Layer]
    MCU[Main Controller]
    SE[Secure Element TBD]
    STORE[Local Event Storage]
  end

  subgraph Inputs[Inputs and Sensors]
    DISP[Touch Display]
    QR[QR Scanner or Camera]
    NFC[NFC Reader]
    NOTE[Note Validator]
    COIN[Pour-Style Coin Tray Sensor]
    DRAWER[Drawer Sensor]
    TAMPER[Tamper Switch]
  end

  subgraph Outputs[Feedback]
    LED[Teal LED Feedback]
    SPK[Speaker or Buzzer]
    SCREEN[Status UI]
  end

  subgraph Cloud[ChurPay Cloud]
    API[Device API]
    DASH[Admin Dashboard]
    REC[Reconciliation]
  end

  USB --> BMS
  DOCK --> BMS
  BAT --> BMS
  BMS --> MCU
  MCU --> SE
  MCU --> STORE
  DISP --> MCU
  QR --> MCU
  NFC --> MCU
  NOTE --> MCU
  COIN --> MCU
  DRAWER --> MCU
  TAMPER --> MCU
  MCU --> LED
  MCU --> SPK
  MCU --> SCREEN
  MCU <--> API
  API --> DASH
  API --> REC
```

<div class="page-break"></div>

# 23. Wiring Notes

_Source: `diagrams/wiring_notes.md`_

# Wiring Notes

Project Oasis wiring notes for early engineering prototypes. These are not final schematics.

## Scope

This document covers conceptual wiring for:

- oBasket Lite
- oStand
- oBox
- oMini
- oDock

Final pinouts, wire gauges, connector models, fusing, PCB design, and safety review are TBD.

## oBasket Lite Concept Wiring

```text
Battery Pack
  -> BMS / Fuel Gauge
  -> Power Distribution Board
      -> Main Controller
      -> Display
      -> QR Scanner / Camera
      -> NFC Reader
      -> Note Validator
      -> LED Feedback
      -> Speaker / Buzzer
      -> Tamper Switches
      -> Drawer Sensor
      -> Optional Cellular Module
USB-C Charge Port
  -> Charge Controller
  -> BMS / Battery Pack
```

## oBasket Lite Harness Groups

### Power Harness

- Battery to BMS
- BMS to power distribution
- USB-C charging to charge controller
- Optional dock charging contacts

Notes:

- Add fuse protection.
- Use strain relief near charging port.
- Keep power wiring away from coin and note path.

### Sensor Harness

- Enclosure tamper switch
- Drawer open switch
- Drawer removed switch
- Coin tray detection sensor
- Optional shock sensor

Notes:

- Use keyed connectors.
- Sensors should fail visibly when disconnected if possible.
- Route through protected internal channels.

### Payment/Input Harness

- NFC reader
- QR scanner/camera
- Note validator
- Optional card reader

Notes:

- Note validator requires careful power and signal review.
- Payment-provider reader wiring depends on selected vendor.
- Do not route sensitive signals near high-current LED or charging wires without review.

### Display/Feedback Harness

- Display ribbon/cable
- LED strip/status LEDs
- Speaker/buzzer

Notes:

- Display cable must be protected from lid movement.
- LED diffuser should be serviceable if possible.

## oStand Concept Wiring

```text
Mains Power
  -> Power Supply
  -> Controller / Tablet
  -> Display
  -> Payment Reader
  -> QR Scanner
  -> Optional Printer
  -> LED Status
  -> Tamper Switch
  -> Optional UPS
```

Key notes:

- Keep mains wiring separated from low-voltage wiring.
- Use internal cable routing.
- Add cable strain relief at floor/base entry.
- Use lockable access panel.
- Public kiosk should not expose USB ports.

## oBox Concept Wiring

```text
Mains or Low-Voltage Supply
  -> Controller
  -> Display / QR Screen
  -> NFC Reader
  -> Optional Card Reader
  -> LED Status
  -> Wall Tamper Switch
  -> Optional Backup Battery
```

Key notes:

- Wall tamper switch should detect removal from mounting plate.
- Cable exit must support concealed and visible wiring.
- Service access should be behind locked or tamper-resistant panel.

## oMini Concept Wiring

```text
Low-Voltage Power / Battery
  -> Controller
  -> Small Display
  -> Coin Drop Sensor
  -> LED Feedback
  -> Speaker
  -> Teacher/Admin Button
  -> QR Scanner or Static QR Plate
```

Key notes:

- Use low voltage only.
- No exposed conductive parts near children.
- Speaker volume should be physically or firmware limited.

## oDock Concept Wiring

```text
Mains Power
  -> Multi-Port Power Supply
  -> Per-Slot Protection
      -> Charging Contact / USB-C Lead
      -> Slot LED Indicator
  -> Optional Dock Controller
      -> Device Presence Sensors
      -> Ethernet / Wi-Fi Sync
```

Key notes:

- Each slot should have overcurrent protection.
- Heat must be tested with all slots charging.
- Charging contacts must tolerate imperfect alignment.

## Grounding And Isolation

Final grounding approach is TBD. Early guidance:

- Keep cash path and user touch surfaces isolated from power electronics.
- Avoid exposed metal connected to internal electronics unless reviewed.
- Use proper insulation and strain relief.
- Use supplier datasheets for power module requirements.

## Manufacturing Test Points

Recommended test points:

- Battery voltage
- 5V rail
- 3.3V rail
- Charge status
- Tamper input
- Drawer sensor input
- LED output
- NFC module communication
- QR scanner communication
- Note validator communication

## Open Engineering Questions

- Final controller architecture per product
- Final note validator interface
- Final NFC/payment provider interface
- Final battery voltage/capacity
- Final secure element
- Final dock charging contact strategy
- Final cable connector family
- Final safety compliance requirements

<div class="page-break"></div>

# 24. Device API Specification

_Source: `api/device_api_spec.md`_

# Device API Specification

Project Oasis Device API  
Version: Draft v1.0  
Status: Concept specification  
Base URL: TBD

## Purpose

The Device API connects Project Oasis hardware to ChurPay cloud services. It supports device pairing, service session assignment, event ingestion, offline sync, health reporting, firmware reporting, and remote device actions.

## Design Rules

- Every device belongs to exactly one church at a time.
- Every event must be idempotent.
- Offline devices must be able to replay events safely.
- Cash/member attribution must be explicit.
- Device credentials must be revocable.
- All timestamps should include timezone or use UTC.
- Final authentication method is TBD.

## Authentication

Draft approach:

- Device has a provisioned serial number.
- Pairing creates a scoped device credential.
- Device sends credential with each API call.
- Server can revoke device credential.

Authentication mechanism:

- Bearer token, mTLS, signed request, or secure element-backed signature: TBD

## Common Fields

```json
{
  "deviceId": "dev_123",
  "serialNumber": "OASIS-LITE-000123",
  "churchId": "church_123",
  "firmwareVersion": "0.1.0",
  "model": "OBASKET_LITE",
  "timestamp": "2026-06-28T12:00:00Z"
}
```

## Device Models

Allowed values:

- `OBASKET_LITE`
- `OBASKET_PRO`
- `OSTAND`
- `OBOX`
- `OMINI`
- `ODOCK`

## Pairing

### Create Pairing Challenge

`POST /api/devices/pairing/challenge`

Request:

```json
{
  "serialNumber": "OASIS-LITE-000123",
  "model": "OBASKET_LITE",
  "firmwareVersion": "0.1.0"
}
```

Response:

```json
{
  "pairingCode": "123456",
  "pairingQrPayload": "churpay-device-pair://123456",
  "expiresAt": "2026-06-28T12:10:00Z"
}
```

### Confirm Pairing

Admin-side endpoint, final route TBD.

Expected result:

```json
{
  "deviceId": "dev_123",
  "churchId": "church_123",
  "deviceToken": "TBD",
  "assignedName": "oBasket Lite 1"
}
```

## Device Heartbeat

`POST /api/devices/{deviceId}/heartbeat`

Request:

```json
{
  "timestamp": "2026-06-28T12:00:00Z",
  "firmwareVersion": "0.1.0",
  "batteryPercent": 82,
  "charging": false,
  "network": {
    "state": "ONLINE",
    "type": "WIFI",
    "rssi": -58
  },
  "storage": {
    "queuedEvents": 4
  },
  "sensors": {
    "drawerInserted": true,
    "drawerLocked": true,
    "tamperOpen": false
  }
}
```

Response:

```json
{
  "ok": true,
  "serverTime": "2026-06-28T12:00:02Z",
  "actions": []
}
```

Possible remote actions:

- `SYNC_NOW`
- `FETCH_CONFIG`
- `DISABLE_DEVICE`
- `UPDATE_FIRMWARE`
- `DISPLAY_MESSAGE`

## Fetch Device Configuration

`GET /api/devices/{deviceId}/config`

Response:

```json
{
  "deviceId": "dev_123",
  "churchId": "church_123",
  "assignedName": "oBasket Lite 1",
  "activeSession": {
    "sessionId": "ofs_123",
    "name": "Sunday 09:00 Service",
    "campusId": "campus_123",
    "funds": [
      { "fundId": "fund_general", "label": "General Offering" },
      { "fundId": "fund_tithe", "label": "Tithe" }
    ]
  },
  "features": {
    "qr": true,
    "nfc": true,
    "cash": true,
    "noteValidator": true,
    "cardPresent": false
  }
}
```

## Event Sync

`POST /api/devices/{deviceId}/events`

Request:

```json
{
  "syncBatchId": "batch_20260628_0001",
  "events": [
    {
      "eventId": "evt_device_local_000001",
      "localSequence": 1,
      "type": "session.started",
      "occurredAt": "2026-06-28T08:55:00Z",
      "sessionId": "ofs_123",
      "payload": {
        "operatorId": "member_admin_123"
      },
      "payloadHash": "TBD"
    },
    {
      "eventId": "evt_device_local_000002",
      "localSequence": 2,
      "type": "cash.note_accepted",
      "occurredAt": "2026-06-28T09:20:00Z",
      "sessionId": "ofs_123",
      "payload": {
        "fundId": "fund_general",
        "amount": 10000,
        "currency": "ZAR",
        "memberId": "mem_123",
        "anonymous": false
      },
      "payloadHash": "TBD"
    }
  ]
}
```

Response:

```json
{
  "ok": true,
  "accepted": ["evt_device_local_000001", "evt_device_local_000002"],
  "duplicates": [],
  "rejected": []
}
```

Amount format:

- Use minor units. R100.00 = `10000`.

## Event Types

### Device Events

- `device.booted`
- `device.shutdown`
- `device.heartbeat`
- `device.online`
- `device.offline`
- `device.battery_low`
- `device.battery_critical`
- `device.tamper_detected`
- `device.disabled`

### Drawer Events

- `drawer.locked`
- `drawer.unlocked`
- `drawer.opened`
- `drawer.removed`
- `drawer.inserted`

### Session Events

- `session.started`
- `session.paused`
- `session.closed`

### Giving Events

- `cash.intake_detected`
- `cash.coin_tray_used`
- `cash.note_accepted`
- `cash.count_submitted`
- `member.lookup_started`
- `member.identified`
- `qr.presented`
- `qr.scanned`
- `nfc.read`
- `payment.started`
- `payment.confirmed`
- `payment.failed`

## Member Lookup

`POST /api/devices/{deviceId}/member-lookup`

Request:

```json
{
  "sessionId": "ofs_123",
  "method": "PHONE",
  "query": "+27821234567"
}
```

Response:

```json
{
  "found": true,
  "member": {
    "memberId": "mem_123",
    "displayName": "Thabo M.",
    "maskedPhone": "+27 82 *** 4567"
  }
}
```

Privacy rule:

- Device should show masked identity only.
- Full member details should stay in ChurPay admin/member systems.

## Offering Sessions

### Fetch Active Sessions

`GET /api/devices/{deviceId}/offering-sessions/active`

Response:

```json
{
  "sessions": [
    {
      "sessionId": "ofs_123",
      "name": "Sunday 09:00 Service",
      "campus": "Main Campus",
      "startsAt": "2026-06-28T07:00:00Z",
      "funds": [
        { "fundId": "fund_general", "label": "General Offering" },
        { "fundId": "fund_tithe", "label": "Tithe" }
      ]
    }
  ]
}
```

## Cash Count Submission

Usually admin-side, but device may submit draft count where allowed.

`POST /api/offering-sessions/{sessionId}/cash-counts`

Request:

```json
{
  "deviceId": "dev_123",
  "countedByMemberId": "mem_admin_123",
  "currency": "ZAR",
  "lines": [
    { "denomination": "R100", "quantity": 12, "amount": 120000 },
    { "denomination": "R50", "quantity": 8, "amount": 40000 }
  ],
  "totalAmount": 160000,
  "notes": "Counted after 09:00 service"
}
```

Response:

```json
{
  "cashCountId": "cash_count_123",
  "status": "SUBMITTED"
}
```

## Error Format

```json
{
  "ok": false,
  "error": "invalid_session",
  "message": "The session is closed or not assigned to this device.",
  "retryable": false
}
```

## Security Notes

- Final auth and signing approach is TBD.
- TLS required.
- Device tokens must be revocable.
- Sensitive payloads should not expose full member data.
- Device should never store raw card data.
- Payment-provider SDK rules must be followed.

## Open Questions

- Final API base path
- Final auth mechanism
- Secure element choice
- Firmware OTA endpoint
- Admin dashboard schema
- Device provisioning workflow
- Payment-provider event mapping
- Exact cash reconciliation schema

<div class="page-break"></div>

# 25. oBasket Lite BOM

_Source: `bom/obasket_lite_bom.csv`_

```csv
Category,Part,Specification,Qty,UnitCostZARLow,UnitCostZARHigh,Notes
Enclosure,Main body shell,"Matte black ABS or PC-ABS, prototype 3D print/CNC, production injection moulded",1,350,900,"Final material and wall thickness TBD"
Enclosure,Top electronics lid,"Recessed display area, coin tray, note slot, NFC/QR zones",1,250,750,"Must isolate electronics from coin debris"
Enclosure,LED diffuser,"Frosted polycarbonate teal LED window",1,40,150,"Diffuser geometry TBD"
Handle,Carry handle,"Aluminium or stainless rod with silicone grip",1,120,350,"Must pass carry load testing"
Cash Storage,Removable cash drawer,"Lockable drawer, metal or reinforced plastic",1,250,650,"Drawer sensor tab required"
Cash Storage,Industrial lock,"Cam lock or similar",1,80,250,"Keying strategy TBD"
Cash Input,Coin tray,"Pour-style coin tray, sloped path",1,80,250,"Coin validation optional"
Cash Input,Note validator,"South African Rand capable note acceptor",1,900,1800,"Supplier and ZAR note support TBD"
Display,Touch display,"2.8 inch to 5 inch touch/OLED/TFT display",1,250,900,"Final UI complexity drives selection"
Input,QR scanner/camera,"Embedded QR scanner or camera module",1,180,550,"Can be display-only QR handoff in earliest MVP"
Input,NFC reader,"NFC reader module for member token or payment support",1,180,650,"Payment use depends on provider"
Controller,Main controller,"ESP32-class MCU or compact Linux SBC",1,180,900,"Final controller TBD"
Security,Secure element,"Hardware secure element",1,60,220,"TBD after credential design"
Security,Tamper switch,"Enclosure open switch",1,15,80,"Log tamper event"
Security,Drawer sensor,"Drawer open/removed switch",1,15,80,"Required for reconciliation audit"
Power,Battery pack,"Rechargeable lithium battery pack",1,350,900,"Certification and capacity TBD"
Power,BMS/fuel gauge,"Battery management and percentage monitoring",1,120,450,"Required for battery reporting"
Power,USB-C charging module,"5V/2A or higher, final rating TBD",1,60,180,"Dock charging later"
Feedback,Teal LED strip/status LEDs,"Low power LED feedback",1,40,180,"Ready, success, offline, low battery states"
Feedback,Speaker/buzzer,"Small status speaker or buzzer",1,20,90,"Volume limited"
Connectivity,Wi-Fi/Bluetooth,"Integrated or module-based",1,0,250,"Included in controller if ESP32"
Connectivity,Cellular module,"Optional 4G/LTE",1,0,650,"Optional for weak Wi-Fi churches"
Storage,Local flash/storage,"Encrypted event queue storage",1,60,250,"Capacity TBD"
Mechanical,Internal brackets,"Aluminium or steel brackets",1,150,450,"Prototype laser cut"
Mechanical,Fasteners/inserts,"Screws, threaded inserts, rubber feet",1,80,220,"Avoid glue-only assembly"
Labelling,Serial and safety labels,"Serial number, model, power info",1,15,80,"Regulatory text TBD"
Packaging,Box and inserts,"Protect handle, screen, lock, drawer",1,150,450,"Pilot packaging TBD"
Assembly,Assembly labor,"Small-batch assembly and test",1,300,900,"Depends on local vs offshore build"
QA,Functional test,"Power, sync, display, NFC, QR, tamper, drawer",1,150,500,"Test fixture TBD"
```

<div class="page-break"></div>

# 26. oStand BOM

_Source: `bom/ostand_bom.csv`_

```csv
Category,Part,Specification,Qty,UnitCostZARLow,UnitCostZARHigh,Notes
Structure,Kiosk stand,"Powder-coated steel stand, matte black",1,2500,6500,"Off-the-shelf stand recommended for pilot"
Structure,Base plate,"Weighted or floor-mount capable base",1,800,2500,"Anti-tip design required"
Enclosure,Head unit shell,"Display/payment module housing",1,900,3000,"Custom or off-the-shelf kiosk enclosure"
Display,Touchscreen/tablet,"10 inch to 15 inch touchscreen",1,2500,8000,"Tablet MVP possible"
Input,QR scanner/camera,"Scanner or camera module",1,250,900,"Can use on-screen QR handoff in MVP"
Input,NFC/card reader,"Provider-specific reader",1,800,3500,"Payment path TBD"
Output,Speaker/buzzer,"Low volume feedback",1,40,160,"Optional"
Output,Receipt printer,"Thermal printer module",0,0,2500,"Optional, not recommended for MVP"
Controller,Embedded controller/tablet,"Android tablet, Linux SBC, or kiosk PC",1,0,4500,"Depends on display architecture"
Power,Power supply,"Mains power supply",1,250,900,"South African plug and safety requirements TBD"
Power,UPS/battery backup,"Short runtime backup",0,0,1800,"Optional"
Connectivity,Wi-Fi,"Wi-Fi connectivity",1,0,350,"Included in tablet/controller if available"
Connectivity,Ethernet,"Ethernet module or adapter",0,0,450,"Recommended for fixed kiosk if practical"
Security,Locking access panel,"Lock and service door",1,150,650,"Protect power and electronics"
Security,Tamper switch,"Panel open/tamper detection",1,20,100,"Required for public kiosk"
Security,Cable lock/internal routing,"Cable protection and strain relief",1,120,450,"Avoid exposed power cable"
Branding,Teal accent/LED,"Subtle status indicator",1,80,350,"Brand feedback"
Labelling,Instruction labels,"Give, scan, tap, help labels",1,50,250,"Final copy TBD"
Packaging,Shipping carton,"Large protective packaging",1,450,1500,"Kiosk shipping cost significant"
Assembly,Assembly labor,"Kiosk assembly and testing",1,600,2500,"May be supplier included"
QA,Functional test,"Kiosk mode, network, screen, reader, sync",1,250,900,"Test checklist required"
```

