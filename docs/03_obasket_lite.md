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

