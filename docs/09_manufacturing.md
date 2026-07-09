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

