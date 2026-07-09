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

