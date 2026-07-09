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

