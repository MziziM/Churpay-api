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

