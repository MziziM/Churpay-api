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

