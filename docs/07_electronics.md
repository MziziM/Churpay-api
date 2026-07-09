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

