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

