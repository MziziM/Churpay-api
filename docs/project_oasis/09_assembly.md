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

