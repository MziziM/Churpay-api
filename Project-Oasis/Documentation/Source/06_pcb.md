# 06 PCB

PCB work should be staged. Do not design a final custom board until component choices and enclosure layout are stable.

## PCB Strategy

| Stage | PCB Approach |
|---|---|
| Bench prototype | Development boards and breakout modules |
| Alpha prototype | Small interface PCB for sensors, LEDs, and power distribution |
| Pilot build | Custom controller/interface PCB with test points |
| Production | DFM-reviewed PCB with manufacturing test fixture |

## Recommended Boards

### Main Controller Board

Purpose:

- Host controller or interface to controller module
- Local storage
- Secure element TBD
- Communication buses
- Sensor inputs
- LED/speaker outputs

### Power Board

Purpose:

- Battery input
- BMS/fuel gauge interface
- Charging input
- Dock charging input TBD
- Protected power rails

### Sensor Interface Board

Purpose:

- Drawer switch
- Enclosure tamper switch
- Coin tray sensor
- Note validator signal interface
- Optional shock sensor TBD

### LED/Status Board

Purpose:

- Teal LED feedback
- Status points
- Cable reduction around top lid

## PCB Design Requirements

- Use keyed connectors.
- Include clear silkscreen labels.
- Include test pads for factory QC.
- Keep high-current traces separate from signal lines.
- Protect exposed external interfaces.
- Add reverse polarity and overcurrent protection where practical.
- Use mounting holes and strain relief support.

## Test Points

Required test points:

- Battery voltage
- 5V rail
- 3.3V rail
- Charge status
- Tamper input
- Drawer sensor input
- LED output
- NFC communication
- QR scanner communication
- Note validator communication

## Unknowns

- Final controller architecture
- Final secure element
- Final note validator interface
- Final NFC/payment provider interface
- Final dock charging strategy
- Final PCB stackup
- Final compliance requirements

