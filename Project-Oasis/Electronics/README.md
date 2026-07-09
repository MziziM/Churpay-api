# Electronics

This folder contains Project Oasis engineering, PCB, electronics, diagrams, and BOM references.

## Files

- `05_engineering.md` - system engineering requirements and device flow
- `06_pcb.md` - PCB strategy and board requirements
- `07_electronics.md` - electronics architecture and component blocks
- `BOM/obasket_lite_bom.csv` - oBasket Lite estimate-level BOM
- `BOM/ostand_bom.csv` - oStand estimate-level BOM
- `Diagrams/wiring_notes.md` - wiring notes and harness guidance
- `Diagrams/device_flow.mmd` - Mermaid device flow
- `Diagrams/churpay_sync_flow.mmd` - Mermaid sync sequence
- `Diagrams/hardware_architecture.mmd` - Mermaid hardware architecture

## Engineering Priority

Prototype with development boards first. Move to custom PCB only after controller, display, QR/NFC, note validator, battery, and enclosure layout are stable.

## Key Unknowns

- Controller architecture
- Secure element
- Note validator interface
- NFC/payment provider path
- Battery pack and charging profile
- Dock charging contacts

