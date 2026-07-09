# Firmware

This folder contains firmware and ChurPay device software direction.

## Files

- `API/17_churpay_software.md` - ChurPay software and device sync direction
- `API/device_api_spec.md` - draft device API

## Firmware Responsibilities

- Device boot and pairing
- Service session config
- Cash, QR, NFC/member lookup event capture
- Offline local queue
- Idempotent sync
- Battery monitoring
- Tamper and drawer event logging
- Firmware version reporting
- Remote disable/update support, final approach TBD

## Firmware Unknowns

- Final controller
- Secure credential storage
- OTA update strategy
- Payment-provider SDK behavior
- Event signing method

