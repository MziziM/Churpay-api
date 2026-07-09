# 17 ChurPay Software

Project Oasis hardware depends on ChurPay software for device pairing, sessions, sync, reconciliation, reporting, and support.

## Core Software Jobs

- Register device
- Pair device to church
- Assign device to service session
- Configure active funds
- Receive device events
- Handle offline replay
- Reconcile cash and digital giving
- Show device health
- Log tamper events
- Disable lost devices

## Sync Flow

```mermaid
sequenceDiagram
  participant Device as Oasis Device
  participant API as ChurPay Device API
  participant Cloud as ChurPay Cloud
  participant Admin as Admin Dashboard

  Device->>API: Heartbeat with battery, network, sensors
  API-->>Device: Config and remote actions
  Admin->>Cloud: Create offering session
  Device->>API: Fetch assigned session
  API-->>Device: Funds and feature flags
  Device->>Device: Record cash, QR, NFC, lookup events
  alt Online
    Device->>API: Sync event batch
    API->>Cloud: Validate and store
    Cloud-->>Admin: Update live totals
  else Offline
    Device->>Device: Store signed local queue
    Device->>API: Replay on reconnect
    API->>Cloud: Deduplicate by event ID
    Cloud-->>Admin: Update sync status
  end
  Admin->>Cloud: Submit cash count
  Cloud-->>Admin: Reconciled report
```

## Device Entities

Recommended backend entities:

- `hardware_devices`
- `hardware_device_events`
- `hardware_device_assignments`
- `offering_sessions`
- `offering_session_devices`
- `offering_cash_counts`
- `device_sync_batches`
- `device_tamper_incidents`
- `device_firmware_versions`

## Device Health Fields

- Device ID
- Serial number
- Model
- Firmware version
- Church
- Campus
- Battery percent
- Charging state
- Network state
- Last sync
- Queued events
- Tamper state
- Drawer state
- Assigned session

## Cash Attribution Rule

Cash must only sync to a member profile when the giver is explicitly identified.

Accepted methods:

- Member QR
- Phone lookup
- NFC member token
- Admin/usher lookup with permission

Anonymous cash remains service-level cash until manually reconciled.

## API Reference

Detailed draft API: `api/device_api_spec.md`

## Software Risks

- Duplicate offline events
- Device clock drift
- Weak Wi-Fi
- Token compromise
- Lost device
- Member privacy issues
- Firmware update failure

