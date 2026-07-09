# 10 - Software Integration

Status: Concept software architecture  
Scope: Device firmware, ChurPay cloud, admin portal, and member workflows

## Integration Goals

- Pair every hardware device to a church.
- Assign devices to service sessions.
- Track cash and digital giving activity.
- Support offline operation.
- Sync events idempotently.
- Show device health in ChurPay.
- Keep member cash attribution explicit.
- Keep audit logs for finance teams.

## Device Lifecycle

1. Manufactured
2. Provisioned with serial number and device key
3. Shipped to church
4. Paired by admin
5. Assigned to campus/location
6. Assigned to service session
7. Used for collection
8. Synced and reconciled
9. Updated or serviced
10. Retired or disabled

## Pairing Flow

1. Admin opens ChurPay admin portal.
2. Admin selects Add Device.
3. Device displays pairing QR or code.
4. Admin scans or enters code.
5. ChurPay binds device to church.
6. Device receives scoped token or credentials.
7. Device appears in device fleet list.

Pairing credentials and secure element implementation: TBD.

## Service Session Flow

1. Admin creates service session.
2. Admin selects date, campus, service name, and active funds.
3. Admin assigns one or more devices.
4. Device downloads session configuration.
5. Usher starts collection.
6. Device logs collection events.
7. Admin closes service session.
8. Finance enters cash count.
9. ChurPay reconciles digital, cash, and manual entries.

## Event Types

Recommended event types:

- `device.booted`
- `device.shutdown`
- `device.heartbeat`
- `device.battery_low`
- `device.offline`
- `device.online`
- `device.tamper_detected`
- `drawer.opened`
- `drawer.removed`
- `drawer.inserted`
- `session.started`
- `session.closed`
- `cash.intake_detected`
- `cash.note_accepted`
- `cash.count_submitted`
- `member.lookup_started`
- `member.identified`
- `qr.presented`
- `qr.scanned`
- `nfc.read`
- `payment.started`
- `payment.confirmed`
- `sync.completed`
- `sync.failed`

## Offline Mode

Required behavior:

- Device continues operating during service.
- Device clearly displays offline state.
- Events are written to local queue.
- Events include local sequence number.
- Sync retries automatically.
- Server deduplicates by event ID.
- Admin sees last sync time.

Events that require live provider authorization, such as card-present payment, may need online mode depending on provider. Final behavior: TBD.

## Member Lookup

Supported methods:

- Phone number
- Member QR
- NFC member token
- Admin/usher lookup: TBD
- Anonymous mode

Cash attribution rule:

Cash is linked to a member only after explicit member identification. Anonymous cash remains session-level cash until manually reconciled.

## Admin Dashboard Requirements

Device fleet:

- Device name
- Serial number
- Model
- Firmware version
- Church/campus
- Battery level
- Network status
- Last sync
- Last tamper event
- Assigned session

Service session:

- Total digital giving
- Cash count
- Cash variance
- Device events
- Fund breakdown
- Member-attributed cash
- Anonymous cash
- Export CSV/PDF

## Security Requirements

- Device credentials must be scoped to one church.
- Device tokens must be revocable.
- Event payloads should be signed or integrity checked.
- Local queue should be encrypted where practical.
- Admin actions must be audit logged.
- Firmware update channel must be protected.
- Lost devices must be remotely disabled.

## Data Model Concepts

Recommended tables or entities:

- `hardware_devices`
- `hardware_device_assignments`
- `hardware_device_events`
- `offering_sessions`
- `offering_session_devices`
- `offering_cash_counts`
- `offering_cash_count_lines`
- `device_firmware_versions`
- `device_sync_batches`
- `device_tamper_incidents`

Exact schema: TBD after backend implementation.

## Firmware UI Screens

oBasket Lite:

- Boot
- Pairing
- Select service
- Ready
- Member lookup
- Cash accepted
- QR/NFC
- Offline
- Battery low
- Drawer locked/unlocked
- Syncing
- Error

oStand:

- Idle
- Give
- Projects
- Events
- Member lookup
- QR handoff
- Payment status
- Admin lock screen

## Integration Risks

- Offline duplicate events
- Provider limitations for card-present payments
- Member attribution confusion
- Device clock drift
- Weak church Wi-Fi
- Firmware update failures
- Lost/stolen devices

