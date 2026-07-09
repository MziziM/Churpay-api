# Device API Specification

Project Oasis Device API  
Version: Draft v1.0  
Status: Concept specification  
Base URL: TBD

## Purpose

The Device API connects Project Oasis hardware to ChurPay cloud services. It supports device pairing, service session assignment, event ingestion, offline sync, health reporting, firmware reporting, and remote device actions.

## Design Rules

- Every device belongs to exactly one church at a time.
- Every event must be idempotent.
- Offline devices must be able to replay events safely.
- Cash/member attribution must be explicit.
- Device credentials must be revocable.
- All timestamps should include timezone or use UTC.
- Final authentication method is TBD.

## Authentication

Draft approach:

- Device has a provisioned serial number.
- Pairing creates a scoped device credential.
- Device sends credential with each API call.
- Server can revoke device credential.

Authentication mechanism:

- Bearer token, mTLS, signed request, or secure element-backed signature: TBD

## Common Fields

```json
{
  "deviceId": "dev_123",
  "serialNumber": "OASIS-LITE-000123",
  "churchId": "church_123",
  "firmwareVersion": "0.1.0",
  "model": "OBASKET_LITE",
  "timestamp": "2026-06-28T12:00:00Z"
}
```

## Device Models

Allowed values:

- `OBASKET_LITE`
- `OBASKET_PRO`
- `OSTAND`
- `OBOX`
- `OMINI`
- `ODOCK`

## Pairing

### Create Pairing Challenge

`POST /api/devices/pairing/challenge`

Request:

```json
{
  "serialNumber": "OASIS-LITE-000123",
  "model": "OBASKET_LITE",
  "firmwareVersion": "0.1.0"
}
```

Response:

```json
{
  "pairingCode": "123456",
  "pairingQrPayload": "churpay-device-pair://123456",
  "expiresAt": "2026-06-28T12:10:00Z"
}
```

### Confirm Pairing

Admin-side endpoint, final route TBD.

Expected result:

```json
{
  "deviceId": "dev_123",
  "churchId": "church_123",
  "deviceToken": "TBD",
  "assignedName": "oBasket Lite 1"
}
```

## Device Heartbeat

`POST /api/devices/{deviceId}/heartbeat`

Request:

```json
{
  "timestamp": "2026-06-28T12:00:00Z",
  "firmwareVersion": "0.1.0",
  "batteryPercent": 82,
  "charging": false,
  "network": {
    "state": "ONLINE",
    "type": "WIFI",
    "rssi": -58
  },
  "storage": {
    "queuedEvents": 4
  },
  "sensors": {
    "drawerInserted": true,
    "drawerLocked": true,
    "tamperOpen": false
  }
}
```

Response:

```json
{
  "ok": true,
  "serverTime": "2026-06-28T12:00:02Z",
  "actions": []
}
```

Possible remote actions:

- `SYNC_NOW`
- `FETCH_CONFIG`
- `DISABLE_DEVICE`
- `UPDATE_FIRMWARE`
- `DISPLAY_MESSAGE`

## Fetch Device Configuration

`GET /api/devices/{deviceId}/config`

Response:

```json
{
  "deviceId": "dev_123",
  "churchId": "church_123",
  "assignedName": "oBasket Lite 1",
  "activeSession": {
    "sessionId": "ofs_123",
    "name": "Sunday 09:00 Service",
    "campusId": "campus_123",
    "funds": [
      { "fundId": "fund_general", "label": "General Offering" },
      { "fundId": "fund_tithe", "label": "Tithe" }
    ]
  },
  "features": {
    "qr": true,
    "nfc": true,
    "cash": true,
    "noteValidator": true,
    "cardPresent": false
  }
}
```

## Event Sync

`POST /api/devices/{deviceId}/events`

Request:

```json
{
  "syncBatchId": "batch_20260628_0001",
  "events": [
    {
      "eventId": "evt_device_local_000001",
      "localSequence": 1,
      "type": "session.started",
      "occurredAt": "2026-06-28T08:55:00Z",
      "sessionId": "ofs_123",
      "payload": {
        "operatorId": "member_admin_123"
      },
      "payloadHash": "TBD"
    },
    {
      "eventId": "evt_device_local_000002",
      "localSequence": 2,
      "type": "cash.note_accepted",
      "occurredAt": "2026-06-28T09:20:00Z",
      "sessionId": "ofs_123",
      "payload": {
        "fundId": "fund_general",
        "amount": 10000,
        "currency": "ZAR",
        "memberId": "mem_123",
        "anonymous": false
      },
      "payloadHash": "TBD"
    }
  ]
}
```

Response:

```json
{
  "ok": true,
  "accepted": ["evt_device_local_000001", "evt_device_local_000002"],
  "duplicates": [],
  "rejected": []
}
```

Amount format:

- Use minor units. R100.00 = `10000`.

## Event Types

### Device Events

- `device.booted`
- `device.shutdown`
- `device.heartbeat`
- `device.online`
- `device.offline`
- `device.battery_low`
- `device.battery_critical`
- `device.tamper_detected`
- `device.disabled`

### Drawer Events

- `drawer.locked`
- `drawer.unlocked`
- `drawer.opened`
- `drawer.removed`
- `drawer.inserted`

### Session Events

- `session.started`
- `session.paused`
- `session.closed`

### Giving Events

- `cash.intake_detected`
- `cash.coin_tray_used`
- `cash.note_accepted`
- `cash.count_submitted`
- `member.lookup_started`
- `member.identified`
- `qr.presented`
- `qr.scanned`
- `nfc.read`
- `payment.started`
- `payment.confirmed`
- `payment.failed`

## Member Lookup

`POST /api/devices/{deviceId}/member-lookup`

Request:

```json
{
  "sessionId": "ofs_123",
  "method": "PHONE",
  "query": "+27821234567"
}
```

Response:

```json
{
  "found": true,
  "member": {
    "memberId": "mem_123",
    "displayName": "Thabo M.",
    "maskedPhone": "+27 82 *** 4567"
  }
}
```

Privacy rule:

- Device should show masked identity only.
- Full member details should stay in ChurPay admin/member systems.

## Offering Sessions

### Fetch Active Sessions

`GET /api/devices/{deviceId}/offering-sessions/active`

Response:

```json
{
  "sessions": [
    {
      "sessionId": "ofs_123",
      "name": "Sunday 09:00 Service",
      "campus": "Main Campus",
      "startsAt": "2026-06-28T07:00:00Z",
      "funds": [
        { "fundId": "fund_general", "label": "General Offering" },
        { "fundId": "fund_tithe", "label": "Tithe" }
      ]
    }
  ]
}
```

## Cash Count Submission

Usually admin-side, but device may submit draft count where allowed.

`POST /api/offering-sessions/{sessionId}/cash-counts`

Request:

```json
{
  "deviceId": "dev_123",
  "countedByMemberId": "mem_admin_123",
  "currency": "ZAR",
  "lines": [
    { "denomination": "R100", "quantity": 12, "amount": 120000 },
    { "denomination": "R50", "quantity": 8, "amount": 40000 }
  ],
  "totalAmount": 160000,
  "notes": "Counted after 09:00 service"
}
```

Response:

```json
{
  "cashCountId": "cash_count_123",
  "status": "SUBMITTED"
}
```

## Error Format

```json
{
  "ok": false,
  "error": "invalid_session",
  "message": "The session is closed or not assigned to this device.",
  "retryable": false
}
```

## Security Notes

- Final auth and signing approach is TBD.
- TLS required.
- Device tokens must be revocable.
- Sensitive payloads should not expose full member data.
- Device should never store raw card data.
- Payment-provider SDK rules must be followed.

## Open Questions

- Final API base path
- Final auth mechanism
- Secure element choice
- Firmware OTA endpoint
- Admin dashboard schema
- Device provisioning workflow
- Payment-provider event mapping
- Exact cash reconciliation schema

