# Connect Groups — corrected implementation spec

This spec is grounded in the real ChurPay code. Do not rebuild the Connect Groups foundation: most of it already exists. The remaining work is reconciliation, leader access, children at group meetings, and the member apology surface.

## Current State

Already built:

| Area | Real code |
|---|---|
| Admin group list/create/update | `GET/POST/PATCH /api/admin/church-life/groups` in `churpay-api/src/routes.payments.js` |
| Admin group members | `GET/POST /api/admin/church-life/groups/:groupId/members` |
| Admin group meetings | `GET/POST/PATCH /api/admin/church-life/groups/:groupId/meetings` |
| Admin group attendance | `GET/PUT /api/admin/church-life/groups/:groupId/meetings/:meetingId/attendance` |
| Attendance statuses | `PRESENT`, `LATE`, `ABSENT`, `EXCUSED` in `church_group_attendance` |
| Attendance sync | `syncConnectGroupMeetingAttendanceToService(...)` syncs group meeting attendance into the linked service counts |
| Meeting ↔ service auto-link | Creating a meeting calls `syncConnectGroupMeetingServiceLink(...)`, which creates/links a `church_services` row and sets `church_group_meetings.service_id`. So `service_id` is reliably present for new meetings — apologies and children attach by it. This makes Gaps 1, 3 and 4 low-risk **wiring**, not new plumbing. (Verified: `routes.payments.js:32413+`; the `connect_groups_service_links` migration adds the `service_id` **column** to `church_group_meetings` — there is no separate link table.) |
| Member group list | `GET /api/church-life/groups` |
| Member group meetings | `GET /api/church-life/groups/:groupId/meetings` |
| Member apologies | `POST /api/church-life/apologies`, stored in `church_apologies` by `service_id` |
| Admin UI foundation | `operationsViewGroups`, `operationsGroupDialog`, group tables in `public/admin/index.html` / `app.js` |

Recently surfaced:

- The admin **Connect Groups** tab is now visible in Church Life.
- The groups API returns meeting stats for active groups, met-this-week, latest check-ins, latest apologies, and average attendance.

## Real Gaps To Build

### 1. Reconcile Member Apologies Into Group Attendance

Problem:

- Leaders mark apologies as `EXCUSED` in `church_group_attendance`.
- Members submit apologies into `church_apologies` against the meeting's linked `service_id`.
- The current group attendance roster does not pull `church_apologies` into the group meeting attendance response, so a member's "I can't make it" can be invisible to the group leader.

Build:

- In `GET /api/admin/church-life/groups/:groupId/meetings/:meetingId/attendance`, join `church_apologies` using the meeting's `service_id`.
- For each group member, expose:
  - `apologyId`
  - `apologyStatus`
  - `apologyReason`
  - `apologyCreatedAt`
  - `effectiveStatus`
- `effectiveStatus` rules:
  - If `church_group_attendance.status` exists, use it.
  - Else if a submitted apology exists for that member and service, show `EXCUSED`.
  - Else show `UNMARKED`.
- In the admin roster UI, display submitted apologies as `Apology` before the leader saves attendance.
- When saving attendance, preserve explicit leader choices and write `EXCUSED` for apology rows if the leader confirms them.

Acceptance:

- A member submits "I can't make it" for a group meeting.
- The group leader opens that meeting's attendance roster.
- The member appears as `Apology` / `EXCUSED` without manual leader entry.

### 2. Add Leader-Scoped Group Attendance

Problem:

- The working attendance write endpoint is admin-scoped: `/api/admin/church-life/groups/:groupId/meetings/:meetingId/attendance`.
- Cell/connect-group leaders in the mobile app should not need full admin access to take attendance.

Build:

- Add leader-scoped routes under the member/auth namespace, for example:
  - `GET /api/church-life/leader/groups`
  - `GET /api/church-life/leader/groups/:groupId/meetings/:meetingId/attendance`
  - `PUT /api/church-life/leader/groups/:groupId/meetings/:meetingId/attendance`
- Gate access by real group leadership:
  - `church_groups.leader_member_pk = req.user.id`, or
  - active `church_group_members.member_role in ('LEADER', 'ASSISTANT')` — these are the real DB constraint values (`church_crm_core.sql:68`: `LEADER`, `ASSISTANT`, `MEMBER`, `VOLUNTEER`). Do **not** use `ASSISTANT_LEADER` — it will never match.
- Reuse the same validation and write logic as the admin attendance endpoint.
- Do not give leaders full admin permissions.

Acceptance:

- A group leader can take attendance for only their own groups.
- A non-leader cannot read or write another group's roster.
- Admin endpoint remains unchanged.

### 3. Children At Connect Group Meetings

Problem:

- `church_group_attendance` is members-only and validates against `church_group_members`.
- Children live in the children check-in system and should be checked into the meeting's linked service, not into `church_group_attendance`.

Build:

- For a group meeting, use `church_group_meetings.service_id` as the service to check children into.
- Add children section to the group check-in surface:
  - show guardian-linked children for group members,
  - allow walk-in child if the meeting allows it,
  - call existing children check-in endpoint against the meeting `serviceId`.
- Pickup should remain in the existing children pickup flow, with parent/guardian identity captured as already implemented.

Acceptance:

- Leader checks in a child at a connect group.
- The child appears in the current children roster for that connect-group service.
- Pickup records still show who collected the child.

### 4. Member App Group Apology Surface

Problem:

- The apology endpoint exists, but members need a clean path from their group meeting to `POST /api/church-life/apologies`.

Build:

- In member app Church Life, show upcoming connect-group meetings from:
  - `GET /api/church-life/groups`
  - `GET /api/church-life/groups/:groupId/meetings`
- Add **I can't make it** action.
- Submit `POST /api/church-life/apologies` with the linked meeting `serviceId` and optional reason.
- After submit, show the apology status on the meeting card.

Acceptance:

- Member taps "I can't make it" on a group meeting.
- Admin/leader roster shows the apology through Gap 1.

### 5. Admin UI Finish

The admin tab is surfaced, but the deeper working view should still be finished:

- Add meeting selector under Connect Groups.
- Add attendance roster for selected meeting.
- Rows should support `Present`, `Late`, `Absent`, `Apology`.
- Add save button that uses existing `PUT /api/admin/church-life/groups/:groupId/meetings/:meetingId/attendance`.
- Keep existing light admin theme and classes. No new visual system.

Acceptance:

- Admin opens Church Life > Connect Groups.
- Selects a group and meeting.
- Marks attendance and saves.
- Counts sync into the linked service.

## Do Not Build

- Do not rebuild group CRUD.
- Do not create duplicate group tables.
- Do not create a second apology table.
- Do not create a parallel children check-in model for groups.
- Do not grant group leaders admin portal permissions just to take attendance.
- Do not introduce a new theme or component style.

## Suggested Build Order

1. Reconcile `church_apologies` into group attendance GET response.
2. Finish admin meeting selector + attendance roster UI.
3. Add leader-scoped read/write endpoints.
4. Wire mobile leader check-in.
5. Wire member app group apology.
6. Add children-at-group using the linked service's children check-in flow.

## Test Checklist

- Admin can create/pause/restore a group.
- Admin can create or open a group meeting.
- Admin can mark `PRESENT`, `LATE`, `ABSENT`, `EXCUSED`.
- Attendance sync updates linked service counts.
- Member apology appears on leader/admin roster.
- Group leader can update only their own group.
- Child check-in uses the meeting's `service_id`.
- Pickup still records collector identity.
