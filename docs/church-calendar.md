# Church calendar (2026-09-11)

**Where:** admin portal → Church Life → Calendar (`public/admin/beta-calendar.js`, block `data-section-page="calendar"` in `beta.html`). Drawn in the locked portal language (cards, rows, status words, `.modal` fields).

**What it does**
- A year view (12 month cards) of everything on at church: activities the church adds, services, events, and the weekly service times ("Given") that come from the church's weekly service schedule (`churches.admin_portal_settings.serviceSchedule`, set under Admin › Settings). Sundays are never typed in by hand.
- "+ Add activity" (or the + on a month) opens the lock-style form: name, kind (Service · Event · Meeting · Outreach · Camp or trip · Conference · Holiday · Other), date / end date, start and end time, venue, repeats (once / weekly / monthly / yearly) with an until date, notes.
- **Activities of kind Service create `church_services` rows immediately** for every occurrence (up to 120), so Services, rosters, plans, the kiosk and the pastors app see them months ahead. Duplicates on the same date and name are skipped. Editing an activity updates its future services that have no check-ins; cancelling or deleting removes those future services (services with check-ins are kept, unpublished on cancel).
- Weekly / monthly / yearly service activities are rolled forward by the nightly church-growth job (`materializeCalendarServicesForChurches`, horizon `CHURCH_CALENDAR_SERVICE_HORIZON_DAYS`, default 120).
- Clicking an activity row opens it for editing; the month cards show "Given" for weekly service times, "Service" for services, "Event" for published events, "Planned" for other activities.

**API** (`src/church-calendar.js`, mounted from `routes.payments.js`)
- `GET /admin/church-life/calendar?year=YYYY` (services.read) → `{ schedule, activities, items[], counts }`. Also materialises this year's service activities.
- `POST /admin/church-life/calendar/activities` (services.write) → `{ activity, servicesCreated }`.
- `PATCH /admin/church-life/calendar/activities/:id` — title, venue, notes, times, status ACTIVE|CANCELLED, visibleToMembers.
- `DELETE /admin/church-life/calendar/activities/:id`.
- `GET /church-life/calendar?year=YYYY` (members) → published activities, services and events for the member app.

**Migration:** `migrations/20260911_2100__church_calendar.sql` (`church_calendar_activities`, `church_services.calendar_activity_id`). Run `npm run migrate` on production before deploying.

**Still open**
- The member app does not show non-service activities yet (the member endpoint exists; the locked member Church Life screen has no calendar rows).
- Activities of kind Event are calendar-only; ticketed events still live under Church Life › Events.
- Campus selection is accepted by the API but not exposed in the form.

## Schedule-ahead services (2026-09-12)
`materializeScheduleServices` turns the weekly service schedule into service rows up to 7 days ahead (`SCHEDULE_AHEAD_DAYS`), from the nightly growth job and from the calendar page load. The notification job still creates the day-of row at local midnight; both dedupe on date + name / auto-created MAIN service, so they never double up. This is why the pastors app, kiosk and portal see "This Sunday" during the week.

