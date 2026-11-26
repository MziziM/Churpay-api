// Founder 2026-11-26, after asking where a Sunday service's poster is set: "i think we can allow picture to run for all
// services unless the church wants to change it, and can the notification show the poster and the design for calender
// in admin can it take the form like on member while the functions not changed".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { reminderPosterUrl, allServicesPosterUrl, servicePosterUrl } from "../src/church-calendar.js";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const cal = read("src/church-calendar.js");
const look = read("src/church-look.js");
const jobs = read("src/notification-jobs.js");
const notif = read("src/notifications.js");
const portal = read("public/admin/beta-app.js");
const page = read("public/admin/beta-calendar.js");
const screen = read("../src/screens/CalendarScreen.js");
const app = read("../App.js");

test("one poster per church runs on all services", () => {
  const sql = read("migrations/20261126_0900__church_all_services_poster.sql");
  assert.match(sql, /create table if not exists church_all_services_posters/);
  assert.match(sql, /church_id uuid primary key references churches\(id\) on delete cascade/);
});

test("only this church's staff set or remove it, and only a real picture is taken", () => {
  const route = cal.slice(cal.indexOf('admin("put", "/admin/church-life/services-poster"'), cal.indexOf('admin("post", "/admin/church-life/calendar/activities"'));
  assert.match(route, /"services\.write"/);
  assert.match(route, /const dataUrl = cleanImageDataUrl\(poster\);/);
  assert.match(route, /delete from church_all_services_posters where church_id = \$1", \[church\(req\)\]/);
  assert.match(route, /on conflict \(church_id\) do update set data_url = excluded\.data_url/);
  assert.doesNotMatch(route, /req\.body\?\.churchId|req\.params/); // the church is the signed-in one, never one named in the request
});

test("a service with its own poster shows its own; every other service carries the poster for all", () => {
  assert.match(cal, /imageUrl: s\.posterAt \? servicePosterUrl\(s\.id, s\.posterAt\) : null, allServicesImageUrl: source === "event" \? null : standingUrl,/);
  assert.match(cal, /allServicesImageUrl: a\.kind === "SERVICE" \? standingUrl : null,/); // a service added on the calendar
  assert.match(cal, /virtual: true, allServicesImageUrl: standingUrl \}\);/); // a given Sunday with no service row yet
  // members get the field too
  assert.match(cal, /imageUrl: i\.imageUrl \|\| null, allServicesImageUrl: i\.allServicesImageUrl \|\| null,/);
});

test("among what is coming up it stands once: on the next service that has no poster of its own", () => {
  assert.match(cal, /const next = items\.find\(\(i\) => i\.allServicesImageUrl && !i\.imageUrl && i\.date >= today && i\.published !== false && i\.status !== "CANCELLED"\);/);
  assert.match(cal, /if \(next\) next\.imageUrl = standingUrl;/);
  // "use our illustrations when no poster" (founder, the same day): what is coming shows its poster, or our drawing
  assert.match(screen, /\{item\.imageUrl \? \(\s+<Image source=\{\{ uri: item\.imageUrl \}\}/); // the strip reads imageUrl only
  assert.match(screen, /<NL\.Drawing id=\{item\.illo \|\| KIND_ICON\[item\.kind\] \|\| "ob-cal"\} width=\{nls\(96\)\} paper=\{NLC\.soft\} \/>/);
  assert.match(page, /'<span class="cal-poster-illo">' \+ svg\(itemIllo\(it\)\) \+ '<\/span>'/);
  assert.match(screen, /export const pictureOf = \(item\) => \(item && \(item\.imageUrl \|\| item\.allServicesImageUrl\)\) \|\| null;/);
  assert.equal((screen.match(/image=\{pictureOf\(item\) \|\| undefined\}/g) || []).length, 2); // the day's rows and the year's list
  assert.match(screen, /<Image source=\{\{ uri: pictureOf\(live\) \}\}/); // opened, large
});

test("the picture is served for an active church only", () => {
  const route = look.slice(look.indexOf('"/public/church-life/churches/:churchId/services-poster"'), look.indexOf('"/public/church-life/calendar/:activityId/photo"'));
  assert.match(route, /if \(!uuid\(req\.params\.churchId\)\) return res\.status\(404\)/);
  assert.match(route, /join churches c on c\.id = p\.church_id and coalesce\(c\.active, true\)/);
});

test("a reminder carries the service's own poster, else the activity's photo, else the poster for all", () => {
  const at = "2026-11-26T08:00:00Z";
  const s = "11111111-1111-1111-1111-111111111111", c = "22222222-2222-2222-2222-222222222222", a = "33333333-3333-3333-3333-333333333333";
  assert.equal(reminderPosterUrl({ serviceId: s, posterAt: at, churchId: c, allPosterAt: at }), servicePosterUrl(s, at));
  assert.equal(reminderPosterUrl({ serviceId: s, posterAt: null, churchId: c, allPosterAt: at }), allServicesPosterUrl(c, at));
  assert.match(reminderPosterUrl({ activityId: a, photoAt: at, churchId: c, allPosterAt: at }), /\/calendar\/3{8}-.*\/photo\?v=/);
  assert.equal(reminderPosterUrl({ serviceId: s, churchId: c }), null);
  assert.equal(reminderPosterUrl(), null);
  // the hour-before reminder, the day-before one, and a calendar activity's
  assert.equal((jobs.match(/imageUrl: reminderPosterUrl\(member\),/g) || []).length, 2);
  assert.match(jobs, /imageUrl: reminderPosterUrl\(\{ activityId: activity\.id, photoAt: activity\.photoAt, churchId: activity\.churchId, allPosterAt: activity\.kind === "SERVICE" \? activity\.allPosterAt : null \}\),/);
});

test("the push shows the picture, and only a plain https address is passed on", async () => {
  assert.match(notif, /const pushImage = pushImageUrl\(payloadData\.imageUrl\);/);
  assert.match(notif, /message\.richContent = \{ image: pushImage \};/);
  const src = notif.slice(notif.indexOf("export function pushImageUrl"), notif.indexOf("export async function sendPushForNotification"));
  const pushImageUrl = new Function(src.replace("export function pushImageUrl", "return function pushImageUrl"))();
  assert.equal(pushImageUrl("https://api.churpay.com/api/public/church-life/services/x/poster?v=1"), "https://api.churpay.com/api/public/church-life/services/x/poster?v=1");
  for (const bad of ["", null, "http://api.churpay.com/a.jpg", "data:image/jpeg;base64,AAAA", "javascript:alert(1)", "https://a.b/c d", "https://x/" + "a".repeat(700)]) assert.equal(pushImageUrl(bad), null, String(bad).slice(0, 30));
});

test("the app shows the poster on the opened notification", () => {
  assert.match(app, /const notificationPosterFor = \(notification\) => \{/);
  assert.match(app, /source=\{\{ uri: notificationPosterFor\(openedNotification\) \}\}/);
});

test("the portal: Poster for, on Create service and Edit service, with All services first", () => {
  assert.equal((portal.match(/\{label:'Poster for', name:'posterFor', type:'select', options:\[\{label:'All services', value:'all'\}, \{label:'This service only', value:'this'\}\]\}/g) || []).length, 2);
  assert.match(portal, /function posterIsForAll\(payload\)\{ return String\(payload && payload\.posterFor \|\| 'all'\) !== 'this'; \}/);
  assert.match(portal, /if\(posterIsForAll\(payload\)\) return saveAllServicesPoster\(payload\.posterFile, false\)/);
  assert.match(portal, /if\(posterIsForAll\(payload\)\) return saveAllServicesPoster\(payload\.posterFile, String\(payload\.posterKeep \|\| ''\) === 'remove'\)/);
  // a service that has its own poster opens on This service only, so Remove takes its own, not everyone's
  assert.match(portal, /posterFor:service && service\.hasPoster \? 'this' : 'all'/);
  assert.match(page, /posterFor: svc\.imageUrl && svc\.imageUrl !== svc\.allServicesImageUrl \? 'this' : 'all'/);
});

test("the portal calendar's Month view is the members' form, and nothing it did is gone", () => {
  assert.match(page, /return v === 'month' \|\| v === 'week' \|\| v === 'year' \? v : 'month';/); // opens on Month, a saved choice is kept
  assert.match(page, /<div class="cal-up"><b>Coming up<\/b>/);
  assert.match(page, /data-cal-pick="' \+ iso \+ '"/);
  assert.match(page, /\['M', 'T', 'W', 'T', 'F', 'S', 'S'\]/);
  // Year, Month and Week, the step buttons, Today, Add, Edit, the three cards
  for (const kept of ["['year', 'Year'], ['month', 'Month'], ['week', 'Week']", "data-cal-step=\"-1\"", "data-cal-today", "data-cal-add>", "data-cal-add-date", "data-cal-add-month", "data-cal-past", "data-cal-open-month", "data-cal-activity", "data-cal-delete", "data-cal-cancel-activity", "focus + year + times"]) assert.ok(page.includes(kept), kept);
  // a service's row opens its Edit window with the notes it has (the weekly-schedule mark lives in the notes)
  assert.match(page, /window\.BetaServiceEdit\(\{ serviceId: svc\.serviceId, serviceName: svc\.title, serviceDate: svc\.date, startsAtTime: svc\.time \|\| '', endsAtTime: svc\.endTime \|\| '', location: svc\.venue \|\| '', onlineUrl: svc\.onlineUrl \|\| '', notes: svc\.notes \|\| ''/);
  assert.match(cal, /notes: s\.notes \|\| null, serviceId: s\.id, published:/);
  assert.match(portal, /window\.BetaServiceEdit = function\(values\)\{/);
  assert.match(page, /<b>Poster for all services<\/b>/);
});

// Founder 2026-11-26: "push notification should show also the images, android, iphone and hauwei".
test("the iPhone app carries the extension that fetches the picture for a push", () => {
  const swift = read("../ios/NotificationService/NotificationService.swift");
  assert.match(swift, /class NotificationService: UNNotificationServiceExtension/);
  assert.match(swift, /\(body\["_richContent"\] as\? \[String: Any\]\)\?\["image"\]/); // where Expo's push service puts richContent.image
  assert.match(swift, /text\.lowercased\(\)\.hasPrefix\("https:\/\/"\)/);
  assert.match(swift, /override func serviceExtensionTimeWillExpire\(\)/); // the words are shown even if the picture is slow
  const plist = read("../ios/NotificationService/Info.plist");
  assert.match(plist, /<string>com\.apple\.usernotifications\.service<\/string>/);
  const project = read("../ios/churpaydemo.xcodeproj/project.pbxproj");
  assert.match(project, /PRODUCT_BUNDLE_IDENTIFIER = com\.churgroup\.churpaydemo\.NotificationService;/);
  assert.match(project, /Embed Foundation Extensions/);
  assert.match(project, /NotificationService\.appex in Embed Foundation Extensions/);
});
