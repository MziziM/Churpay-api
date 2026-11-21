import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Source-text checks for the locked kiosk (public/admin/mockups/kiosk-sunset.locked.html, 2026-09-11):
// ten frames — idle, door, doorok, kids, kidsdone, pickup, visitor, visitorok, cashcount, cashok.
const appSource = await readFile(new URL("../../App.js", import.meta.url), "utf8");
// The kiosk translates its words (t()/tk() from src/lib/i18n, 2026-09-28). Read it with the wrappers peeled off, so
// these checks still pin the locked English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const kioskSource = untranslated(await readFile(new URL("../../src/kiosk/ChurchLifeKioskRedesign.js", import.meta.url), "utf8"));
const screenSource = await readFile(new URL("../../src/components/ui/Screen.js", import.meta.url), "utf8");

test("kiosk carries the ten locked frames' copy", () => {
  for (const copy of [
    "Welcome home.",
    "Tap what you're here for.",
    "Who's checking in?",
    "Who's with you today?",
    "Brought an envelope?",
    "Who's staying with us today?",
    "Add a child",
    "Pickup code",
    "Enter the pickup code",
    "Or scan the label or the parent's app",
    "Wrong guardian?",
    "Welcome. Tell us who you are.",
    "Made a decision today", // founder 2026-09-27: the decision is recorded after the altar call, not on the morning form
    "What happens next",
    "Count today's offering",
    "Envelopes noted at the door",
    "Audit trail",
    "Submit count · both PINs",
    "Count saved.",
    "On its way to the Money tab for approval",
    "Done · back to the door",
    "View the count",
  ]) {
    assert.ok(kioskSource.includes(copy), `missing locked copy: ${copy}`);
  }
});

test("sizes come from the 1200pt lock through k()", () => {
  // landscape scales from the 1200pt lock; upright the same sizes scale from 820pt so nothing shrinks to fit
  assert.match(kioskSource, /const scale = Math\.min\(1\.2, Math\.max\(0\.72, width \/ \(props\.kioskLandscape \? 1200 : 820\)\)\)/);
  // new look 2026-11-11 (kiosk demo Mk4fRsaUXSemX4Q9mPUd3e): the demo's sizes, still through k()
  assert.match(kioskSource, /height: k\(68\), borderRadius: 999/); // .kcta
  assert.match(kioskSource, /fontSize: k\(64\), lineHeight: k\(68\)/); // idle h1
  assert.match(kioskSource, /fontSize: k\(96\)/); // pickup code
  assert.match(kioskSource, /width: k\(92\), height: k\(112\), borderRadius: k\(20\)/); // code boxes
  assert.match(kioskSource, /flex: landscape \? 1 : scrollingMain \? 1\.6 : undefined/); // split (upright: forms that scroll get a share)
  assert.match(kioskSource, /width: landscape \? k\(430\) : undefined/); // the white panel (.kside)
  assert.match(kioskSource, /<Illo id=\{art\} width=\{k\(150\)\} \/>/); // done screens (.kok)
  assert.match(kioskSource, /teal: "#09A895"/);
  assert.match(kioskSource, /action: "#121514"/);
});

test("the kiosk is rendered edge to edge inside AdminCheckIns", () => {
  const start = appSource.indexOf("function AdminCheckInsScreen");
  const end = appSource.indexOf("function AdminQrScreen", start);
  const checkInsSource = appSource.slice(start, end);
  assert.match(checkInsSource, /const kioskRedesignEnabled = kioskMode;/);
  assert.match(checkInsSource, /disableScroll=\{kioskRedesignEnabled && activeMode !== "events"\}/);
  assert.match(checkInsSource, /horizontalPadding=\{kioskRedesignEnabled \? 0/);
  assert.match(checkInsSource, /safeAreaEdges=\{kioskRedesignEnabled \? \["left", "right"\] : undefined\}/);
  assert.match(checkInsSource, /overlay=\{kioskRedesignEnabled && activeMode !== "events" \? null : checkInsNoticeOverlay\}/);
  // on a tablet the side edges become equal padding (a camera cutout on one side would otherwise push it across)
  assert.match(screenSource, /<SafeAreaView edges=\{resolvedSafeAreaEdges\}/);
  assert.match(screenSource, /: safeAreaEdges;/);
  assert.match(kioskSource, /<StatusBar hidden \/>/);
});

test("staff desk branches remain separate from the kiosk component", () => {
  assert.match(appSource, /activeMode === "members" && !kioskMode/);
  assert.match(appSource, /activeMode === "register" && !kioskMode/);
  assert.match(appSource, /activeMode === "children" && \(!kioskMode \|\| !kioskRedesignEnabled\)/);
});

test("idle: the church's own card (cover, logo, Welcome home., service pills) beside four tiles with the first ringed", () => {
  // new look 2026-11-11: the street drawing and the peach wash are gone; the church's cover comes from the public visit page
  assert.match(kioskSource, /<CoverPhoto uri=\{cover\} focus=\{look\?\.coverFocus\} height=\{coverH\} \/>/);
  assert.match(kioskSource, /getPublicChurchVisit\(lookChurchId\)/);
  assert.doesNotMatch(kioskSource, /<Illo id="il-hero"/);
  assert.match(kioskSource, /const pills = \(dayServices\.length \? dayServices : service \? \[service\] : \[\]\)/);
  assert.match(kioskSource, /ring=\{!!tile\.first\}/);
  assert.match(appSource, /kioskServices=\{services\}/);
});

test("door: household chips, envelope row as a toggle, Usher by default (founder 2026-09-26) recorded as the check-in method", () => {
  assert.match(kioskSource, /label: t\("\{child\} · kids", \{ child: firstName\(childName\(child\)\) \}\)/);
  assert.match(kioskSource, /pill=\{householdSize\(person\) > 1 \? t\("Family of \{person\}", \{ person: householdSize\(person\) \}\) : undefined\}/);
  assert.match(kioskSource, /accessibilityRole="switch" accessibilityState=\{\{ checked: envelope \}\}/);
  assert.match(kioskSource, /t\(peopleCount === 1 \? "Check in 1 person" : "Check in \{n\} people", \{ n: peopleCount \}\)/);
  assert.match(appSource, /doorSelectedKidIds/);
  assert.match(appSource, /useState\("USHER"\)/);
  assert.match(appSource, /checkInMethod: kioskMode && \["TAP", "QR", "USHER"\]\.includes\(kioskDoorEntryMethod\) \? kioskDoorEntryMethod : "USHER"/);
  assert.match(appSource, /householdChildren: Array\.isArray\(selectedDoorMember\?\.householdChildren\)/);
});

test("door confirmation: charcoal frame with kids-church and next-event cards, envelope noted", () => {
  assert.match(kioskSource, /Kids church opens at \{time\}/);
  assert.match(kioskSource, /const event = useNextEvent\(\)/);
  assert.match(kioskSource, /places left/);
  assert.match(kioskSource, /"envelope noted"/);
  assert.match(appSource, /envelopeNoted: doorGivingMode === "cash"/);
  assert.match(appSource, /kioskDoorConfirmation && activeMode !== "cashCount" \? "#1B2430" : "#F7F8F8"/);
});

test("kids: steps, parent card, child tiles, rooms side, already-present children reuse the family code", () => {
  assert.match(kioskSource, /\["Parent", "Children", "Done"\]/);
  assert.match(kioskSource, /Change parent/);
  // 2026-11-21 (founder: "remove explanations", whole kiosk): the tile keeps its title, the line under it is gone
  assert.match(kioskSource, /dashed title="Add a child" onPress=/);
  assert.match(kioskSource, /Youth · checks in at the door/);
  assert.match(appSource, /existingCheckIns\.push\(result\.checkIn\)/);
  assert.match(appSource, /token: String\(existing\?\.pickup\?\.token \|\| existing\?\.pickupToken \|\| ""\)\.trim\(\)/);
});

test("pickup code frame: 96pt code with QR, label previews, Next family / Reprint labels", () => {
  assert.match(kioskSource, /<QRCode value=\{qr\} size=\{k\(104\)\}/);
  assert.match(kioskSource, /What prints/);
  assert.match(kioskSource, /label="Next family"/);
  assert.match(kioskSource, /label="Reprint labels"/);
  assert.match(appSource, /parentName: effectiveParentName \|\| undefined/);
});

test("pickup: four code boxes auto-verify, older five-character codes still accepted, guardian shown before release", () => {
  assert.match(kioskSource, /const LEN = 4;/);
  assert.match(kioskSource, /const MAX = 5;/);
  assert.match(kioskSource, /typed\.length === LEN \|\| typed\.length === MAX/);
  assert.match(kioskSource, /setTimeout\(\(\) => inputRef\.current\?\.focus\(\), 250\)/);
  assert.match(kioskSource, /Registered guardian/);
  assert.match(kioskSource, /Release \{children\} to \{guardian\}", \{ children: joinNames\(matches\.map\(\(m\) => firstName\(m\?\.childName\)\)\)/);
  assert.match(appSource, /verifyOnly: true/);
});

test("visitor: three fields, decide card, More details pinned at the bottom, three next-step rows, confirmation cards", () => {
  assert.match(kioskSource, /label="Came with · optional"/);
  assert.match(kioskSource, /label="Email · optional"/);
  assert.match(kioskSource, /label="Birthday · optional"/);
  assert.match(kioskSource, /label="Address · optional"/);
  assert.match(kioskSource, /Add a name to continue/);
  assert.match(kioskSource, /"A call this week"/);
  assert.match(kioskSource, /"The Churpay app"/);
  assert.match(kioskSource, /Sit with the \{cameWith\} row/);
  assert.match(kioskSource, /"No pressure to give"/);
  assert.match(appSource, /kind: "visitor"/);
  assert.match(appSource, /cameWith: String\(registerCameWith \|\| ""\)\.trim\(\)/);
});

test("cash count: approved counters, per-fund amounts, pinned total, envelope tally, both PINs on a keypad, light receipt", () => {
  assert.match(kioskSource, /listChurchLifeCashCounters\(\{ limit: 200 \}\)/);
  assert.match(kioskSource, /minWidth: k\(190\)/); // .amt
  assert.match(kioskSource, /fontSize: k\(56\), letterSpacing: -1\.5/); // total
  assert.match(kioskSource, /mainFooter=/);
  assert.match(kioskSource, /envelopeTally\?\.count/);
  assert.match(kioskSource, /getChurchLifeDoorEnvelopes\(\{ serviceId: service\.id \}\)/);
  assert.match(appSource, /setDoorEnvelopeTally\(\(current\) => \(\{ count: current\.count \+ 1/);
  assert.match(kioskSource, /function PinPad/);
  assert.match(kioskSource, /onChange=\{pinStage === "recorder" \? setRecorderPin : setWitnessPin\}/);
  assert.match(kioskSource, /light\s+ring=\{false\}/);
  assert.match(kioskSource, /amount=\{money\(receipt\.totalAmountCents \?\? total\)\}/);
});

test("door kiosk keeps cash count as an allowed parent mode", () => {
  assert.match(appSource, /kioskMode && kioskDeviceMode === "DOOR"\) allowedModes\.push\("cashCount"\)/);
  assert.match(kioskSource, /if \(key === "pickup"\) return goToMode\("children", "PICKUP"\)/);
});

test("kiosk device login is not followed by a second tablet-lock PIN", () => {
  assert.doesNotMatch(appSource, /KIOSK_PIN_STORAGE_PREFIX|KIOSK_IDLE_LOCK_MS|kioskPinModalVisible|Set kiosk PIN|Enter kiosk PIN/);
});

test("deep links skip the idle stage; the tablet menu has a visible button and still opens on a long press", () => {
  assert.match(kioskSource, /useState\(!String\(props\.directMode/);
  assert.match(appSource, /directMode=\{requestedDeskMode\}/);
  // 2026-09-22: nobody discovered the long press, so the top bar got a button that opens the same sheet
  // 2026-11-21 ("yes add them"): the start screen's three dots are Printer and Sign out buttons as well
  assert.doesNotMatch(kioskSource, /ellipsis-horizontal/);
  // 2026-11-21 (founder: "three dots button can we have printer near home button and signout button"): on the top bar
  // the three dots became Printer and Sign out beside Home; the start screen keeps its menu button
  assert.match(kioskSource, /onPrinter=\{\(\) => props\.setPrinterSettingsOpen\?\.\(true\)\} onSignOut=\{askSignOut\}/);
  assert.match(kioskSource, /onLongPress=\{\(\) => setMenuOpen\(true\)\}/);
  assert.match(kioskSource, /label="Sign out"/);
  assert.match(kioskSource, /label="Printer"/);
});

test("door QR entry uses the real service check-in link", () => {
  assert.match(kioskSource, /getAdminChurchLifeServiceCheckInLink\(selectedService\.id\)/);
  assert.match(kioskSource, /onPress=\{\(\) => void openQr\(\)\}/); // "Long queue? Show the check-in QR"
  assert.match(appSource, /getAdminChurchLifeServiceCheckInLink\(selectedServiceId\)/);
});
