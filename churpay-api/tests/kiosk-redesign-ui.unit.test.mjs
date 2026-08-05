import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const appSource = await readFile(new URL("../../App.js", import.meta.url), "utf8");
const kioskSource = await readFile(new URL("../../src/kiosk/ChurchLifeKioskRedesign.js", import.meta.url), "utf8");

test("kiosk redesign includes the eight approved operational states", () => {
  for (const copy of [
    "Welcome home.",
    "Who’s checking in?",
    "Welcome, {firstName(confirmation?.name)}!",
    "Who’s staying with us today?",
    "Keep this code for pickup.",
    "Enter the pickup code",
    "Welcome someone new",
    "After-service cash count",
  ]) {
    assert.ok(kioskSource.includes(copy), `missing kiosk state: ${copy}`);
  }
});

test("kiosk money surface records envelope intent and excludes terminal/cash-received controls", () => {
  assert.match(kioskSource, /Note a giving envelope \(optional\)/);
  assert.match(kioskSource, /expected cash only/);
  assert.doesNotMatch(kioskSource, /Paystack QR|Cash received|CASH_RECEIVED/);
  assert.match(appSource, /kioskMode \|\| doorCashFlow === "expected" \? "CASH_EXPECTED"/);
});

test("staff desk branches remain separate from the kiosk component", () => {
  assert.match(appSource, /activeMode === "members" && !kioskMode/);
  assert.match(appSource, /activeMode === "register" && !kioskMode/);
  assert.match(appSource, /activeMode === "children" && \(!kioskMode \|\| !kioskRedesignEnabled\)/);
});

test("kiosk redesign feature flag is declared inside the admin check-ins screen", () => {
  const start = appSource.indexOf("function AdminCheckInsScreen");
  const end = appSource.indexOf("function AdminQrScreen", start);
  const checkInsSource = appSource.slice(start, end);
  assert.match(checkInsSource, /const kioskRedesignEnabled = kioskMode;/);
  assert.match(checkInsSource, /kioskRedesignEnabled && activeMode !== "events"/);
});

test("kiosk design system keeps large type and touch targets", () => {
  assert.match(kioskSource, /fontSize: 38/);
  assert.match(kioskSource, /minHeight: 64/);
  assert.match(kioskSource, /#09A895/);
  assert.match(kioskSource, /fontFamily: fonts\.extraBold/);
});

test("kiosk header uses the Churpay wordmark and registration errors remain visible", () => {
  assert.match(kioskSource, /churpay-logo\.png/);
  assert.match(kioskSource, /numberOfLines=\{2\}/);
  assert.match(kioskSource, /const registrationMessage = String\(props\.error \|\| props\.feedback/);
  assert.match(appSource, /was registered successfully\. No open service was available, so check-in was skipped/);
  assert.doesNotMatch(appSource, /if \(kioskMode && !selectedServiceId\) throw new Error/);
});

test("cash-count success remains visible until the operator dismisses the receipt", () => {
  assert.match(kioskSource, /Submitted for admin review/);
  assert.match(kioskSource, /Done — return to tablet/);
  assert.doesNotMatch(kioskSource, /setTimeout\(onDone, 1200\)/);
});

test("door kiosk keeps cash count as an allowed parent mode", () => {
  assert.match(appSource, /kioskMode && kioskDeviceMode === "DOOR"\) allowedModes\.push\("cashCount"\)/);
  assert.match(kioskSource, /goToMode\("cashCount"\)/);
});

test("visitor registration awaits submission and exposes the result", () => {
  assert.match(appSource, /onRegister=\{onRegisterDeskMember\}/);
  assert.match(kioskSource, /const result = await onRegister\?\.\(\)/);
  assert.match(kioskSource, /Sending registration…/);
  assert.match(kioskSource, /Registration saved\./);
});

test("visitor registration keeps required and optional details explicit", () => {
  assert.match(kioskSource, /Date of birth \*/);
  assert.match(kioskSource, /Email · optional/);
  assert.match(kioskSource, /Address · optional/);
  assert.match(kioskSource, /Came with · optional/);
  assert.match(kioskSource, /Add name and birthday to continue/);
  assert.doesNotMatch(kioskSource, /\+ More details|Hide more details/);
  assert.match(appSource, /if \(!normalizedDateOfBirth\) throw new Error\("Date of birth is required \(DD-MM-YYYY\)\."\)/);
});

test("door kiosk records usher check-ins without a tap selector", () => {
  assert.match(kioskSource, />Usher<\/Text>/);
  assert.doesNotMatch(kioskSource, /value: "TAP", label: "Tap"/);
  assert.match(appSource, /checkInMethod: "USHER"/);
});

test("offering counter access remains managed in the Admin Portal", () => {
  assert.match(kioskSource, /Access and PINs are managed in the Admin Portal/);
  assert.match(kioskSource, /Approved counter · tap to select/);
  assert.doesNotMatch(kioskSource, /setChurchLifeCashCounterPin|Set personal counter PIN|Confirm 4-digit PIN|includeUnconfigured/);
});

test("offering verification uses an on-screen keypad for approved counters", () => {
  assert.match(kioskSource, /function PinPad/);
  assert.match(kioskSource, /Enter PIN using the keypad/);
  assert.match(kioskSource, /Delete last PIN digit/);
  assert.match(kioskSource, /onChange=\{pinStage === "recorder" \? setRecorderPin : setWitnessPin\}/);
});

test("kiosk device login is not followed by a second tablet-lock PIN", () => {
  assert.doesNotMatch(appSource, /KIOSK_PIN_STORAGE_PREFIX|KIOSK_IDLE_LOCK_MS|kioskPinModalVisible|Set kiosk PIN|Enter kiosk PIN/);
});

test("operational buttons navigate directly without an intermediate home screen", () => {
  assert.match(kioskSource, /const goToMode = \(mode, childrenFlow\)/);
  assert.match(kioskSource, /onPress=\{\(\) => goToMode\("register"\)\}/);
  assert.match(kioskSource, /onPress=\{\(\) => goToMode\("cashCount"\)\}/);
  assert.match(kioskSource, /onDone=\{\(\) => goToMode\("members"\)\}/);
  assert.match(kioskSource, /useState\(!String\(props\.directMode/);
  assert.match(appSource, /directMode=\{requestedDeskMode\}/);
  assert.match(appSource, /requestedMode === "cashcount" \? "cashCount"/);
  assert.doesNotMatch(appSource, /`kiosk-\$\{activeMode\}-/);
  assert.match(kioskSource, /onRegister=\{\(\) => goToMode\("register"\)\}/);
});

test("kiosk actions stay hidden behind one Menu button", () => {
  assert.match(kioskSource, />Menu \{menuOpen \? "↑" : "↓"\}<\/Text>/);
  assert.match(kioskSource, /\{quickTools \? \(/);
  assert.match(kioskSource, /Register visitor/);
  assert.match(kioskSource, /Count offering/);
  assert.match(kioskSource, /Printer/);
  assert.match(kioskSource, /Sign out/);
});

test("door and admin QR surfaces use the real service check-in link", () => {
  assert.match(kioskSource, /getAdminChurchLifeServiceCheckInLink\(selectedService\.id\)/);
  assert.match(kioskSource, /Show self check-in QR/);
  assert.match(appSource, /getAdminChurchLifeServiceCheckInLink\(selectedServiceId\)/);
  assert.match(appSource, /Generate check-in QR/);
});

test("pickup verifies guardian before the explicit release action", () => {
  assert.match(appSource, /verifyOnly: true/);
  assert.match(kioskSource, /Registered guardian/);
  assert.match(kioskSource, /Release \$\{releaseNames\}/);
});

test("pickup code boxes focus a full-size text input", () => {
  assert.match(kioskSource, /onPress=\{\(\) => inputRef\.current\?\.focus\(\)\}/);
  assert.match(kioskSource, /setTimeout\(\(\) => inputRef\.current\?\.focus\(\), 250\)/);
  assert.match(kioskSource, /showSoftInputOnFocus/);
  assert.match(kioskSource, /hiddenCodeInput: \{ position: "absolute", top: 0, left: 0, right: 0, height: 92/);
});
