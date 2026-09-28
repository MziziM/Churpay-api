import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// The app translates its words (t()/tk() from src/lib/i18n). Read it with the wrappers peeled off, so these checks
// still pin the English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const IOS_APP = new URL("../../App.js", import.meta.url);

test("iOS profile photos use the system picker without broad library permission", async () => {
  const app = await readFile(IOS_APP, "utf8");

  assert.match(app, /if \(Platform\.OS !== "ios" && requestExpoMediaLibraryPermissionsAsync\)/);
  assert.match(app, /base64: true/);
  assert.match(app, /preferredAssetRepresentationMode: EXPO_IMAGE_PICKER_COMPATIBLE_REPRESENTATION/);
});

test("member profile photo selection persists immediately", async () => {
  const app = untranslated(await readFile(IOS_APP, "utf8"));

  assert.match(app, /const res = await updateProfile\(\{ profilePhotoDataUrl: nextValue \}\)/);
  assert.match(app, /setProfileNotice\("Profile photo updated\."\)/);
  assert.match(app, /const res = await updateProfile\(\{ profilePhotoDataUrl: null \}\)/);
});
