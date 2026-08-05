import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const IOS_APP = new URL("../../App.js", import.meta.url);

test("iOS profile photos use the system picker without broad library permission", async () => {
  const app = await readFile(IOS_APP, "utf8");

  assert.match(app, /if \(Platform\.OS !== "ios" && requestExpoMediaLibraryPermissionsAsync\)/);
  assert.match(app, /base64: true/);
  assert.match(app, /preferredAssetRepresentationMode: EXPO_IMAGE_PICKER_COMPATIBLE_REPRESENTATION/);
});

test("member profile photo selection persists immediately", async () => {
  const app = await readFile(IOS_APP, "utf8");

  assert.match(app, /const res = await updateProfile\(\{ profilePhotoDataUrl: nextValue \}\)/);
  assert.match(app, /setProfileNotice\("Profile photo updated\."\)/);
  assert.match(app, /const res = await updateProfile\(\{ profilePhotoDataUrl: null \}\)/);
});
