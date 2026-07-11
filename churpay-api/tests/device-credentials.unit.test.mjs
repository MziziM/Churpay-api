import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

import {
  isPotentialDeviceUsername,
  normalizeDevicePin,
  normalizeDeviceUsername,
} from "../src/device-credentials.js";

test("device usernames are normalized and constrained", () => {
  assert.equal(normalizeDeviceUsername("  Kids.Desk-1  "), "kids.desk-1");
  assert.equal(normalizeDeviceUsername("kiosk_main"), "kiosk_main");
  assert.equal(normalizeDeviceUsername("12desk"), null);
  assert.equal(normalizeDeviceUsername("ab"), null);
  assert.equal(normalizeDeviceUsername("kids desk"), null);
  assert.equal(isPotentialDeviceUsername("children"), true);
  assert.equal(isPotentialDeviceUsername("0712345678"), false);
});

test("device PINs contain four to six digits", () => {
  assert.equal(normalizeDevicePin(" 1234 "), "1234");
  assert.equal(normalizeDevicePin("654321"), "654321");
  assert.equal(normalizeDevicePin("123"), null);
  assert.equal(normalizeDevicePin("1234567"), null);
  assert.equal(normalizeDevicePin("12a4"), null);
});

test("church settings and shared sign-in expose username and PIN access", async () => {
  const [adminHtml, mobileApp] = await Promise.all([
    readFile(new URL("../public/admin/index.html", import.meta.url), "utf8"),
    readFile(new URL("../../App.js", import.meta.url), "utf8"),
  ]);

  assert.match(adminHtml, /id="deviceAccountUsernameInput"/);
  assert.match(adminHtml, /id="deviceAccountPinInput"/);
  assert.match(adminHtml, /Kiosk &amp; children access/);
  assert.match(mobileApp, /label="Email, phone or username"/);
  assert.match(mobileApp, /label="Password or PIN"/);
});
