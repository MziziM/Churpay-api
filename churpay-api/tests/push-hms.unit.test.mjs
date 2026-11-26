// Huawei Push Kit for phones without Google services (2026-11-06). Huawei's servers are faked here.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { isHmsPushToken, isRawHmsToken, sendHmsPushMessages, _resetHmsTokenCacheForTests } from "../src/push-hms.js";

const T1 = "HMS:" + "a".repeat(60), T2 = "HMS:" + "b".repeat(60), EXPO = "ExponentPushToken[abc123]";

function fakeHuawei(answer) {
  const calls = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url: String(url), body: init.body });
    if (String(url).includes("oauth-login")) return new Response(JSON.stringify({ access_token: "at", expires_in: 3600 }), { status: 200 });
    return new Response(JSON.stringify(answer), { status: 200 });
  };
  return { calls, fetchImpl };
}

test("tokens: stored Huawei tokens are told apart from Expo ones", () => {
  assert.ok(isHmsPushToken(T1));
  assert.ok(!isHmsPushToken(EXPO));
  assert.ok(isRawHmsToken("0861234567890123ABCDEF_abcdef-1234567890ABCDEFGH"));
  assert.ok(!isRawHmsToken("short"));
  assert.ok(!isRawHmsToken("has spaces in it which are not allowed at all ok"));
});

test("off until the AppGallery keys are set", async () => {
  delete process.env.HMS_APP_ID; delete process.env.HMS_APP_SECRET;
  const { calls, fetchImpl } = fakeHuawei({ code: "80000000" });
  const r = await sendHmsPushMessages({ tokens: [T1], title: "Hi", body: "B" }, { fetchImpl });
  assert.equal(r.reason, "HMS_NOT_CONFIGURED"); assert.equal(r.sent, 0); assert.equal(calls.length, 0);
});

test("sends title, body and data; counts partial refusals and invalid phones", async () => {
  process.env.HMS_APP_ID = "123456"; process.env.HMS_APP_SECRET = "secret";
  _resetHmsTokenCacheForTests();
  let f = fakeHuawei({ code: "80000000", msg: "Success" });
  let r = await sendHmsPushMessages({ tokens: [T1, T2, EXPO], title: "Giving confirmed", body: "R 500,00 to Tithe", data: { type: "GIVING_CONFIRMED" } }, { fetchImpl: f.fetchImpl });
  assert.equal(r.sent, 2); assert.equal(r.failed, 0);
  const sent = JSON.parse(f.calls.find((c) => c.url.includes("push-api")).body);
  assert.match(f.calls[1].url, /\/v1\/123456\/messages:send$/);
  assert.deepEqual(sent.message.token, ["a".repeat(60), "b".repeat(60)], "raw tokens, Expo left out");
  assert.equal(sent.message.notification.title, "Giving confirmed");
  assert.equal(JSON.parse(sent.message.data).type, "GIVING_CONFIRMED");

  f = fakeHuawei({ code: "80100000", msg: JSON.stringify({ success: 1, failure: 1, illegal_tokens: ["b".repeat(60)] }) });
  r = await sendHmsPushMessages({ tokens: [T1, T2], title: "t", body: "b" }, { fetchImpl: f.fetchImpl });
  assert.equal(r.sent, 1); assert.equal(r.failed, 1); assert.deepEqual(r.invalidTokens, [T2]);

  f = fakeHuawei({ code: "80300007", msg: "All the tokens are invalid" });
  r = await sendHmsPushMessages({ tokens: [T1], title: "t", body: "b" }, { fetchImpl: f.fetchImpl });
  assert.deepEqual(r.invalidTokens, [T1]); assert.equal(r.retryable, false);

  f = fakeHuawei({ code: "81000001", msg: "Internal error" });
  r = await sendHmsPushMessages({ tokens: [T1], title: "t", body: "b" }, { fetchImpl: f.fetchImpl });
  assert.equal(r.failed, 1); assert.equal(r.reason, "HMS_81000001");
  delete process.env.HMS_APP_ID; delete process.env.HMS_APP_SECRET;
});

test("register takes a Huawei token; every send reaches Huawei phones too", () => {
  const routes = fs.readFileSync(new URL("../src/routes.notifications.js", import.meta.url), "utf8");
  assert.match(routes, /if \(hms\) token = `\$\{HMS_PREFIX\}\$\{token\}`;/);
  const n = fs.readFileSync(new URL("../src/notifications.js", import.meta.url), "utf8");
  assert.match(n, /export async function sendPushForNotification\(notification\) \{\n  const expo = await sendExpoPushForNotification\(notification\);/);
});

test("project credentials send through the project address", async () => {
  process.env.HMS_APP_ID = "6917621110108510816"; process.env.HMS_APP_SECRET = "secret"; process.env.HMS_CLIENT_ID = "2078013957859221952"; process.env.HMS_PROJECT_ID = "101653523865598266";
  _resetHmsTokenCacheForTests();
  const f = fakeHuawei({ code: "80000000" });
  await sendHmsPushMessages({ tokens: [T1], title: "t", body: "b" }, { fetchImpl: f.fetchImpl });
  assert.match(f.calls[0].body.toString(), /client_id=2078013957859221952/, "signs in with the Client ID");
  assert.match(f.calls[1].url, /\/v2\/101653523865598266\/messages:send$/);
  for (const k of ["HMS_APP_ID", "HMS_APP_SECRET", "HMS_CLIENT_ID", "HMS_PROJECT_ID"]) delete process.env[k];
});

// Founder 2026-11-26: "push notification should show also the images, android, iphone and hauwei".
test("a poster goes to Huawei phones as the notification's picture, https only", async () => {
  process.env.HMS_APP_ID = "123456"; process.env.HMS_APP_SECRET = "secret";
  _resetHmsTokenCacheForTests();
  const f = fakeHuawei({ code: "80000000", msg: "Success" });
  const r = await sendHmsPushMessages({ tokens: [T1], title: "Sunday service is tomorrow", body: "Are you coming?", image: "https://api.churpay.com/api/public/church-life/services/x/poster?v=1" }, { fetchImpl: f.fetchImpl });
  assert.equal(r.sent, 1);
  const sends = f.calls.filter((c) => c.url.includes("push-api"));
  assert.equal(sends.length, 1);
  assert.equal(JSON.parse(sends[0].body).message.android.notification.image, "https://api.churpay.com/api/public/church-life/services/x/poster?v=1");
  // anything that is not a plain https address is left off
  const g = fakeHuawei({ code: "80000000" });
  await sendHmsPushMessages({ tokens: [T1], title: "T", body: "B", image: "http://x/a.jpg" }, { fetchImpl: g.fetchImpl });
  assert.equal("image" in JSON.parse(g.calls.find((c) => c.url.includes("push-api")).body).message.android.notification, false);
});

test("if Huawei refuses the message with the picture, the words still arrive without it", async () => {
  process.env.HMS_APP_ID = "123456"; process.env.HMS_APP_SECRET = "secret";
  _resetHmsTokenCacheForTests();
  const calls = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url: String(url), body: init.body });
    if (String(url).includes("oauth-login")) return new Response(JSON.stringify({ access_token: "at", expires_in: 3600 }), { status: 200 });
    const hasPicture = "image" in JSON.parse(init.body).message.android.notification;
    return new Response(JSON.stringify(hasPicture ? { code: "80100003", msg: "Incorrect message structure" } : { code: "80000000" }), { status: hasPicture ? 400 : 200 });
  };
  const r = await sendHmsPushMessages({ tokens: [T1], title: "T", body: "B", image: "https://x.example/p.jpg" }, { fetchImpl });
  assert.equal(r.sent, 1); assert.equal(r.failed, 0);
  assert.equal(calls.filter((c) => c.url.includes("push-api")).length, 2);
});

test("the server hands the picture to Huawei and asks an iPhone to fetch it", () => {
  const notif = fs.readFileSync(new URL("../src/notifications.js", import.meta.url), "utf8");
  assert.match(notif, /sendHmsPushMessages\(\{ tokens, title: notification\.title, body: notification\.body, data, image: pushImageUrl\(data\.imageUrl\) \}\)/);
  assert.match(notif, /if \(row\.platform !== "android"\) message\.mutableContent = true;/);
});
