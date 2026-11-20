import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { spawn } from "node:child_process";
import { readFile } from "node:fs/promises";

// 2026-09-23: 65 smoke records had to be removed from The Great Commission Church of Christ. Smoke runs now only start
// when their church tokens belong to the demo church.
const guard = new URL("../scripts/lib/smoke-demo-guard.mjs", import.meta.url).pathname;

async function withChurchApi(church, fn) {
  const server = http.createServer((req, res) => {
    if (req.url === "/api/auth/church/me" && church) {
      res.writeHead(200, { "content-type": "application/json" });
      return res.end(JSON.stringify({ church, organization: church }));
    }
    res.writeHead(404, { "content-type": "application/json" });
    return res.end("{}");
  });
  await new Promise((resolve) => server.listen(0, "::1", resolve));
  try {
    return await fn(`http://[::1]:${server.address().port}`);
  } finally {
    server.close();
  }
}

// async: the fake API lives in this process, so a blocking spawn would never get its answer
const runGuard = (env) =>
  new Promise((resolve) => {
    const child = spawn(process.execPath, [guard], {
      env: { PATH: process.env.PATH, ADMIN_TOKEN_FILE: "/nonexistent", MEMBER_TOKEN_FILE: "/nonexistent", ...env },
    });
    let stderr = "";
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("close", (status) => resolve({ status, stderr }));
  });

test("a real church's token is refused, with the church named", async () => {
  await withChurchApi({ name: "The Great Commission Church of Christ", joinCode: "TGCCOC-00001", isDemo: false }, async (base) => {
    const run = await runGuard({ BASE_URL: base, ADMIN_TOKEN: "t" });
    assert.equal(run.status, 2);
    assert.match(run.stderr, /The Great Commission Church of Christ \(TGCCOC-00001\), which is not the demo church/);
  });
});

test("the demo church's token runs, and so does an explicit override", async () => {
  await withChurchApi({ name: "Demo Church", joinCode: "DEMO01", isDemo: true }, async (base) => {
    assert.equal((await runGuard({ BASE_URL: base, ADMIN_TOKEN: "t", MEMBER_TOKEN: "m" })).status, 0);
  });
  await withChurchApi({ name: "Real", isDemo: false }, async (base) => {
    assert.equal((await runGuard({ BASE_URL: base, ADMIN_TOKEN: "t", SMOKE_ALLOW_REAL_CHURCH: "1" })).status, 0);
  });
});

test("an API that does not say isDemo is treated as not the demo church", async () => {
  await withChurchApi({ name: "Old API church" }, async (base) => {
    assert.equal((await runGuard({ BASE_URL: base, ADMIN_TOKEN: "t" })).status, 2);
  });
});

test("every smoke entry point goes through the guard, and none defaults to Great Commission", async () => {
  const pkg = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"));
  const smoke = Object.entries(pkg.scripts).filter(([name, cmd]) => name.startsWith("smoke:") && /scripts\/smoke-[^ ]+\.mjs/.test(cmd));
  assert.ok(smoke.length > 40);
  for (const [name, cmd] of smoke) assert.match(cmd, /^node --import \.\/scripts\/lib\/smoke-demo-guard\.mjs scripts\/smoke-/, name);
  for (const sh of ["smoke-prod.sh", "smoke-whatsapp-admin.sh", "smoke-ticket-e2e.sh"]) {
    assert.match(await readFile(new URL(`../scripts/${sh}`, import.meta.url), "utf8"), /lib\/smoke-demo-guard\.mjs" \|\| fail/, sh);
  }
  for (const pub of ["smoke-public-read.mjs", "smoke-public-giving-guards-read.mjs", "smoke-public-directory-guards-read.mjs"]) {
    const src = await readFile(new URL(`../scripts/${pub}`, import.meta.url), "utf8");
    assert.doesNotMatch(src, /TGCCOC/, pub);
    assert.match(src, /await demoJoinCodeFromToken\(\)/, pub);
  }
  const auth = await readFile(new URL("../src/routes.auth.js", import.meta.url), "utf8");
  assert.match(auth, /const organization = \{ \.\.\.payload\.church, isDemo: await isDemoChurch\(member\.church_id\), look \};/);
});

test("the demo runner signs in its own smoke member, files no real church application, and never prints a password", async () => {
  const runner = await readFile(new URL("../scripts/smoke-demo-all.sh", import.meta.url), "utf8");
  assert.match(runner, /node scripts\/create-demo-accounts\.mjs --smoke-member-token "\$MEMBER_FILE"/);
  assert.match(runner, /ONBOARDING_ENABLED=0/); // smoke:prod's onboarding would file a church application in the owner portal
  assert.match(runner, /skipped\+=\("\$name \(needs an owner token: SUPER_TOKEN\)"\)/);
  assert.match(runner, /trap 'rm -f "\$TOKEN_FILE" "\$MEMBER_FILE"' EXIT/);
  const accounts = await readFile(new URL("../scripts/create-demo-accounts.mjs", import.meta.url), "utf8");
  // only the smoke helper: memberOnly (--member, 4d7b2014) prints a rep's fresh password on purpose
  const smokeStart = accounts.indexOf("async function smokeMemberToken");
  const smoke = accounts.slice(smokeStart, accounts.indexOf("\nasync function ", smokeStart + 1));
  assert.match(smoke, /if \(!found\.is_demo\) throw/);
  assert.match(smoke, /fs\.writeFileSync\(file, body\.token, \{ mode: 0o600 \}\)/);
  assert.doesNotMatch(smoke, /console\.log\([^)]*password/);
});

test("the smoke tests expect today's product: statement title, export columns, service times", async () => {
  const read = (f) => readFile(new URL(`../scripts/${f}`, import.meta.url), "utf8");
  for (const f of ["smoke-finance-read.mjs", "smoke-receipts-statements-read.mjs"]) {
    const src = await read(f);
    assert.doesNotMatch(src, /Churpay Statement|donationAmount,feeAmount/, f);
    assert.match(src, /<title>Statement · /, f);
  }
  assert.match(await read("smoke-receipts-statements-read.mjs"), /ADVANCED_FINANCE_TIER_REQUIRED/);
  assert.match(await read("smoke-prod.sh"), /serviceSchedule:\[\{dayOfWeek:0,startTime:"09:00"/);
  assert.match(await read("smoke-public-onboarding-guards-read.mjs"), /serviceSchedule: \[\{ dayOfWeek: 0, startTime: "09:00"/);
});

test("second demo run: logo is optional, the demo church takes no gifts, and a failed code email is not a 500", async () => {
  const read = (f) => readFile(new URL(`../${f}`, import.meta.url), "utf8");
  // the sign-up form calls the logo optional, so the guard test no longer posts a logo-less (= real) application
  assert.doesNotMatch(await read("scripts/smoke-public-onboarding-guards-read.mjs"), /name: "onboarding church logo required"/);
  const prod = await read("scripts/smoke-prod.sh");
  assert.match(prod, /GIVE_CHURCH_IS_DEMO="\$\(json_get '\.church\.isDemo \/\/ false'\)"/);
  assert.match(prod, /if \[\[ "\$\{GIVE_CHURCH_IS_DEMO\}" == "true" && "\$\(json_get '\.code \/\/ empty'\)" == "PAYSTACK_NOT_CONNECTED" \]\]; then\n    # the demo church[^\n]*\n    assert_code "503"/);
  const routes = await read("src/routes.public.js");
  // 2026-11-20: the code email is only sent when the email was not confirmed in the form (the owner adding a church);
  // it is still inside a try, so a failed send is never a 500
  assert.match(routes, /let emailDeliveryFailed = false;[\s\S]{0,1200}\} else \{\n      try \{\n        emailDelivery = await sendChurchOnboardingVerificationEmail\(/);
  assert.match(routes, /delivered: !emailDeliveryFailed,/);
  const site = await readFile(new URL("../../churpay-site/src/components/Onboarding.astro", import.meta.url), "utf8");
  assert.match(site, /const undelivered = json\?\.meta\?\.verification\?\.delivered === false;/);
});
