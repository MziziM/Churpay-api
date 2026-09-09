// Local synthetic UI fixtures. Never mounts this entry point in the production server.
import fs from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import crypto from "node:crypto";
const root = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../..",
);
const url = new URL(process.env.DATABASE_URL || "http://invalid");
if (
  process.env.ALLOW_LOCAL_READINESS !== "1" ||
  process.env.NODE_ENV !== "test" ||
  !["127.0.0.1", "localhost"].includes(url.hostname) ||
  !url.pathname.endsWith("_test")
)
  throw new Error(
    "Requires explicit local test mode and a disposable localhost *_test database.",
  );
const realFetch = globalThis.fetch;
globalThis.fetch = (input, options) => {
  const u = new URL(typeof input === "string" ? input : input.url);
  if (!["127.0.0.1", "localhost"].includes(u.hostname))
    throw new Error(
      "External provider calls are disabled in the readiness fixture server.",
    );
  return realFetch(input, options);
};
const { db } = await import("../src/db.js"),
  { signUserToken } = await import("../src/auth.js"),
  express = (await import("express")).default;
const notifications = (await import("../src/routes.notifications.js")).default,
  receipts = (await import("../src/routes.receipts.js")).default;
const auth = (await import("../src/routes.auth.js")).default,
  payments = (await import("../src/routes.payments.js")).default;
const fixturePath = path.join(root, ".readiness/local-fixture.json");
await fs.mkdir(path.dirname(fixturePath), { recursive: true });
let fixture;
try {
  fixture = JSON.parse(await fs.readFile(fixturePath, "utf8"));
} catch {}
if (
  !fixture ||
  !(await db.oneOrNone("select id from churches where id=$1", [
    fixture.churchId,
  ]))
) {
  const church = await db.one(
    "insert into churches(name,join_code,platform_fee_tier)values('Churpay Readiness Test Church',$1,'ENTERPRISE')returning id",
    ["LOCAL" + crypto.randomBytes(4).toString("hex")],
  );
  await db.none(
    "insert into church_subscriptions(church_id,plan_code,status,has_access,current_period_start,current_period_end)values($1,'CHURCH_PLUS_MONTHLY','ACTIVE',true,now(),now()+interval '30 days')",
    [church.id],
  );
  const people = {};
  for (const [role, name] of [
    ["admin", "Administrator"],
    ["pastor", "Pastor"],
    ["kids_team", "Children Team"],
    ["connect_group_leader", "Group Leader"],
    ["member", "Member"],
  ])
    people[role] = await db.one(
      "insert into members(church_id,full_name,password_hash,role,email)values($1,$2,$3,$4,$5)returning id",
      [
        church.id,
        "Test " + name,
        "!local-test-only",
        role,
        role + "-" + crypto.randomBytes(4).toString("hex") + "@example.invalid",
      ],
    );
  const service = await db.one(
    "insert into church_services(church_id,service_name,service_date,starts_at,ends_at,published)values($1,'Sunday gathering',current_date+7,(current_date+7)::timestamp+interval '8 hours',(current_date+7)::timestamp+interval '10 hours',true)returning id",
    [church.id],
  );
  for (let i = 0; i < 155; i++)
    await db.none(
      "insert into members(church_id,full_name,password_hash,role)values($1,$2,'!local-test-only','member')",
      [church.id, "Congregation Person " + String(i + 1).padStart(3, "0")],
    );
  const child = await db.one(
    "insert into church_household_children(church_id,parent_member_pk,child_name,date_of_birth)values($1,$2,'Test Child',current_date-interval '5 years')returning id",
    [church.id, people.member.id],
  );
  await db.none(
    "insert into church_groups(church_id,name,leader_member_pk,discoverable)values($1,'Welcome Group',$2,true)",
    [church.id, people.connect_group_leader.id],
  );
  fixture = {
    churchId: church.id,
    people,
    serviceId: service.id,
    childId: child.id,
  };
  await fs.writeFile(fixturePath, JSON.stringify(fixture, null, 2));
}
// Extend saved disposable fixtures so browser rehearsals can review a schedule
// and exercise independent approval without changing any real account role.
if (!fixture.people.reviewer) {
  fixture.people.reviewer = await db.one(
    "insert into members(church_id,full_name,password_hash,role,email)values($1,'Test Independent Reviewer','!local-test-only','admin',$2)returning id",
    [
      fixture.churchId,
      "reviewer-" + crypto.randomBytes(4).toString("hex") + "@example.invalid",
    ],
  );
}
if (!fixture.scheduleId) {
  const ministry = await db.one(
    "insert into church_ministries(church_id,name,code)values($1,'Local Welcome Team','LOCAL_WELCOME')returning id",
    [fixture.churchId],
  );
  const schedule = await db.one(
    "insert into ministry_schedules(church_id,ministry_id,service_id,schedule_date,title,status,created_by)values($1,$2,$3,current_date+7,'Local Sunday volunteers','PUBLISHED',$4)returning id",
    [fixture.churchId, ministry.id, fixture.serviceId, fixture.people.admin.id],
  );
  fixture.scheduleId = schedule.id;
  await db.none(
    "insert into ministry_schedule_assignments(church_id,schedule_id,member_pk,status)values($1,$2,$3,'ASSIGNED')",
    [fixture.churchId, schedule.id, fixture.people.member.id],
  );
}
if (!fixture.people.waitlistMember) {
  fixture.people.waitlistMember = await db.one(
    "insert into members(church_id,full_name,password_hash,role)values($1,'Synthetic Waiting Member','!local-test-only','member')returning id",
    [fixture.churchId],
  );
}
if (!fixture.householdEventId) {
  const event = await db.one(
    "insert into church_events(church_id,title,starts_at,ends_at,status,capacity,seating_mode,seating_rows,seating_seats_per_row,seating_auto_assign)values($1,'Local household open day',now()+interval '7 days',now()+interval '7 days 3 hours','PUBLISHED',2,'ASSIGNED',1,2,true)returning id",
    [fixture.churchId],
  );
  fixture.householdEventId = event.id;
}
if (!fixture.refundRequestId) {
  const refundEvent = await db.one(
    "insert into church_events(church_id,title,starts_at,status,is_ticketed,price)values($1,'Local synthetic refund event',now()+interval '8 days','PUBLISHED',true,25)returning id",
    [fixture.churchId],
  );
  const intent = await db.one(
    "insert into payment_intents(church_id,amount,amount_gross,status,source,provider,m_payment_id,notes,metadata)values($1,25,25,'PAID','EVENT_TICKET','paystack',$2,'Synthetic local refund display fixture',$3::jsonb)returning id",
    [
      fixture.churchId,
      "local-synthetic-" + crypto.randomUUID(),
      JSON.stringify({
        eventId: refundEvent.id,
        memberPk: fixture.people.member.id,
        synthetic: true,
      }),
    ],
  );
  const refund = await db.one(
    "insert into church_event_refund_requests(church_id,event_id,member_pk,payment_intent_id,amount,status,failure_reason)values($1,$2,$3,$4,25,'NEEDS_REVIEW','Synthetic display fixture: no provider transaction was performed.')returning id",
    [fixture.churchId, refundEvent.id, fixture.people.member.id, intent.id],
  );
  fixture.refundRequestId = refund.id;
}
await fs.writeFile(fixturePath, JSON.stringify(fixture, null, 2));
const app = express();
app.use(express.json({ limit: "25mb" }));
app.get("/__readiness", async (req, res) => {
  const role = String(req.query.role || "");
  const classic = req.query.portal === "classic";
  if (fixture.people[role]) {
    const token = await signUserToken({ id: fixture.people[role].id });
    return res
      .type("html")
      .send(
        `<!doctype html><title>Local readiness fixture</title><script>${["member", "waitlistMember"].includes(role) ? "sessionStorage.setItem('churpay.member.web.session'," + JSON.stringify(token) + ");location.replace('/member/');" : "localStorage.setItem('churpay.admin.lastActivityAt',String(Date.now()));localStorage.setItem('churpay.admin.token'," + JSON.stringify(token) + ");location.replace('" + (classic ? "/admin/" : "/admin/beta.html") + "');"}</script>`,
      );
  }
  res.type("html").send(
    "<!doctype html><title>Local readiness fixtures</title><h1>Churpay local test church</h1><p>Synthetic records. External provider calls are disabled.</p>" +
      Object.keys(fixture.people)
        .map(
          (role) =>
            `<p><a href="/__readiness?role=${role}">Open as ${role}</a> · <a href="/__readiness?role=${role}&portal=classic">Classic as ${role}</a></p>`,
        )
        .join(""),
  );
});
app.use("/api/auth", auth);
app.use("/api", notifications);
app.use("/api", receipts);
app.use("/api", payments);
app.use(express.static(path.join(root, "churpay-api/public")));
app.get(
  [
    "/admin/home",
    "/admin/finance",
    "/admin/finance/:view",
    "/admin/people",
    "/admin/church-life",
    "/admin/comms",
    "/admin/setup",
    "/admin/forms",
    "/admin/payroll",
    "/admin/projects",
    "/admin/jobs",
  ],
  (_req, res) =>
    res.sendFile(path.join(root, "churpay-api/public/admin/index.html")),
);
const port = Number(process.env.READINESS_PORT || 8767);
const server = app.listen(port, "127.0.0.1", () =>
  console.log(`Local fixture UI: http://127.0.0.1:${port}/__readiness`),
);
async function stop() {
  await new Promise((resolve) => server.close(resolve));
  await db.close();
  process.exit(0);
}
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
