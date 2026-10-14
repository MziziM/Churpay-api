// Screens for the week of 12 Oct 2026 social posts: the online check-in page (local test server, Demo Church, Google
// Meet link) and two website sections (local preview of churpay-site).
import { browser } from "./cdp.mjs";
const b = await browser({ port: 9341 });
const svc = "e32e0cda-0b93-4d1d-9932-32e4abcc0009";
await b.size(392, 868, 2);
await b.go(`http://localhost:4010/stream-checkin.html?serviceId=${svc}`, 2500);
await b.js("document.fonts.ready");
await b.shot("shots/web-online-checkin.png");
await b.js(`(async()=>{document.getElementById('fullName').value='Kagiso';document.getElementById('phone').value='082 555 0199';document.getElementById('viewerLocation').value='Durban';document.getElementById('send').click();await new Promise(r=>setTimeout(r,1500));scrollTo(0,0);return document.getElementById('doneTitle').textContent})()`);
await b.sleep(400);
await b.shot("shots/web-online-done.png");
await b.size(1440, 900, 2);
await b.go("http://localhost:4325/", 2500);
await b.js("document.fonts.ready.then(()=>{document.querySelectorAll('[class*=cookie],[id*=cookie],[class*=consent]').forEach(e=>e.remove());})");
let r = await b.rect("#compare");
await b.shot("shots/site-compare.png", { x: 0, y: r.y, width: 1440, height: Math.ceil(r.height) });
await b.go("http://localhost:4325/security", 2500);
await b.js("document.fonts.ready.then(()=>{document.querySelectorAll('[class*=cookie],[id*=cookie],[class*=consent]').forEach(e=>e.remove());})");
r = await b.rect("#members-data");
await b.shot("shots/site-members.png", { x: 0, y: r.y, width: 1440, height: Math.ceil(r.height) });
console.log("ok", r.height);
await b.close();
