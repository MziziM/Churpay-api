import fs from "node:fs";
import { browser } from "./cdp.mjs";
const TOKEN = fs.readFileSync("/private/tmp/claude-501/-Users-mzizimzwakhe-Documents-Churpay-demo/ad1a0d1f-fd69-4a55-b53c-068196a9e8b7/scratchpad/admintok.txt", "utf8").trim();
const b = await browser({ port: 9352 });
await b.size(1440, 900, 2);
await b.go("http://localhost:4010/admin/beta.html", 1500);
await b.js(`localStorage.setItem('churpay.admin.token', ${JSON.stringify(TOKEN)}); 1`);
const calm = `(()=>{const st=document.createElement('style'); st.textContent='*{transition:none!important;animation:none!important;caret-color:transparent!important} .toast,#toast,.beta-toast,#sunsetFault{display:none!important}'; document.head.appendChild(st); window.scrollTo(0,0); return 1})()`;
const boxes = `(()=>{const out=[]; document.querySelectorAll('button, a, h1, h2, h3, h4, b, strong, label, input, select, [role=tab], .chip, [data-plan-item], .rows > div, td, th').forEach(e=>{const r=e.getBoundingClientRect(); if(r.width<8||r.height<8||r.top<0||r.top>900||r.left>1440) return; const t=(e.innerText||e.value||e.placeholder||'').replace(/\\s+/g,' ').trim().slice(0,90); if(!t) return; out.push({t,own:t,x:Math.round(r.left),y:Math.round(r.top),w:Math.round(r.width),h:Math.round(r.height)});}); return out;})()`;
const BOX = {};
async function page(hash, name, after = "") {
  await b.go(`http://localhost:4010/admin/beta.html?r=${Date.now()}${hash}`, 7000);
  await b.js(calm);
  if (after) { await b.js(after); await b.sleep(2500); await b.js(calm); }
  BOX[name] = await b.js(boxes);
  await b.shot(`shots/${name}.png`); console.log("shot", name, BOX[name].length);
}
const openPlan = "new Promise(res=>{let n=0; const go=()=>{const r=document.querySelector('[data-plan-open=\"d082c0bb-bc5d-4bc5-a306-2dfc74c0e4a0\"]'); if(r){r.click(); res('opened');} else if(++n<40) setTimeout(go,250); else res('none');}; go();})";
await page("#home", "portal-home");
await page("#giving/transactions", "portal-transactions");
await page("#giving/payouts", "portal-payouts");
await page("#giving", "portal-cash", "(()=>{const t=[...document.querySelectorAll('[role=tab], .panel.active button')].find(x=>/^Cash giving/.test(x.textContent.trim())); if(t) t.click(); return 1})()");
await page("#life/planning", "portal-planlist");
await page("#life/planning", "portal-plan", openPlan);
await page("#life/planning", "portal-plan-add", openPlan + ".then(()=>new Promise(r=>setTimeout(()=>{const a=document.querySelector('[data-plan-add]'); if(a) a.click(); r(1);},1800)))");
await page("#people", "portal-people");
const all = JSON.parse(fs.readFileSync("shots/boxes.json", "utf8")); Object.assign(all, BOX); fs.writeFileSync("shots/boxes.json", JSON.stringify(all));
fs.writeFileSync("shots/boxes.js", "window.BOXES=" + JSON.stringify(all) + ";");
await b.close();
