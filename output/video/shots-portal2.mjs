import fs from "node:fs";
import { browser } from "./cdp.mjs";
const TOKEN = fs.readFileSync("/private/tmp/claude-501/-Users-mzizimzwakhe-Documents-Churpay-demo/ad1a0d1f-fd69-4a55-b53c-068196a9e8b7/scratchpad/admintok.txt", "utf8").trim();
const b = await browser({ port: 9335 });
await b.size(1440, 900, 2);
await b.go("http://localhost:4010/admin/beta.html", 1500);
await b.js(`localStorage.setItem('churpay.admin.token', ${JSON.stringify(TOKEN)}); 1`);
const calm = `(()=>{const st=document.createElement('style'); st.textContent='*{transition:none!important;animation:none!important;caret-color:transparent!important} .toast,#toast,.beta-toast,#sunsetFault{display:none!important}'; document.head.appendChild(st); window.scrollTo(0,0); return 1})()`;
async function page(hash, file, before = "", after = "", wait = 7000) {
  await b.go(`http://localhost:4010/admin/beta.html?r=${Date.now()}${hash}`, wait);
  if (before) { await b.js(before); await b.sleep(3000); }
  await b.js(calm);
  if (after) { await b.js(after); await b.sleep(2500); await b.js(calm); }
  await b.shot(`shots/${file}.png`); console.log("shot", file);
}
await page("#life/planning", "portal-plan", "(()=>{const r=[...document.querySelectorAll('[data-plan-open],[data-plan-service],.plans .rows > div')].find(x=>/11/.test(x.textContent)&&/Sunday/.test(x.textContent)&&/items/.test(x.textContent)); if(r){r.click(); return r.textContent.slice(0,60);} return 'none'})()");
await page("#life/care", "portal-care");
await page("#giving/transactions", "portal-transactions");
await page("#giving/payouts", "portal-payouts");
await page("#giving/cash-giving", "portal-cash");
await b.close();
