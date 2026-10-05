import fs from "node:fs";
import { browser } from "./cdp.mjs";
const TOKEN = fs.readFileSync("/private/tmp/claude-501/-Users-mzizimzwakhe-Documents-Churpay-demo/ad1a0d1f-fd69-4a55-b53c-068196a9e8b7/scratchpad/admintok.txt", "utf8").trim();
const b = await browser({ port: 9334 });
await b.size(1440, 900, 2);
await b.go("http://localhost:4010/admin/beta.html", 1500);
await b.js(`localStorage.setItem('churpay.admin.token', ${JSON.stringify(TOKEN)}); 1`);
const calm = `(()=>{const st=document.createElement('style'); st.textContent='*{transition:none!important;animation:none!important;caret-color:transparent!important} .toast,#toast,.beta-toast,#sunsetFault{display:none!important}'; document.head.appendChild(st); window.scrollTo(0,0); return 1})()`;
const pages = (process.argv[2] || "home,giving,finance,people,life,admin").split(",");
for (const p of pages) {
  await b.go(`http://localhost:4010/admin/beta.html?r=${Date.now()}#${p}`, 7000);
  await b.js(calm); await b.sleep(800);
  await b.shot(`shots/portal-${p.replace(/\//g, "-")}.png`);
  console.log("shot", p, await b.js("document.title"));
}
await b.close();
