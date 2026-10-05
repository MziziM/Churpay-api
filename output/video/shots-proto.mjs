import { browser } from "./cdp.mjs";
const b = await browser();
const M = "file:///Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/mockups/";
import fs from "node:fs";
const ICONS = fs.readFileSync(new URL("./tabler-fixed.css", import.meta.url), "utf8");
const rename = `(()=>{const st=document.createElement('style'); st.textContent=${JSON.stringify(ICONS)}; document.head.appendChild(st);const w=document.createTreeWalker(document.body,NodeFilter.SHOW_TEXT);let n;while((n=w.nextNode())){if(/Grace Family Church/.test(n.nodeValue))n.nodeValue=n.nodeValue.replace(/Grace Family Church/g,'Demo Church'); if(/PayShap/.test(n.nodeValue))n.nodeValue=n.nodeValue.replace(/PayShap/g,'Card');}document.querySelectorAll('*').forEach(e=>{e.style&&(e.style.transition='none');});return 1})()`;
await b.size(1600, 1100, 2);
// member app
await b.go(M + "member-prototype.locked.html", 2500); await b.js(rename); await b.js(`document.fonts.load('16px tabler-cdn').then(()=>1)`); await b.sleep(1500);
const BOXES = {};
const boxJs = (sel) => `(()=>{const root=[...document.querySelectorAll(${JSON.stringify(sel)})].find(x=>x.getBoundingClientRect().width>0); const R=root.getBoundingClientRect(); const out=[]; root.querySelectorAll("*").forEach(e=>{const r=e.getBoundingClientRect(); if(r.width<8||r.height<8||r.width>R.width*0.98) return; const own=[...e.childNodes].filter(n=>n.nodeType===3).map(n=>n.nodeValue).join(" ").replace(/\\s+/g," ").trim(); const all=(e.innerText||"").replace(/\\s+/g," ").trim(); if(!all||all.length>60) return; out.push({t:all,own,x:Math.round(r.left-R.left),y:Math.round(r.top-R.top),w:Math.round(r.width),h:Math.round(r.height)});}); return out;})()`;
for (const id of ["s-signin", "s-register1", "s-register2", "s-register3", "s-verify", "s-join", "s-fund_sheet", "s-pending", "s-give", "s-give_many", "s-confirm", "s-success", "s-transactions", "s-recurring", "s-scan", "s-life", "s-projects", "s-notif", "s-checkin_family", "s-checkin_done", "s-apologies", "s-apologies_done", "s-guest_give", "s-guest_details", "s-guest_success", "s-profile"]) {
  await b.js(`document.querySelectorAll('.screen').forEach(s=>s.removeAttribute('data-on')); document.getElementById(${JSON.stringify(id)}).setAttribute('data-on',''); window.scrollTo(0,0); 1`);
  await b.sleep(400);
  // make the design match the real app (founder 2026-10-05: "it shows bring guest but i dont see it in my app"):
  // no "Bring a guest" at check-in; recurring plans can only be stopped (no pause, edit or resume)
  await b.js(`(()=>{ document.querySelectorAll('*').forEach(e=>{ if(e.children.length===0){ const t=(e.textContent||'').trim(); if(t==='Pause') e.textContent='Stop'; if(t==='Edit'||t==='Resume'){ (e.closest('button')||e).style.display='none'; } } });
    const g=[...document.querySelectorAll('*')].find(e=>e.children.length===0 && (e.textContent||'').trim()==='Bring a guest'); if(g){ let row=g; while(row.parentElement && !(row.parentElement.classList.contains('screen')) && !((row.textContent||'').includes('Name only') && (row.textContent||'').length < 80 && row.parentElement && (row.parentElement.textContent||'').length > 120)) row=row.parentElement; if(!row.classList.contains('screen')) row.style.display='none'; }
    return 1})()`);
  BOXES[id.slice(2)] = await b.js(boxJs(".phone"));
  const pr = await b.js(`(()=>{const e=[...document.querySelectorAll(".phone")].find(x=>x.getBoundingClientRect().width>0); if(!e) return null; const r=e.getBoundingClientRect(); return {x:r.left+scrollX,y:r.top+scrollY,width:r.width,height:r.height};})()`); console.log(id, JSON.stringify(pr)); await b.shot(`shots/member-${id.slice(2)}.png`, pr);
}
// kiosk
await b.go(M + "kiosk-sunset.locked.html", 2500); await b.js(rename); await b.js(`document.fonts.load('16px tabler-cdn').then(()=>1)`); await b.sleep(1500);
for (const f of ["idle", "door", "doorok", "kids", "kidsdone", "pickup", "visitor", "visitorok", "cashcount", "cashok"]) {
  await b.js(`document.querySelector('#sw button[data-f="${f}"]').click(); 1`); await b.sleep(500);
  BOXES["kiosk-" + f] = await b.js(boxJs(".frame.on"));
  const kr = await b.rect(".frame.on"); console.log(f, JSON.stringify(kr)); await b.shot(`shots/kiosk-${f}.png`, kr);
}
// pastor app
await b.go(M + "pastor-sunset.html", 2500); await b.js(rename); await b.js(`document.fonts.load('16px tabler-cdn').then(()=>1)`); await b.sleep(1500);
const names = ["home", "services", "care", "comms", "finance", "more"];
for (let i = 0; i < 6; i++) {
  const r = await b.js(`(()=>{const e=document.querySelectorAll('.phone')[${i}]; const r=e.getBoundingClientRect(); return {x:r.left+scrollX,y:r.top+scrollY,width:r.width,height:r.height};})()`);
  await b.shot(`shots/pastor-${names[i]}.png`, r);
}
fs.writeFileSync("shots/boxes.json", JSON.stringify(BOXES));
await b.close();
