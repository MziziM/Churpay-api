// The church registration steps on churpay.com/onboarding, for the how-to video. Shows each step on screen with
// non-personal sample details; nothing is submitted (no Continue is pressed).
import fs from "node:fs";
import { browser } from "./cdp.mjs";
const b = await browser({ port: 9351 });
await b.size(1440, 900, 2);
await b.go("https://churpay.com/onboarding", 5000);
await b.js(`(()=>{const st=document.createElement('style'); st.textContent='[class*=cookie],[id*=cookie],[class*=consent],[id*=consent]{display:none!important} *{transition:none!important;animation:none!important;scroll-behavior:auto!important}'; document.head.appendChild(st);
  const f=document.querySelector('form'); const set=(n,v)=>{const el=f.elements[n]; if(el){el.value=v; el.dispatchEvent(new Event('input',{bubbles:true})); el.dispatchEvent(new Event('change',{bubbles:true}));}};
  set('churchName','Demo Church'); set('churchSizeCategory', (f.elements.churchSizeCategory.options[1]||{}).value||''); set('churchCity','Soweto'); set('churchProvince','Gauteng'); return 1})()`);
const BOX = {};
for (let n = 1; n <= 5; n++) {
  await b.js(`(()=>{const steps=[...document.querySelectorAll('fieldset.ob-step')]; steps.forEach((el,i)=>el.hidden=i!==${n - 1}); const stops=[...document.querySelectorAll('[data-stepper] > li')]; stops.forEach((el,i)=>{el.classList.toggle('on',i===${n - 1}); el.classList.toggle('done',i<${n - 1});}); const top=document.querySelector('[data-stepper]').getBoundingClientRect().top+scrollY-30; window.scrollTo(0, ${n === 1 ? "top" : "top"}); return 1})()`);
  await b.sleep(700);
  BOX["site-" + n] = await b.js(`(()=>{const out=[]; document.querySelectorAll('label, button, h2, h3, legend, .ob-choice label, input, select').forEach(e=>{const r=e.getBoundingClientRect(); if(r.width<8||r.height<8||r.top<0||r.top>900) return; const t=(e.innerText||e.value||e.placeholder||'').replace(/\\s+/g,' ').trim().slice(0,80); if(!t) return; out.push({t,own:t,x:Math.round(r.left),y:Math.round(r.top),w:Math.round(r.width),h:Math.round(r.height)});}); return out;})()`);
  await b.shot(`shots/site-onboarding-${n}.png`);
}
const all = JSON.parse(fs.readFileSync("shots/boxes.json", "utf8")); Object.assign(all, BOX); fs.writeFileSync("shots/boxes.json", JSON.stringify(all));
await b.close(); console.log("site steps captured");
