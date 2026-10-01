// cap2.mjs: like cap.mjs, but swaps the old embedded logo (471x104 PNG) for today's Canva wordmark before capturing
import fs from 'fs';
import {open} from './cdp.mjs';
const [url,w,h,sel,out,list,pad='0']=process.argv.slice(2);
const LOGO='data:image/png;base64,'+fs.readFileSync(new URL('./img/m00.png', import.meta.url)).toString('base64');
const b=await open();await b.go(url,+w,+h,2);
await b.ev(`(async()=>{const l=document.createElement('link');l.rel='stylesheet';l.href='file:///Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/vendor/tabler-icons/tabler-icons.min.css';document.head.appendChild(l);const st=document.createElement('style');st.textContent='@font-face{font-family:tablerfull;src:url(file:///Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/vendor/tabler-icons/fonts/tabler-icons.woff2)} .ti,[class^=ti-],[class*=" ti-"]{font-family:tablerfull!important}';document.head.appendChild(st);await new Promise(r=>setTimeout(r,800));await document.fonts.ready;return 1})()`);
const swapped=await b.ev(`(async()=>{let n=0;for(const im of document.images){if(!im.complete)await new Promise(r=>{im.onload=im.onerror=r});if(im.naturalWidth===471&&im.naturalHeight===104){im.src=${JSON.stringify(LOGO)};n++}}await new Promise(r=>setTimeout(r,300));return n})()`);
await b.ev(fs.readFileSync(new URL('./sanitize.js', import.meta.url),'utf8'));
const n=await b.ev(`document.querySelectorAll(${JSON.stringify(sel)}).length`);
const idx=list==='all'?[...Array(n).keys()]:list.split(',').map(Number);
for(const i of idx){
  const r=await b.ev(`(()=>{const all=[...document.querySelectorAll(${JSON.stringify(sel)})];
    all.forEach(x=>{x.classList.remove('on');x.style.display='none'});
    const e=all[${i}];e.style.display='';e.classList.add('on');if(getComputedStyle(e).display==='none')e.style.display='flex';
    let a=e.parentElement;while(a&&a!==document.body){if(getComputedStyle(a).display==='none'){a.style.display='block';[...a.parentElement.children].forEach(s=>{if(s!==a&&s.contains&&!s.contains(e)&&s.querySelector&&s.querySelector(${JSON.stringify(sel)}))s.style.display='none'})}a=a.parentElement}
    e.scrollIntoView();const q=e.getBoundingClientRect();return {x:q.x+scrollX,y:q.y+scrollY,width:q.width,height:q.height}})()`);
  await new Promise(r=>setTimeout(r,400));
  const p=+pad;await b.shot(`${out}${String(i).padStart(2,'0')}.png`,{x:r.x-p,y:r.y-p,width:r.width+2*p,height:r.height+2*p});
}
console.log(out, idx.length, 'shots,', swapped, 'logos swapped');
b.close();
