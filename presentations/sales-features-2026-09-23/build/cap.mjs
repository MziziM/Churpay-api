import fsS from 'fs';
import {open} from './cdp.mjs';
// usage: node cap.mjs url w h selector outprefix idxlist(comma or 'all') [pad]
const [url,w,h,sel,out,list,pad='0']=process.argv.slice(2);
const b=await open();await b.go(url,+w,+h,2);
await b.ev(`(async()=>{const l=document.createElement('link');l.rel='stylesheet';l.href='file:///Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/vendor/tabler-icons/tabler-icons.min.css';document.head.appendChild(l);const st=document.createElement('style');st.textContent='@font-face{font-family:tablerfull;src:url(file:///Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/vendor/tabler-icons/fonts/tabler-icons.woff2)} .ti,[class^=ti-],[class*=" ti-"]{font-family:tablerfull!important}';document.head.appendChild(st);await new Promise(r=>setTimeout(r,800));await document.fonts.ready;return 1})()`);
await b.ev(fsS.readFileSync('/private/tmp/claude-501/-Users-mzizimzwakhe-Documents-Churpay-demo/0cacd3e7-df12-44bb-bf31-6511030f5882/scratchpad/deck/sanitize.js','utf8'));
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
b.close();
