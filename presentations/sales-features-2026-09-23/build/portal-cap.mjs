// portal-cap.mjs: capture the live local Demo Church portal pages used by the tour (needs api-plans on :4016).
// arg: JSON [[name, tab, sectionLabel|null], ...]; "list" prints each tab's section labels.
import {open} from './cdp.mjs';
const base='http://localhost:4016/admin/beta.html';
const b=await open(); await b.go(base,1440,935,2);
await b.ev(`localStorage.setItem('churpay.admin.token',${JSON.stringify(process.env.TOK)});1`);
await b.go(base,1440,935,2); await new Promise(r=>setTimeout(r,6000));
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
if(process.argv[2]==='list'){
  console.log(await b.ev(`[...document.querySelectorAll('#nav button[data-tab]')].map(n=>n.dataset.tab+': '+[...document.querySelectorAll('.panel[data-panel="'+n.dataset.tab+'"] .section-tabs button')].map(x=>(x.querySelector('.qa-label')||x).textContent.trim()).join(' | ')).join('\\n')`));
} else for(const [name,tab,sec] of JSON.parse(process.argv[2])){
  await b.ev(`(()=>{document.querySelector('#nav button[data-tab="${tab}"]').click();return 1})()`); await sleep(2500);
  if(sec) console.log(name, await b.ev(`(()=>{const x=[...document.querySelectorAll('.panel[data-panel="${tab}"] .section-tabs button')].find(x=>(x.querySelector('.qa-label')||x).textContent.trim().replace(/\\d+$/,'').trim().toLowerCase()===${JSON.stringify(sec.toLowerCase())});if(x){x.click();return 'ok'}return 'MISSING'})()`));
  await sleep(5000); await b.ev('scrollTo(0,0);document.querySelectorAll("main,.main,.content").forEach(e=>e.scrollTop=0);1');
  await b.shot('shots/'+name+'.png',{x:0,y:0,width:1440,height:935}); console.log(name, await b.ev('location.hash'));
}
b.close();
