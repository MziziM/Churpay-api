import fsS from 'fs';
import {open} from './cdp.mjs';
const [url,w,out,scale='1']=process.argv.slice(2);
const b=await open();await b.go(url,+w,900,+scale);
await b.ev(`(async()=>{const l=document.createElement('link');l.rel='stylesheet';l.href='file:///Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/vendor/tabler-icons/tabler-icons.min.css';document.head.appendChild(l);const st=document.createElement('style');st.textContent='@font-face{font-family:tablerfull;src:url(file:///Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/vendor/tabler-icons/fonts/tabler-icons.woff2)} .ti,[class^=ti-],[class*=" ti-"]{font-family:tablerfull!important}';document.head.appendChild(st);await new Promise(r=>setTimeout(r,800));await document.fonts.ready;return 1})()`);
await b.ev(fsS.readFileSync('/private/tmp/claude-501/-Users-mzizimzwakhe-Documents-Churpay-demo/0cacd3e7-df12-44bb-bf31-6511030f5882/scratchpad/deck/sanitize.js','utf8'));
const h=await b.ev('document.documentElement.scrollHeight');
await b.shot(out,{x:0,y:0,width:+w,height:h});console.log(out,h);b.close();
