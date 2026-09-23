import { createRequire } from 'module';
const require = createRequire('/Users/mzizimzwakhe/Documents/Churpay-demo/node_modules/');
const WebSocket = require('ws');
import { spawn } from 'child_process';
import fs from 'fs';
const CHROME='/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
export async function open(){
  const port=9300+Math.floor(Math.random()*500);
  const p=spawn(CHROME,['--headless=new',`--remote-debugging-port=${port}`,'--user-data-dir=/tmp/cdp-'+port,'--hide-scrollbars','--allow-file-access-from-files','about:blank'],{stdio:'ignore'});
  let tgt;
  for(let i=0;i<50;i++){try{const r=await fetch(`http://127.0.0.1:${port}/json`);tgt=(await r.json()).find(t=>t.type==='page');if(tgt)break}catch{}await new Promise(r=>setTimeout(r,200))}
  const ws=new WebSocket(tgt.webSocketDebuggerUrl);await new Promise(r=>ws.on('open',r));
  let id=0;const pend={};ws.on('message',m=>{const d=JSON.parse(m);if(d.id&&pend[d.id]){pend[d.id](d);delete pend[d.id]}});
  const send=(method,params={})=>new Promise(r=>{const i=++id;pend[i]=r;ws.send(JSON.stringify({id:i,method,params}))});
  await send('Page.enable');
  const api={send,
    async go(url,w,h,scale=2){await send('Emulation.setDeviceMetricsOverride',{width:w,height:h,deviceScaleFactor:scale,mobile:false});await send('Page.navigate',{url});await new Promise(r=>setTimeout(r,2500));},
    async ev(expr){const r=await send('Runtime.evaluate',{expression:expr,returnByValue:true,awaitPromise:true});if(r.result.exceptionDetails)throw new Error(JSON.stringify(r.result.exceptionDetails));return r.result.result.value},
    async shot(file,clip){const r=await send('Page.captureScreenshot',{format:'png',clip:clip?{...clip,scale:1}:undefined,captureBeyondViewport:true});fs.writeFileSync(file,Buffer.from(r.result.data,'base64'))},
    async pdf(file,opts){const r=await send('Page.printToPDF',opts);fs.writeFileSync(file,Buffer.from(r.result.data,'base64'))},
    close(){ws.close();p.kill()}};
  return api;
}
