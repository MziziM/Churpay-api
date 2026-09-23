import {open} from './cdp.mjs';
const b=await open();
for(const f of process.argv.slice(2)){
  await b.go('file://'+f,1280,720,1);
  await b.ev('document.fonts.ready.then(()=>1)');
  await new Promise(r=>setTimeout(r,800));
  await b.pdf(f.replace(/\.html$/,'.pdf'),{preferCSSPageSize:true,printBackground:true,marginTop:0,marginBottom:0,marginLeft:0,marginRight:0});
  console.log('ok',f.split('/').pop());
}
b.close();
