import {PresentationFile,FileBlob} from '@oai/artifact-tool';
const p=await PresentationFile.importPptx(await FileBlob.load('../output/Churpay-Vision-15-Minutes.pptx'));
for(const n of [2,3,4,6]) console.log(n,p.slides.items[n-1].shapes.items.map((x,i)=>({i,name:x.name,text:String(x.text),pos:x.position})));
