import fs from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';
import {PresentationFile,FileBlob} from '@oai/artifact-tool';
import {talks} from './content-vision.mjs';
import {finalizePresentation} from '/Users/mzizimzwakhe/.codex/plugins/cache/openai-primary-runtime/presentations/26.903.11726/skills/presentations/container_tools/artifact_tool_utils.mjs';
const root='/Users/mzizimzwakhe/Documents/Churpay-demo';
const workspaceDir=path.join(root,'presentations/churpay-pastors-2026-09-05');
const build=path.join(workspaceDir,'build');
const assets=path.join(root,'churpay-web/public/assets');
const reference='/Users/mzizimzwakhe/.codex/plugins/cache/openai-curated-remote/openai-templates/0.1.1/skills/artifact-template-simple-dark-mode/assets/reference.pptx';
const skill='/Users/mzizimzwakhe/.codex/plugins/cache/openai-primary-runtime/presentations/26.903.11726/skills/presentations';
const p=await PresentationFile.importPptx(await FileBlob.load(reference));
const original=[...p.slides.items];
const records=(await p.inspect({kind:'textbox,image',maxChars:2000000})).ndjson.split('\n').filter(Boolean).map(JSON.parse);
const sourceIndexes=new Map(records.filter(r=>r.kind==='textbox').map(r=>{const shape=p.resolve(r.id);return [r.id,original[r.slide-1].shapes.items.findIndex(s=>s.id===shape.id)];}));
// Reuse the selected template’s native slides, masters and layout geometry.
const chosen=[1,5,2,6,5,8,5,17,26,2];
const slides=[];
for(const n of chosen) slides.push(original[n-1].duplicate());
for(const s of original)s.delete();
slides.forEach((s,i)=>s.moveTo(i));
const styles={typeface:'Helvetica Neue',color:'#FFFFFF',autoFit:'none',wrap:'square',insets:{top:0,right:0,bottom:0,left:0}};
function put(slideIndex,sourceId,value,size,opts={}){
 const source=p.resolve; // IDs on clones differ, so use verified source element names and positions.
 const rec=records.find(x=>x.id===sourceId);
 const sourceSlide=original[chosen[slideIndex]-1];
 const sourceShape=sourceSlide.shapes.items.find(x=>x.id===sourceId.split('/')[1]);
 const sourceIndex=sourceSlide.shapes.items.indexOf(sourceShape);
 const target=slides[slideIndex].shapes.items[sourceIndex];
 if(!target)throw new Error('Missing cloned shape '+sourceId);
 target.text=value;
 target.text.style={...styles,...(size?{fontSize:size}:{}),...opts};
 return target;
}
function named(si,exactName){return slides[si].shapes.items.find(s=>s.name===exactName);}
function byOriginalId(si,id){
 const src=original[chosen[si]-1];
 const idx=sourceIndexes.get(id);
 if(idx<0)throw new Error('source id missing '+id);
 return slides[si].shapes.items[idx];
}
function text(si,id,value,size,opts={}){
 const t=byOriginalId(si,id);t.text=value;t.text.style={...styles,...(size?{fontSize:size}:{}),...opts};return t;
}
function block(si,id,heading,body,size=28){
 const t=byOriginalId(si,id);
 t.text.style={...styles,verticalAlignment:'top'};
 t.text=[{bulletCharacter:'',marginLeft:0,indent:0,spaceBefore:0,runs:[{run:heading,textStyle:{typeface:'Helvetica Neue',fontSize:`${size+4}px`,color:'#09A895'}}],spaceAfter:1200},{bulletCharacter:'',marginLeft:0,indent:0,spaceBefore:0,runs:[{run:body,textStyle:{typeface:'Helvetica Neue',fontSize:`${size}px`,color:'#FFFFFF'}}]}];
 return t;
}
async function replaceImage(si,relative,crop,fit='cover'){
 const im=slides[si].images.items[0];
 const position=si===0?{left:829.3,top:0,width:450.7,height:720}:si===4?{left:658.17,top:195,width:581.6,height:248}:{left:658.17,top:41.62,width:581.6,height:588.14};
 im.delete();
 slides[si].images.add({blob:new Uint8Array(await fs.readFile(path.join(assets,relative))),contentType:relative.endsWith('.jpg')?'image/jpeg':'image/png',alt:relative,fit,position,crop:crop??{left:0,top:0,right:0,bottom:0},geometry:si===0?'rect':'roundRect',borderRadius:si===0?0:6});
}
// Cover.
text(0,'sh/7qp4be9c','Tomorrow’s\nbank',82,{verticalAlignment:'middle'});
text(0,'sh/65g3298r','Africa’s Christian financial home\nStarting with churches\nFuture ambition. Churpay is not a bank today.',24,{verticalAlignment:'bottom'});
text(0,'sh/ts7md4r2','',24);
slides[0].images.add({blob:new Uint8Array(await fs.readFile(path.join(assets,'churpay-logo-light.png'))),contentType:'image/png',alt:'Churpay',fit:'contain',position:{left:44,top:42,width:245,height:51}});
await replaceImage(0,'marketing/churpay-hero-member.jpg',{left:0.36,top:0,right:0.12,bottom:0});
// The work behind Sunday.
text(1,'sh/0vq98fil','The community we want to serve',40);
text(1,'sh/1wza1kj6','2',13);
block(1,'sh/032tgr6d','Churches carrying a mission','Ministry has practical needs.\nFinancial decisions shape\nwhat churches can plan.',30);
block(1,'sh/n6dcr65o','People with a future','Families and livelihoods.\nA community whose needs\nshould help shape its services.',30);
// Vision.
text(2,'sh/x4r21kru','The long-term vision',24,{color:'#09A895'});
text(2,'sh/r65knqtk','',24);
text(2,'sh/b29kza94','Africa’s Christian\nfinancial home',76,{verticalAlignment:'middle'});
// Connected scope.
text(3,'sh/rapgbaxw','Why start with churches?',40);
text(3,'sh/q9gz25wb','4',13);
block(3,'sh/47yh0ve5','A practical beginning','Help with the financial work\nchurches already do.',27);
block(3,'sh/zi98nu94','A place to listen','Understand church needs\nthrough everyday use.',27);
block(3,'sh/yhg7epsj','Trust to earn','Build confidence through\nclear, useful service.',27);
// Giving screenshot.
text(4,'sh/0vq98fil','The foundation available today',40);
text(4,'sh/1wza1kj6','5',13);
block(4,'sh/032tgr6d','A simpler way to give','Church links and QR codes.\nA clear fund and payment record.',30);
block(4,'sh/n6dcr65o','A clearer view for the church','Giving records and reports.\nA workspace for church teams.\n\nSee it during the break.',30);
// Care.
text(5,'sh/87atgfq9','A stronger foundation',40).position={left:41.33,top:36.12,width:580,height:110};
text(5,'sh/983ap0ru','6',13).position={left:1184.18,top:659.24,width:54.48,height:25.33};
block(5,'sh/je9g3ahk','Stewardship that is clear','Records leaders can understand.\nInformation they can account for.\n\nA sound basis for planning\nthe church’s next step.',28);
await replaceImage(5,'marketing/churpay-vision-stewardship.png',{left:0,top:0.24,right:0,bottom:0.2});
// Trust.
text(6,'sh/0vq98fil','A vision built on trust',40);
text(6,'sh/1wza1kj6','7',13);
block(6,'sh/032tgr6d','Today','Churpay provides software.\nPaystack processes payments\nto the church’s verified account.\n\nChurpay is not a licensed bank.',28);
block(6,'sh/n6dcr65o','The ambition','A financial institution for\nthe Christian community.\n\nFuture regulated services depend\non applicable licences and partnerships.',28);
// Vision timeline, without invented delivery dates.
text(7,'sh/pc7qhwn6','The journey ahead',40);
text(7,'sh/rm5czq50','8',13);
text(7,'sh/ihcvml4j','Today',20,{color:'#09A895'});
text(7,'sh/3ap8fm50','As we develop',20,{color:'#09A895'}).position={left:450.83,top:298.51,width:300,height:27.55};
text(7,'sh/gnepkr69','Long-term vision',20,{color:'#09A895'}).position={left:863.33,top:298.51,width:320,height:27.55};
block(7,'sh/honqdwnu','A useful platform','Church giving\nand connected records.',24);
block(7,'sh/jilcvq54','A stronger foundation','Learn from churches.\nBuild trust and capability.',24);
block(7,'sh/14rqpgne','A financial home','For Africa’s\nChristian community.',24);
// Invitation.
text(8,'sh/md0321kv','Your next step',24,{color:'#09A895'}).position={left:41.33,top:41.18,width:350,height:68.15};
text(8,'sh/8fil4b21','Try Churpay\nduring the break.',76,{verticalAlignment:'middle'});
text(8,'sh/tgr2xg3m','Bring your phone and meet me\nSee how it could work for your church\nchurpay.com',26).position={left:41.33,top:522.13,width:720,height:113.41};
byOriginalId(8,'sh/tgr2xg3m').text.get('churpay.com').link={uri:'https://churpay.com',isExternal:true};
// Q&A.
text(9,'sh/x4r21kru','Questions',24,{color:'#09A895'});
text(9,'sh/r65knqtk','churpay.com',24,{alignment:'right'});
text(9,'sh/b29kza94','Your questions.\nOur next conversation.',76,{verticalAlignment:'middle'});
const sourceNote=`Vision source: user’s founding motivation and direction, relayed from the voice conversation on 5 September 2026, and ${root}/churpay-web/public/assets/social/vision-week/POSTING-GUIDE.md. Current software source: ${root}/churpay-web/src/App.jsx (AboutPage, giving FAQs and payment disclosures). Website: https://churpay.com/. The coordinator verified the live headline “Tomorrow’s bank” and the vision “Building Africa’s Christian financial home—starting with churches.” Churpay is not currently a bank. Future regulated financial services are aspirations subject to applicable licences and partnerships. Feature availability and costs depend on plan and setup.`;
for(let i=0;i<slides.length;i++){
 const t=talks[i];
 const assetNote=i===0?'Visual: Churpay supplied marketing illustration, churpay-hero-member.jpg. Illustrative imagery, not a customer testimonial.':i===5?'Visual: Churpay supplied illustrative marketing scene, churpay-vision-stewardship.png. Not a record of a real customer event.':'';
 const future='';
 slides[i].speakerNotes.textFrame.setText(`${t.time} (${t.seconds} seconds)\n\n${t.script}\n\nDELIVERY CUE\n${t.cue}${t.faq?'\n\nLIKELY QUESTIONS\n'+t.faq:''}\n\nSOURCES\n${sourceNote}\n${assetNote}\n${future}`);
}
await fs.writeFile(path.join(build,'final-content.jsonl'),(await p.inspect({kind:'slide,textbox,notes',maxChars:1000000})).ndjson);
const candidatePath=path.join(build,'candidate-delivery.pptx');
await(await PresentationFile.exportPptx(p)).save(candidatePath);
console.log('Draft exported');
const out=path.join(workspaceDir,'output/Churpay-Vision-15-Minutes.pptx');
await finalizePresentation({workspaceDir,candidatePath,finalPath:out,
 pythonExecutable:'/Users/mzizimzwakhe/.cache/codex-runtimes/codex-primary-runtime/dependencies/python/bin/python3',
 integrityValidatorPath:path.join(skill,'container_tools/inspect_presentation_package_integrity.py'),
 layoutValidatorPath:path.join(skill,'container_tools/inspect_presentation_layout_geometry.py'),
 layoutArgs:['--expected-slide-size-emu','12192000,6858000','--validate-bullet-geometry','--validate-heading-fit'],
 requiredNativeTableOwnerSlides:[],requiredNativeChartOwnerSlides:[],
 fontPolicy:{basis:'reference',families:['Helvetica Neue','Helvetica Neue Medium'],referencePath:reference,referenceSha256:crypto.createHash('sha256').update(await fs.readFile(reference)).digest('hex')},
 verifyArtifactToolImport:true,receiptPath:path.join(build,'validation-delivery.json')});
const final=await PresentationFile.importPptx(await FileBlob.load(out));
await fs.mkdir(path.join(build,'final'),{recursive:true});
for(let i=0;i<final.slides.items.length;i++){
 const b=await final.export({slide:final.slides.items[i],format:'png',scale:1});
 await fs.writeFile(path.join(build,`final/slide-${i+1}.png`),new Uint8Array(await b.arrayBuffer()));
}
await fs.writeFile(path.join(workspaceDir,'output/Churpay-Speaking-Notes.md'),`# Churpay: vision for pastors\n\n15 minutes: 13 minutes speaking and 2 minutes for questions. Open the PowerPoint in Presenter View to see these notes beside each slide. Rehearse once aloud and use the slide timings as checkpoints.\n\n`+talks.map((t,i)=>`## ${i+1}. ${t.title} (${t.time})\n\n${t.script}\n\n*${t.cue}*${t.faq?'\n\n### Likely questions\n\n'+t.faq:''}`).join('\n\n'));
console.log('Finished '+out);
