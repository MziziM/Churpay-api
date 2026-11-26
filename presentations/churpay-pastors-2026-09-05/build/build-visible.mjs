import fs from 'node:fs/promises';
import {FontLibrary} from '/Users/mzizimzwakhe/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/@oai/artifact-tool/node_modules/skia-canvas/lib/index.js';
console.log(FontLibrary.use(['/Users/mzizimzwakhe/Documents/Churpay-demo/assets/fonts/CodecPro-Regular.ttf','/Users/mzizimzwakhe/Documents/Churpay-demo/assets/fonts/CodecPro-Bold.ttf']));
import path from 'node:path';
import crypto from 'node:crypto';
import {execFileSync} from 'node:child_process';
import {PresentationFile,FileBlob} from '@oai/artifact-tool';
import {finalizePresentation} from '/Users/mzizimzwakhe/.codex/plugins/cache/openai-primary-runtime/presentations/26.903.11726/skills/presentations/container_tools/artifact_tool_utils.mjs';
const workspaceDir='/Users/mzizimzwakhe/Documents/Churpay-demo/presentations/churpay-pastors-2026-09-05';
const build=path.join(workspaceDir,'build');
const reference=path.join(workspaceDir,'output/Churpay-Pastors-Presentation.pptx');
const skill='/Users/mzizimzwakhe/.codex/plugins/cache/openai-primary-runtime/presentations/26.903.11726/skills/presentations';
const python='/Users/mzizimzwakhe/.cache/codex-runtimes/codex-primary-runtime/dependencies/python/bin/python3';
const p=await PresentationFile.importPptx(await FileBlob.load(reference));
const orig=[...p.slides.items];
const s=[1,2,4,4,6,5,6,7,8,9,10].map(n=>orig[n-1].duplicate());
orig.forEach(x=>x.delete());s.forEach((x,i)=>x.moveTo(i));
for(const sl of s){sl.background.fill='#FFFFFF';for(const sh of [...sl.shapes.items])if((sh.name||'').startsWith('Footer Placeholder'))sh.delete();sl.speakerNotes.textFrame.setText('');}
const base={typeface:'Codec Pro',color:'#000000',wrap:'square',autoFit:'none',insets:{left:0,right:0,top:0,bottom:0}};
function set(i,j,value,size,pos,color='#000000'){const t=s[i].shapes.items[j];t.text.style={...base,fontSize:size,color,verticalAlignment:'top'};t.text=[{bulletCharacter:'',marginLeft:0,indent:0,spaceBefore:0,spaceAfter:0,runs:value.split(/(ask|a good and large land|flowing with milk and honey)/g).map(run=>({run,textStyle:{typeface:'Codec Pro',fontSize:`${size}px`,color:['ask','a good and large land','flowing with milk and honey'].includes(run)?'#09A895':color,bold:['ask','a good and large land','flowing with milk and honey'].includes(run),underline:'none'}}))}];if(pos)t.position=pos;return t;}
function statement(i,title,body,size=44){set(i,1,title,30,{left:41,top:42,width:920,height:85},'#09A895');set(i,0,body,size,{left:41,top:210,width:1198,height:430});set(i,2,'',20);}
function heading(i,title){set(i,0,String(i+1),13);set(i,1,title,40);}
function body(i,j,value){set(i,j,value,34);}
statement(0,'Exodus 11:2–3','Thank you for welcoming me and giving me\nthis opportunity to share.\n\nGod told His people to “ask”.\nThe Lord gave them favour.',42);
statement(1,'Exodus 3:8 · The earlier promise','God had already promised deliverance\nand “a good and large land”,\n“flowing with milk and honey”.\n\nI see receiving help as part of the journey.\nAsking, tithes and offerings are good.',42);
statement(2,'Financial strength together','We want to build financial strength together,\nso that lack of funding does not keep stopping\nthe work our communities need.',46);
statement(3,'Imagine a rural church in heavy rain','The congregation meets in a tent.\nFamilies get wet. The service is interrupted.\n\nThe calling is there.\nA proper building and electricity are needed.',42);
heading(4,'What churches could build together');
body(4,2,'Proper buildings for rural churches\n\nSchools and clinics\n\nSupport for missions');
body(4,3,'Affordable housing\nand community development\n\nChurches combining resources\nto build, own and help decide.');
set(5,0,'Tomorrow’s\nbank',82);
set(5,1,'That is the vision behind Churpay.\n\nToday, we begin with digital giving and tools\nthat help churches organise their work.',30,{left:43,top:485,width:750,height:190});
set(5,2,'',24);
heading(6,'Our ambition for the future');
body(6,2,'A financial institution for\nthe Christian community\n\nFuture possibilities include funding,\nlife cover and insurance.');
body(6,3,'Today, Churpay provides software.\n\nThe bank is a future ambition,\nwith appropriate approvals\nand partnerships.');
heading(7,'Digital giving');
body(7,2,'A church shares its link or QR code.\n\nA member chooses a fund\nand gives digitally.\n\nReceipts and giving records\nhelp the church account for gifts.');
statement(8,'Church administration','Member records and attendance\n\nFollow-up and finance reports\n\nOne workspace to help the church\norganise its work.',44);
heading(9,'Children’s check-in and collection');
body(9,2,'A parent brings a child\nto children’s church.\n\nThe team records check-in.\nA pickup QR/code is available.');
body(9,3,'At collection, staff verify\nthe QR/code and confirm pickup.\n\nThe system records the collection.\nThe team handles the handover.');
set(10,0,'Let’s build financial\nstrength together.',64,{left:41,top:185,width:1198,height:220});
set(10,1,'Come and try Churpay during the break.\nBring your phone. Let’s see how it could help your church.\n\nThank you.\nchurpay.com',30,{left:41,top:435,width:1198,height:250});
set(10,2,'For the generations to come',28,{left:41,top:42,width:950,height:90},'#09A895');
s[10].shapes.items[1].text.get('churpay.com').link={uri:'https://churpay.com',isExternal:true};
for(const i of [0,5]){const im=s[i].images.items[0];const position=im.position.toJSON?im.position.toJSON():{left:i===0?995:44,top:42,width:245,height:51};im.delete();s[i].images.add({blob:new Uint8Array(await fs.readFile('/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/public/assets/churpay-logo.png')),contentType:'image/png',fit:'contain',position,alt:'Official Churpay logo'});}
const raw=path.join(build,'visible-points-with-empty-notes.pptx');
const candidatePath=path.join(build,'visible-points-no-notes.pptx');
await(await PresentationFile.exportPptx(p)).save(raw);
execFileSync(python,[path.join(build,'strip-notes.py'),raw,candidatePath]);
const finalPath=path.join(workspaceDir,'output/Churpay-White-Codec-Pro-No-Notes.pptx');
await finalizePresentation({workspaceDir,candidatePath,finalPath,pythonExecutable:python,integrityValidatorPath:path.join(skill,'container_tools/inspect_presentation_package_integrity.py'),layoutValidatorPath:path.join(skill,'container_tools/inspect_presentation_layout_geometry.py'),layoutArgs:['--expected-slide-size-emu','12192000,6858000','--validate-bullet-geometry','--validate-heading-fit'],requiredNativeTableOwnerSlides:[],requiredNativeChartOwnerSlides:[],fontPolicy:{basis:'user_request',families:['Codec Pro']},verifyArtifactToolImport:true,receiptPath:path.join(build,'validation-codec-final.json')});
const final=await PresentationFile.importPptx(await FileBlob.load(finalPath));
const dir=path.join(build,'visible-final');await fs.mkdir(dir,{recursive:true});
for(let i=0;i<final.slides.items.length;i++){let b=await final.export({slide:final.slides.items[i],format:'png',scale:1});await fs.writeFile(path.join(dir,`slide-${i+1}.png`),new Uint8Array(await b.arrayBuffer()));}
console.log(finalPath);
