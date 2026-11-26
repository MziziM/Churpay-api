import fs from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';
import {PresentationFile,FileBlob} from '@oai/artifact-tool';
import {finalizePresentation} from '/Users/mzizimzwakhe/.codex/plugins/cache/openai-primary-runtime/presentations/26.903.11726/skills/presentations/container_tools/artifact_tool_utils.mjs';
import {cues} from './cues-revised.mjs';
const workspaceDir='/Users/mzizimzwakhe/Documents/Churpay-demo/presentations/churpay-pastors-2026-09-05';
const assets='/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/public/assets';
const build=path.join(workspaceDir,'build');
const reference=path.join(workspaceDir,'output/Churpay-Vision-15-Minutes.pptx');
const skill='/Users/mzizimzwakhe/.codex/plugins/cache/openai-primary-runtime/presentations/26.903.11726/skills/presentations';
const p=await PresentationFile.importPptx(await FileBlob.load(reference));
const orig=[...p.slides.items];
await fs.writeFile(path.join(build,'before-revision.jsonl'),(await p.inspect({kind:'slide,textbox,image',maxChars:100000})).ndjson);
const selected=[3,3,4,3,1,2,6,3,2,9];
const s=selected.map(n=>orig[n-1].duplicate());
orig.forEach(x=>x.delete());s.forEach((x,i)=>x.moveTo(i));
for (const slide of s) for (const shape of [...slide.shapes.items]) if ((shape.name||'').startsWith('Footer Placeholder')) shape.delete();
const base={typeface:'Helvetica Neue',color:'#FFFFFF',wrap:'square',autoFit:'none',insets:{left:0,right:0,top:0,bottom:0}};
function text(i,j,value,size=40,extra={}){const t=s[i].shapes.items[j];t.text=value;t.text.style={...base,fontSize:size,...extra};return t;}
function body(i,j,heading,value,size=30){
 const t=s[i].shapes.items[j];t.text.style={...base,verticalAlignment:'top'};
 t.text=[{bulletCharacter:'',marginLeft:0,indent:0,spaceBefore:0,spaceAfter:1400,runs:[{run:heading,textStyle:{typeface:'Helvetica Neue',fontSize:`${size+4}px`,color:'#09A895'}}]},{bulletCharacter:'',marginLeft:0,indent:0,spaceBefore:0,runs:[{run:value,textStyle:{typeface:'Helvetica Neue',fontSize:`${size}px`,color:'#FFFFFF'}}]}];
}
function statement(i,kicker,main,size=76){text(i,0,main,size,{verticalAlignment:'middle'});text(i,1,kicker,24,{color:'#09A895'});text(i,2,'',24);}
function number(i){text(i,0,String(i+1),13);}
async function photo(i,relative,position){
 s[i].images.items[0].delete();
 s[i].images.add({blob:new Uint8Array(await fs.readFile(path.join(assets,relative))),contentType:relative.endsWith('.jpg')?'image/jpeg':'image/png',fit:'cover',position,geometry:'roundRect',borderRadius:6,alt:'Churpay supplied illustrative marketing image'});
}
statement(0,'Our starting point','Exodus 11:2–3');
s[0].images.add({blob:new Uint8Array(await fs.readFile(path.join(assets,'churpay-logo-light.png'))),contentType:'image/png',fit:'contain',alt:'Churpay official logo',position:{left:995,top:42,width:245,height:51}});
statement(1,'Looking back to the earlier promise','Exodus 3:8');
number(2);text(2,1,'Churches building together',40);
body(2,2,'Learning and care','Schools\nClinics',30);
body(2,4,'Places to live and meet','Affordable housing\nCommunity centres',30);
body(2,3,'Local development','Shopping centres\nRoads and infrastructure',30);
// Reuse a native text box for the single connecting idea above the examples.
const line=s[2].shapes.add({geometry:'textbox',name:'Shared development purpose',position:{left:41.33,top:180,width:1197,height:100},fill:'none',line:{fill:'none',width:0}});
line.text='Financial strength to build, own and help decide.';line.text.style={...base,fontSize:36};
statement(3,'Imagine a rural congregation','A tent in heavy rain',76);
text(4,0,'Tomorrow’s\nbank',82,{verticalAlignment:'middle'});
text(4,1,'A financial institution for the Christian community\nA future ambition, subject to approvals and partnerships\nChurpay is not a bank today.',22,{verticalAlignment:'bottom'});
text(4,2,'',24);
// Cover photo uses the existing Churpay illustration, while preserving its logo.
number(5);text(5,1,'What that strength could make possible',40);
body(5,2,'Churches and ministry','Buildings and electricity\nRural pastors\nNew churches and missions',30);
body(5,3,'Future financial support','Access to funding\nLife cover and insurance\n\nLonger-term possibilities',30);
number(6);text(6,1,'Digital giving',40).position={left:41.33,top:36.12,width:580,height:110};
body(6,2,'Today’s starting point','A church link or QR code.\nA gift to the chosen fund.\nA clear giving record.',30);
await photo(6,'marketing/churpay-vision-stewardship.png',{left:658.17,top:41.62,width:581.6,height:588.14});
statement(7,'Today','Church administration',70);
number(8);text(8,1,'Children’s check-in and collection',40);
body(8,2,'At drop-off','Record the child’s check-in.\nA pickup QR/code is available.',30);
body(8,3,'At collection','Staff verify the QR/code.\nRecord the collection.',30);
text(9,0,'Come and try Churpay\nduring the break.',72,{verticalAlignment:'middle'});
text(9,1,'Bring your phone\nSee giving, administration and children’s check-in\nchurpay.com',25).position={left:41.33,top:522.13,width:1050,height:113.41};
text(9,2,'For the generations to come',24,{color:'#09A895'}).position={left:41.33,top:41.18,width:750,height:68.15};
s[9].shapes.items[1].text.get('churpay.com').link={uri:'https://churpay.com',isExternal:true};
for(let i=0;i<s.length;i++){
 const c=cues[i];
 s[i].speakerNotes.textFrame.setText(`${c.time} • ${c.seconds} seconds\n\nSPEAKING CUES\n${c.points.map(x=>'• '+x).join('\n')}\n${c.reminder?'\nKEEP IN MIND\n'+c.reminder+'\n':''}\nSOURCE\n${c.source}`);
}
const candidatePath=path.join(build,'candidate-scripture-cues.pptx');
const finalPath=path.join(workspaceDir,'output/Churpay-Pastors-Presentation.pptx');
await(await PresentationFile.exportPptx(p)).save(candidatePath);
await finalizePresentation({workspaceDir,candidatePath,finalPath,pythonExecutable:'/Users/mzizimzwakhe/.cache/codex-runtimes/codex-primary-runtime/dependencies/python/bin/python3',integrityValidatorPath:path.join(skill,'container_tools/inspect_presentation_package_integrity.py'),layoutValidatorPath:path.join(skill,'container_tools/inspect_presentation_layout_geometry.py'),layoutArgs:['--expected-slide-size-emu','12192000,6858000','--validate-bullet-geometry','--validate-heading-fit'],requiredNativeTableOwnerSlides:[],requiredNativeChartOwnerSlides:[],fontPolicy:{basis:'reference',families:['Helvetica Neue'],referencePath:reference,referenceSha256:crypto.createHash('sha256').update(await fs.readFile(reference)).digest('hex')},verifyArtifactToolImport:true,receiptPath:path.join(build,'validation-pastors-final.json')});
const final=await PresentationFile.importPptx(await FileBlob.load(finalPath));
const renderDir=path.join(build,'revised-final');await fs.mkdir(renderDir,{recursive:true});
for(let i=0;i<final.slides.items.length;i++){const b=await final.export({slide:final.slides.items[i],format:'png',scale:1});await fs.writeFile(path.join(renderDir,`slide-${i+1}.png`),new Uint8Array(await b.arrayBuffer()));}
await fs.writeFile(path.join(workspaceDir,'output/Churpay-Short-Speaking-Cues.md'),`# Churpay: short speaking cues\n\n15 minutes including the closing. Read the Bible passages from your own Bible. Use these prompts in your own words. Demonstrations and detailed questions happen during the break.\n\nPacing: 0–3 Scripture and reflection; 3–5 churches building together; 5–7 rural congregation; 7–9 Tomorrow’s bank; 9–13 Churpay today; 13–15 invitation and closing.\n\n`+cues.map((c,i)=>`## ${i+1}. ${c.title} (${c.time})\n\n${c.points.map(x=>'- '+x).join('\n')}${c.reminder?'\n\n*'+c.reminder+'*':''}`).join('\n\n'));
console.log(JSON.stringify({finalPath,cuesPath:path.join(workspaceDir,'output/Churpay-Short-Speaking-Cues.md'),slides:final.slides.items.length,totalSeconds:cues.reduce((sum,c)=>sum+c.seconds,0)}));
