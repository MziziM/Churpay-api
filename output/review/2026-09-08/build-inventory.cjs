const fs=require('fs'),path=require('path'),{parse}=require('@babel/parser');
const root=path.resolve(__dirname,'../../..');
function walk(n,out=[]){if(!n||typeof n!=='object')return out;if(n.type)out.push(n);for(const[k,v]of Object.entries(n)){if(k==='loc')continue;if(Array.isArray(v))v.forEach(x=>walk(x,out));else if(v&&typeof v==='object')walk(v,out);}return out;}
function csv(file,headers,rows){fs.writeFileSync(path.join(__dirname,file),[headers,...rows].map(row=>row.map(v=>'"'+String(v??'').replaceAll('"','""')+'"').join(',')).join('\n')+'\n');}
let routes=[],functions=[],screens=[],jsxControls=[];
const files=['App.js',...fs.readdirSync(path.join(root,'src/screens')).filter(x=>x.endsWith('.js')).map(x=>'src/screens/'+x),...fs.readdirSync(path.join(root,'src/kiosk')).filter(x=>x.endsWith('.js')).map(x=>'src/kiosk/'+x),...fs.readdirSync(path.join(root,'churpay-web/src')).filter(x=>/\.(js|jsx)$/.test(x)).map(x=>'churpay-web/src/'+x),...fs.readdirSync(path.join(root,'churpay-api/src')).filter(x=>x.endsWith('.js')).map(x=>'churpay-api/src/'+x)];
files.push('churpay-api/public/admin/app.js','churpay-api/public/super/app.js','churpay-api/public/super/login/app.js');
for(const file of files){let s=fs.readFileSync(path.join(root,file),'utf8'),ns=walk(parse(s,{sourceType:'unambiguous',plugins:['jsx']}));
 for(const n of ns){
 if(n.type==='FunctionDeclaration'&&n.id)functions.push([file,n.loc.start.line,n.id.name,'Source inventory only; see coverage checklist for reviewed workflows']);
 if(n.type==='VariableDeclarator'&&n.id.type==='Identifier'&&['ArrowFunctionExpression','FunctionExpression'].includes(n.init?.type))functions.push([file,n.loc.start.line,n.id.name,'Source inventory only; see coverage checklist']);
 if(n.type==='CallExpression'&&n.callee.type==='MemberExpression'&&['router','app'].includes(n.callee.object?.name)&&['get','post','patch','put','delete'].includes(n.callee.property?.name)){
 let a=n.arguments[0],ps=a?.type==='StringLiteral'?[a.value]:a?.type==='ArrayExpression'?a.elements.filter(x=>x?.type==='StringLiteral').map(x=>x.value):[];
 for(const p of ps)routes.push([file,n.loc.start.line,n.callee.property.name.toUpperCase(),p,n.arguments.slice(1,-1).map(x=>s.slice(x.start,x.end)).join(' | '),'Inventoried; not live-executed']);}
 if(n.type==='JSXOpeningElement'){
 let tag=s.slice(n.name.start,n.name.end);const attr=name=>{let a=n.attributes.find(a=>a.name?.name===name);return a?.value?.type==='StringLiteral'?a.value.value:a?.value?s.slice(a.value.start,a.value.end):'';};
 if(/\.Screen$/.test(tag))screens.push([file,n.loc.start.line,attr('name'),attr('component'),'Navigation source inventory; device execution unverified']);
 if(/Button|Pressable|Touchable|^button$|^a$/.test(tag))jsxControls.push([file,n.loc.start.line,tag,attr('label')||attr('title')||attr('accessibilityLabel')||attr('aria-label'),attr('onPress')||attr('onClick')||attr('href'),'Source occurrence; may be dynamic or unreachable; not individually clicked']);
 }
 }
}
csv('route-inventory.csv',['file','line','method','path','guards','verification'],routes);
csv('function-inventory.csv',['file','line','name','verification'],functions);
csv('app-screen-inventory.csv',['file','line','screen','component','verification'],screens);
csv('jsx-control-inventory.csv',['file','line','type','label','handler_or_target','verification'],jsxControls);
// Read every inline beta script and list declared pages/actions/render functions.
let beta=fs.readFileSync(path.join(root,'churpay-api/public/admin/beta.html'),'utf8'),all=[];
for(const m of beta.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/gi)){if(!m[1].trim())continue;const offset=m.index+m[0].indexOf('>')+1;const ns=walk(parse(m[1],{sourceType:'unambiguous'}));all.push(...ns.map(n=>({n,code:m[1],offset})));}
const entry=all.find(x=>x.n.type==='VariableDeclarator'&&x.n.id.name==='sectionPageDetails');
const key=n=>n.name||n.value;
let pages=[];
for(const panel of entry.n.init.properties){for(const p of panel.value.properties){const props=p.value.properties;const get=name=>props.find(x=>key(x.key)===name)?.value;let render=get('render'),renderName=render?.name;let f=all.find(x=>x.n.type==='FunctionDeclaration'&&x.n.id.name===renderName);let actions=get('actions')?.elements?.map(x=>x.value)||[get('action')?.value].filter(Boolean);pages.push([key(panel.key),key(p.key),get('title')?.value,actions.join(' | '),renderName||'action form',f?beta.slice(0,f.offset+f.n.start).split('\n').length:'', 'Source mapping reviewed; authenticated rendering/actions unverified']);}}
csv('beta-page-inventory.csv',['area','page','title','actions','renderer','renderer_line','verification'],pages);
console.log(JSON.stringify({routes:routes.length,namedFunctions:functions.length,navigationDeclarations:screens.length,jsxControls:jsxControls.length,betaPages:pages.length},null,2));
