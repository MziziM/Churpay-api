// Local-only synthetic review server. No database, provider, or production API access.
import http from 'node:http';
import {readFile} from 'node:fs/promises';
import path from 'node:path';
const root=path.resolve('churpay-api/public');
const people=Array.from({length:175},(_,i)=>({id:`person-${i+1}`,memberPk:`person-${i+1}`,fullName:i===174?'Zanele Beyond First Page':`Review Member ${String(i+1).padStart(3,'0')}`,profileType:'MEMBER',phone:'',email:`member${i+1}@example.test`,createdAt:'2026-01-01',role:'member'}));
const church={id:'review-church',name:'Review Community Church',joinCode:'REVIEW-001',paystackConnected:true};
const fund={id:'review-fund',name:'Community care',code:'general',active:true};
const requests=[];
http.createServer(async(req,res)=>{
 const u=new URL(req.url,'http://localhost'); const send=(data,status=200)=>{res.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(data));};
 if(u.pathname==='/fixture/requests')return send(requests);
 if(u.pathname.startsWith('/api/')){
  requests.push({method:req.method,path:u.pathname,search:u.search});
  if(req.method!=='GET')return send({error:'Fixture does not create records or payments.'},405);
  if(u.pathname==='/api/public/give/context')return send({data:{church,fund,funds:[fund],project:u.searchParams.has('project')?{id:'review-project',title:'Build a welcoming home',slug:'review-project',description:'A synthetic project for checking the giving experience.',targetAmount:100000,raisedAmount:34000,progressPercent:34,progressLabel:'34% funded',fundId:fund.id}:null,pricing:{fixed:2.5,pct:.029},cashPricing:{enabled:false},suggestedAmount:100}});
  if(u.pathname==='/api/public/give/pricing-preview')return send({data:{donationAmount:100,churpayFee:5.4,totalCharged:105.4,billingDate:'2026-09-11'}});
  if(u.pathname==='/api/public/give/shop-context')return send({church,items:[],pricing:{fixed:2.5,pct:.029}});
  if(u.pathname==='/api/auth/me')return send({profile:{id:'review-admin',role:'admin',churchId:church.id,churchName:church.name,fullName:'Review Admin',accountType:'PERSONAL'}});
  if(u.pathname==='/api/auth/church/me')return send({church});
  if(u.pathname==='/api/admin/portal-settings')return send({ok:true,settings:{paystackConnected:true},allowedTabs:['dashboard','transactions','reports','members','operations','communications','settings','expenses','budgets','payroll','payouts','projects','forms'],platformTier:{code:'ENTERPRISE'},churchOperations:{hasAccess:true}});
  if(u.pathname==='/api/admin/church-operations/subscription')return send({hasAccess:true,status:'ACTIVE'});
  if(u.pathname.includes('member-profiles')||u.pathname==='/api/admin/members'){
   let rows=people.filter(p=>p.fullName.toLowerCase().includes((u.searchParams.get('search')||'').toLowerCase()));if(u.searchParams.get('profileType')==='VISITOR')rows=[];
   const offset=Number(u.searchParams.get('offset')||0),limit=Number(u.searchParams.get('limit')||50),count=rows.length;
   return send({profiles:rows.slice(offset,offset+limit),members:rows.slice(offset,offset+limit),meta:{count,offset,limit,counts:{all:175,members:175,visitors:0,newConverts:0}}});
  }
  if(u.pathname==='/api/funds')return send({funds:[fund]});
  if(u.pathname==='/api/churches/paystack/status')return send({connected:true});
  return send({ok:true,summary:{},meta:{count:0},rows:[]});
 }
 let target=u.pathname.startsWith('/g/')?'/give.html':u.pathname;
 if(target==='/fixture/admin')target='/admin/beta.html';
 const file=path.resolve(root,'.'+target);if(!file.startsWith(root+path.sep))return send({error:'Not found'},404);
 try{let bytes=await readFile(file);if(target==='/admin/beta.html')bytes=Buffer.from(bytes.toString().replace('<head>','<head><script>localStorage.setItem("churpay.admin.token","review-fixture");</script>'));
  const mime={'.html':'text/html','.css':'text/css','.js':'application/javascript','.png':'image/png','.jpg':'image/jpeg','.svg':'image/svg+xml','.woff2':'font/woff2'}[path.extname(file)]||'application/octet-stream';
  res.writeHead(200,{'Content-Type':mime,'Cache-Control':'no-store'});res.end(bytes);
 }catch{send({error:'Fixture asset not found'},404);}
}).listen(8756,'127.0.0.1',()=>console.log('Synthetic UI fixture http://127.0.0.1:8756'));
