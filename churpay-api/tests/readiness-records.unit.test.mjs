import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import vm from 'node:vm';
import { createOfflineActionQueue } from '../../src/offline-actions.mjs';
const owner = { memberId:'alice', churchId:'east' };
function memoryStore() { const values = new Map(); return { values, async getItem(k){return values.get(k)||null;},async setItem(k,v){values.set(k,v);} }; }
test('offline refusals remain available with reasons while accepted actions are removed', async () => {
 const q=createOfflineActionQueue(memoryStore());
 await q.enqueue(owner,{type:'prayer',payload:{message:'Please pray'}});
 const failed=await q.flush(owner,async()=>{throw new Error('Permission changed');});
 assert.equal(failed.flushed,0); assert.equal(failed.pending,1); assert.equal(failed.items[0].error,'Permission changed');
 const id=failed.items[0].payload.clientActionId;
 const done=await q.flush(owner,async item=>assert.equal(item.payload.clientActionId,id));
 assert.equal(done.flushed,1); assert.equal(done.pending,0);
});
test('offline queues survive account and church switching without replaying another account',async()=>{
 const storage=memoryStore(),q=createOfflineActionQueue(storage);
 await q.enqueue(owner,{type:'prayer',payload:{message:'Private'}});
 for(const other of [{...owner,memberId:'bob'},{...owner,churchId:'west'}]){
  const result=await q.flush(other,()=>assert.fail('Wrong-owner replay'));
  assert.equal(result.pending,0);
 }
 assert.equal((await createOfflineActionQueue(storage).list(owner)).length,1);
});
test('an enqueue during replay cannot be overwritten and duplicate keys are retained once',async()=>{
 const q=createOfflineActionQueue(memoryStore());
 await q.enqueue(owner,{type:'checkin',payload:{clientActionId:'first-key'}});
 let unblock; const barrier=new Promise(r=>unblock=r);
 const flush=q.flush(owner,()=>barrier);
 const add=q.enqueue(owner,{type:'prayer',payload:{clientActionId:'second-key'}});
 unblock(); await Promise.all([flush,add]);
 await q.enqueue(owner,{type:'prayer',payload:{clientActionId:'second-key'}});
 assert.deepEqual((await q.list(owner)).map(x=>x.id),['second-key']);
});
test('unreadable saved work fails visibly instead of silently erasing it',async()=>{
 const q=createOfflineActionQueue({async getItem(){return '{bad';}, async setItem(){assert.fail('Must not overwrite corruption');}});
 await assert.rejects(q.enqueue(owner,{type:'prayer'}));
});
test('family release retains only failed children and a retry clears them after success',async()=>{
 const source=await fs.readFile(new URL('../../App.js',import.meta.url),'utf8');
 const start=source.indexOf('  const onReleaseVerifiedPickup = async');
 const body=source.slice(start,source.indexOf('\n  const selectedService =',start));
 let fail=true, selection={siblings:[{checkinId:'a',childName:'Amy'},{checkinId:'b',childName:'Ben'}]},error='',feedback='',submitting=false;
 const ctx={t:(k,v)=>Object.keys(v||{}).reduce((s,x)=>s.replace('{'+x+'}',v[x]),k),tk:(k)=>k,pickupResult:selection,pickupReleaseInFlight:{current:false},setError:v=>error=v,setFeedback:v=>feedback=v,setChildrenSubmitting:v=>submitting=v,setPickupResult:v=>{selection=v;ctx.pickupResult=v;},setPickupManualCode:()=>{},onChildPickup:async id=>({ok:!(id==='a'&&fail),error:'Connection interrupted'}),loadChildrenCheckIns:async()=>{},selectedServiceId:'s',childrenStatusFilter:'open'};
 vm.createContext(ctx);vm.runInContext(body+'\nglobalThis.release=onReleaseVerifiedPickup;',ctx);
 await ctx.release();assert.equal(selection.siblings.length,1);assert.equal(selection.siblings[0].checkinId,'a');assert.match(error,/1 of 2/);assert.equal(feedback,'');assert.equal(submitting,false);
 fail=false;await ctx.release();assert.equal(selection,null);assert.equal(error,'');assert.match(feedback,/^Amy released/);
});

test('family check-in keeps failures selected, prevents double submission and retries only unfinished children',async()=>{
 const source=await fs.readFile(new URL('../../App.js',import.meta.url),'utf8');
 const start=source.indexOf('  const onKioskChildrenCheckIn = async');
 const body=source.slice(start,source.indexOf('  const onReprintPickupLabel',start));
 let selected=['a','b'],fail=true,error='',feedback='',busy=false,calls=[];
 const ctx={t:(k,v)=>Object.keys(v||{}).reduce((s,x)=>s.replace('{'+x+'}',v[x]),k),tk:(k)=>k,kioskRedesignEnabled:false,selectedKioskChildIds:selected,childCheckInBatchInFlight:{current:false},setError:v=>error=v,setFeedback:v=>feedback=v,setChildrenSubmitting:v=>busy=v,setSelectedKioskChildIds:v=>{selected=v;ctx.selectedKioskChildIds=v;},setPickupCodeModal:()=>{},onChildCheckIn:async(id,token,options)=>{calls.push(id);assert.equal(options.batch,true);return id==='a'&&fail?{ok:false,error:'Room full'}:{ok:true,pickup:{childName:id,token:'FAMILY'}};}};
 vm.createContext(ctx);vm.runInContext(body+'\nglobalThis.checkIn=onKioskChildrenCheckIn;',ctx);
 await Promise.all([ctx.checkIn(),ctx.checkIn()]);assert.deepEqual(calls,['a','b']);assert.deepEqual(Array.from(selected),['a']);assert.match(error,/Room full/);assert.equal(busy,false);
 fail=false;await ctx.checkIn();assert.deepEqual(calls,['a','b','a']);assert.equal(selected.length,0);assert.equal(error,'');assert.match(feedback,/1 child/);
});
