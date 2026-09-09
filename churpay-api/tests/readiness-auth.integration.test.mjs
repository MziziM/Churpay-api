import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
const enabled=process.env.TEST_READINESS_DB==='1';
if(!enabled) test('readiness DB session tests require disposable localhost database',{skip:true},()=>{});
else {
 const url=new URL(process.env.DATABASE_URL);
 assert.ok(['127.0.0.1','localhost'].includes(url.hostname)&&url.pathname.endsWith('_test'),'Use a disposable localhost *_test database');
 const {db}=await import('../src/db.js');
 const {signUserToken,requireAdmin,requireAuth,verifyRefreshableUserToken,loadValidSessionMember}=await import('../src/auth.js');
 test.after(()=>db.close());
 async function guard(token,fn=requireAuth){let status=200,body=null,allowed=false;const req={headers:{authorization:`Bearer ${token}`}};const res={status(s){status=s;return this;},json(v){body=v;return this;}};await fn(req,res,()=>{allowed=true;});return {status,body,allowed,user:req.user};}
 test('role/password/church/device changes revoke access AND refresh, while ordinary edits do not',async()=>{
  const church=await db.one("insert into churches(name,join_code) values('Readiness test',$1) returning id",['TEST'+crypto.randomBytes(6).toString('hex')]);
  let member;
  try{
   member=await db.one("insert into members(full_name,password_hash,role,church_id) values('Test admin','hash','admin',$1) returning *",[church.id]);
   let token=await signUserToken(member);
   assert.equal((await guard(token,requireAdmin)).allowed,true);
   await db.none("update members set full_name='Updated' where id=$1",[member.id]);
   assert.equal((await guard(token)).allowed,true);
   for(const change of ["role='member'","password_hash='replacement'","church_id=null","account_type='DEVICE'"]){
    await db.none(`update members set ${change} where id=$1`,[member.id]);
    assert.equal((await guard(token)).status,401,change);
    await assert.rejects(signUserToken(member,{expectedSessionVersion:verifyRefreshableUserToken(token).sessionVersion}),{code:'SESSION_REVOKED'});
    assert.equal(await loadValidSessionMember(verifyRefreshableUserToken(token)),null,change);
    token=await signUserToken(member);
    assert.equal((await guard(token)).allowed,true);
   }
   assert.equal((await guard(token,requireAdmin)).status,403);
   await db.none('update members set session_version=session_version+1 where id=$1',[member.id]);
   assert.equal((await guard(token)).status,401);
  }finally{if(member)await db.none('delete from members where id=$1',[member.id]);await db.none('delete from churches where id=$1',[church.id]);}
 });
}
