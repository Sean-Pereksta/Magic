'use strict';
// Run after deploying the restrictive rules. No credentials or names in output.
// Resumable, idempotent and read-only by default. Writes are paged by document ID.
async function prepareProfiles({db,apply=false,pageSize=150}) {
  const {FieldValue,FieldPath}=require('firebase-admin/firestore');
  const summary={profiles:0,credentials:0,reservations:0,linked:0,legacyRatings:0,applied:apply};
  const firstRelease=!(await db.doc('hubConfig/profilesV2').get()).exists;
  let last;
  const query=db.collection('users').orderBy(FieldPath.documentId()).limit(pageSize);
  for(;;){
    const page=await (last?query.startAfter(last):query).get();
    if(!page.size)break;
    const names=await db.getAll(...page.docs.map(s=>db.collection('factionForgeNames').doc(s.id)));
    const batch=db.batch(),reserved=new Set();
    for (const [i,snapshot] of page.docs.entries()){
      summary.profiles++;
      const data=snapshot.data(),id=snapshot.id,binding=names[i].data();
      const {password,passwordHash,email,chatAuthUid,...clean}=data;
      if(password!==undefined||passwordHash!==undefined)summary.credentials++;
      if(binding?.verified===true && binding.uid){
        clean.chatAuthUid=binding.uid;
        clean.username=id;
        summary.linked++;
      } else if(password!==undefined&&!clean.username)clean.username=id;
      // Before this release, clients could write arbitrary ranked fields.
      // Keep an Admin-only copy for review, never seed new ladders from them.
      const archive=firstRelease&&data.ranked!==undefined;
      if(archive)summary.legacyRatings++;
      if(apply && (archive||password!==undefined||passwordHash!==undefined||email!==undefined||
        clean.chatAuthUid!==chatAuthUid||clean.username!==data.username)){
        const patch={password:FieldValue.delete(),passwordHash:FieldValue.delete(),email:FieldValue.delete(),
          chatAuthUid:clean.chatAuthUid??FieldValue.delete()};
        if(clean.username!==data.username)patch.username=clean.username;
        if(archive){
          batch.create(db.collection('hubLegacyRatings').doc(id),{ranked:data.ranked});
          patch.ranked=FieldValue.delete();
        }
        batch.update(snapshot.ref,patch,{lastUpdateTime:snapshot.updateTime});
      }
      const lower=id.trim().toLowerCase();
      if(/^[a-z][a-z0-9_]{2,23}$/.test(lower)&&!reserved.has(lower)){
        reserved.add(lower);summary.reservations++;
        if(apply)batch.set(db.collection('hubHandles').doc(lower),{reserved:true},{merge:true});
      }
    }
    if(apply)await batch.commit();
    last=page.docs.at(-1);
  }
  if(apply)await db.doc('hubConfig/profilesV2').set({ready:true,preparedAt:Date.now()});
  return summary;
}
module.exports={prepareProfiles};
if(require.main===module){
  const admin=require('firebase-admin');
  const args=process.argv.slice(2);
  if(args.length&&args.join(' ')!=='--apply bible-game-246c0')throw Error('Expected --apply bible-game-246c0 or no arguments for a dry run.');
  admin.initializeApp({projectId:'bible-game-246c0',credential:admin.credential.applicationDefault()});
  prepareProfiles({db:admin.firestore(),apply:args.length>0}).then(console.log).catch(e=>{
    console.error('Profile preparation failed. Resolve the error and rerun.',e.code||'');process.exitCode=1;
  });
}
