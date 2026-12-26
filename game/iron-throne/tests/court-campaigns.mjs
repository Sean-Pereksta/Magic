// Run separately from node --test. The arguments are the zero-based first
// scenario, number of scenarios, and maximum number of turns. Results are
// JSON lines so a long run can be divided among independent test machines.
import assert from 'node:assert/strict';
import { createGame, parseSave, atWar, alive } from '../core.mjs';
import { foundCity, foundAIKingdoms, planFoundings } from '../founding.mjs';
import { chooseRoyalDecree } from '../opening.mjs';
import { endTurn } from '../diplomacy.mjs';
import { pairKey, validatePost } from '../court-post.mjs';
import { proposeCooperation, respondCooperation } from '../strategic-diplomacy.mjs';
import { validateNaval } from '../naval.mjs';

const first=Number(process.argv[2]||0),count=Number(process.argv[3]||1),turns=Number(process.argv[4]||100);
const sizes=[6,8,10,12];
const pacts=(s,t)=>t.type==='alliance'&&t.expires>s.turn;
for(let index=first;index<first+count;index++){
  const houses=sizes[index%4],seed=4799+index*73;
  const s=createGame(seed,'random',houses,'medium'),capital=planFoundings(s)[0].capital;
  assert(foundCity(s,'ashen',capital).ok&&foundAIKingdoms(s).ok);
  chooseRoyalDecree(s,'ashen','prosperity');
  // Alternate untouched realms and peaceful controls with two opening pacts.
  // Ratify them through the ordinary game commands, without injecting anger,
  // missing supplies, a plot, an attack order or any advantage in combat.
  const alliedControl=Math.floor(index/4)%2===1;
  if(alliedControl)for(const [from,to] of [['vesper','ashen'],['wintermere','thornwall']]){
    const proposal=proposeCooperation(s,from,to,'alliance');
    assert(proposal&&respondCooperation(s,to,proposal.id,'accept').ok);
  }
  const pairs=new Map(),subjects=new Map(),breaches=[],started=Date.now();
  const summary={index,seed,houses,alliedControl,turns:0,alliedTurns:0,rulerTurns:0,
    ordinary:0,ordinaryReplies:0,business:0,petitions:0,repeats:0,breaches};
  for(let i=0;i<turns&&!s.outcome;i++){
    const now=s.turn,alliances=s.treaties.filter(t=>pacts(s,t));
    summary.alliedTurns+=alliances.length;
    summary.rulerTurns+=s.kingdoms.filter(k=>k.id!=='ashen'&&alive(s,k.id)).length;
    endTurn(s);
    assert.equal(s.turn,now+1);
    summary.turns++;
    validatePost(s);
    // A long order can cross an uncharted river mouth several turns later.
    // Catch the original bad order even if it gets cancelled before a save.
    validateNaval(s);
    const mail=s.cooperation.mail;
    for(const {parties:[a,b]} of alliances){
      if(!atWar(s,a,b))continue;
      const proof=mail.schemes.find(p=>p.closed===now&&p.stage==='breach'&&pairKey(p.actor,p.target)===pairKey(a,b));
      assert(proof?.causes.length&&proof.warned>proof.started&&proof.warned+2<=now,'Missing evidence for '+a+' and '+b+' at '+now);
      breaches.push({a,b,turn:now,appeal:proof.started,warning:proof.warned});
    }
    summary.petitions+=mail.schemes.filter(p=>p.started===now).length;
    const casual=mail.threads.filter(t=>t.kind==='social'&&t.created===now);
    assert(casual.length<=2&&new Set(casual.map(t=>t.from)).size===casual.length);
    summary.ordinary+=casual.length;
    summary.ordinaryReplies+=mail.threads.filter(t=>t.kind==='social'&&t.updated===now&&t.created<now).length;
    summary.business+=mail.threads.filter(t=>t.kind==='business'&&t.created===now).length;
    for(const t of casual){
      const key=pairKey(t.from,t.to);
      if(now-(pairs.get(key)??-100)<8)summary.repeats++;
      pairs.set(key,now);
      for(const who of [t.from,t.to]){
        const subject=who+':'+t.cause;
        if(now-(subjects.get(subject)??-100)<20)summary.repeats++;
        subjects.set(subject,now);
      }
    }
    if((i+1)%10===0)console.error('Scenario',index,'turn',now,'seconds',Math.round((Date.now()-started)/1000));
    if((i+1)%10===0||s.outcome||i+1===turns)parseSave(JSON.stringify(s));
  }
  assert.equal(summary.repeats,0);
  console.log(JSON.stringify({...summary,ended:!!s.outcome,ms:Date.now()-started}));
}
