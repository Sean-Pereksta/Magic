import { atWar, treaty, alive } from './core.mjs';
import { court, isHumanHouse } from './house-control.mjs';
import { storyById } from './stories.mjs';

// A letter is a narration of one existing notice, never a fresh diplomatic
// turn. Derive the same identity from the seat projection and the host state.
export function letterVersion(s,actor,id,m) {
  if(!m?.dispatch||m.role!=='ruler'||m.voiced||m.source==='gemini'||m.turn!==s.turn||
    m.dispatch.recipientHouseId!==actor||m.dispatch.speakerHouseId!==id||
    isHumanHouse(s,id)||!alive(s,id)||!alive(s,actor)||s.outcome)return null;
  const incident=m.storyId?storyById(s,actor,id,m.storyId):null;
  if(m.storyId&&!incident)return null;
  return JSON.stringify([s.turn,actor,id,m.kind,m.dispatch.text,m.storyId,incident?.text,
    atWar(s,actor,id),!!treaty(s,actor,id,'alliance'),m.proposal||null]);
}
export function pendingLetter(s,actor,id,version){
  if(typeof version!=='string'||!version||version.length>4800)return null;
  return court(s,actor).conversations[id]?.find(m=>letterVersion(s,actor,id,m)===version)||null;
}
export function deliverLetter(entry,reply){
  entry.voiced=true;
  entry.source='gemini';
  entry.fact=entry.text;
  entry.text=reply;
  delete entry.voiceFailed;
  delete entry.voiceDiagnostic;
}
