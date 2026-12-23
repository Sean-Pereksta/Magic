import { CAMPAIGN_HOUSES } from './data.mjs';
import { castProfile } from './cast.mjs';
const sheets=['lords','peers','rivals'];

// Three four-by-three atlases in canonical House order. Only trusted profiles
// determine the asset and crop, including for restored or remote campaigns.
export function portraitStyle(id,characterId) {
  const profile=castProfile(id,characterId);
  if(!profile)return '';
  const i=CAMPAIGN_HOUSES.findIndex(h=>h.id===id);
  return '--portrait-art:url("./'+sheets[profile.portraitIndex]+'.webp");--portrait-x:'+((i%4)*100/3)+'%;--portrait-y:'+(Math.floor(i/4)*50)+'%;';
}

export function portrait(s,id,classes='') {
  const k=s.kingdoms.find(h=>h.id===id);
  if(!k||!castProfile(id))return '';
  const human=s.controllers?.[id]?.kind==='human';
  const style=human?'':portraitStyle(id,s.cast?.byHouse?.[id]);
  return '<span aria-hidden="true" class="'+classes+(style?' court-face':' court-seal')+'" style=\''+style+'\'>'+(style?'':castProfile(id).sigil)+'</span>';
}
