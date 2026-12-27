import {illustrate} from './vignettes.mjs';
import {adventureArt,decorationArt} from './adventure-art.mjs';
import {routeView} from './trail-routes.mjs';
import {worldForecast,currentWorldEvent,worldGuardianView} from './world-events.mjs';
import {journalView,sanctuaryView,campMoments,merchantOffers} from './adventure-life.mjs';
import {teamTechniques} from './team-techniques.mjs';
import {landArt} from './lands-art.mjs';
import {SPECIES} from './data.mjs';

const esc=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const number=value=>Math.floor(Math.max(0,Number(value)||0)).toLocaleString();
const feet=value=>number(Math.ceil(Math.max(0,value)/.3048));
const art=(key,options={})=>illustrate(key,adventureArt(key,options));
const button=(action,label,{id,disabled=false,primary=false,extra=''}={})=>`<button type="button" ${primary?'class="primary"':''} data-action="${action}" ${id!==undefined?`data-id="${esc(id)}"`:''} ${disabled?'disabled':''} ${extra}>${label}</button>`;
const date=(timestamp,options={})=>new Intl.DateTimeFormat(undefined,options).format(new Date(timestamp));
const day=timestamp=>date(timestamp,{weekday:'short',month:'short',day:'numeric'});
const precise=timestamp=>date(timestamp,{year:'numeric',month:'short',day:'numeric',hour:'numeric',minute:'2-digit',timeZoneName:'short'});
const time=timestamp=>date(timestamp,{hour:'numeric',minute:'2-digit',timeZoneName:'short'});
const zone=()=>Intl.DateTimeFormat().resolvedOptions().timeZone||'Your device’s local time zone';
const progress=row=>{
 const target=Math.max(1,Number(row.target)||1),current=Math.min(target,Math.max(0,Number(row.current)||0));
 return `<div class="adv-progress-label"><span>${number(current)} / ${number(target)} ${esc(row.unit||'')}</span><b>${row.claimed?'Keepsake collected':row.complete?'Ready to collect':`${Math.floor(current/target*100)}%`}</b></div><div class="adv-progress" role="progressbar" aria-label="${esc(row.name)}" aria-valuemin="0" aria-valuemax="${target}" aria-valuenow="${current}"><i style="width:${current/target*100}%"></i></div>`;
};
function eventConnection(event){
 if(!event)return '';
 return `<span class="adv-event-connection">${esc(event.name)} · ${esc(event.effect)}</span>`;
}
export function renderRouteChoices(s,{now=Date.now()}={}){
 const view=routeView(s),event=currentWorldEvent(now);
 if(view.selected)return `<section class="adv-route-current" aria-label="Selected trail"><div class="adv-route-current-art">${art(view.selected.art)}</div><div><span class="adv-kicker">YOUR CHOSEN TRAIL</span><h3>${esc(view.selected.name)}</h3><p>${esc(view.selected.benefit)}</p><small>${feet(view.remainingMeters)} ft to the next camp · choice saved</small>${event?`<button type="button" class="adv-link" data-action="adventure-forecast">${esc(event.name)} is active →</button>`:''}</div><details class="adv-route-details"><summary>Trail details</summary><p>${esc(view.selected.description)}</p><p><b>Consider:</b> ${esc(view.selected.risk)}</p><p>Choose again at your next camp. All walking remains on the safe route you choose in the real world.</p></details></section>`;
 if(!view.canChoose)return '';
 const perks={'berry-grove':'+1 fruit per fruit find','ancient-ruins':'Extra charm materials','misty-canopy':'Higher rare encounter odds'};
 return `<section class="adv-routes pt-routes" aria-labelledby="adv-route-title">
  <div class="adv-section-heading"><div><span class="adv-kicker">ONE BONUS · YOUR CHOICE</span><h3 id="adv-route-title">Choose a trail bonus</h3></div></div>
  <p class="adv-intro">Walk any safe route to earn it.</p>
  <div class="adv-route-grid">${view.options.map(row=>`<article class="adv-route-card">
   <button type="button" data-action="adventure-route" data-id="${esc(row.id)}" class="pt-route-option" aria-label="Take ${esc(row.name)}. ${esc(row.benefit)} ${esc(row.risk)}">
    <span class="adv-route-art">${art(row.art)}</span>
    <span class="pt-perk"><strong>${esc(row.name)}</strong><small>${esc(perks[row.id]||row.benefit)}</small></span>
    <b aria-hidden="true">›</b>
   </button></article>`).join('')}
  </div>
  <details class="pt-route-about"><summary>Compare rewards and risks</summary>
   ${view.options.map(row=>`<article><h4>${esc(row.name)}</h4>
    <p>${esc(row.description)}</p><p class="adv-benefit"><b>Find:</b> ${esc(row.benefit)}</p>
    <p class="adv-risk"><b>Consider:</b> ${esc(row.risk)}</p></article>`).join('')}
   <p class="adv-footnote">Your choice is saved until your next camp. You can walk in any safe direction.</p>
  </details>
  ${event?`<button type="button" class="adv-route-event" data-action="adventure-forecast">${eventConnection(event)}<span>View forecast →</span></button>`:''}
 </section>`;
}
export function renderWorldBanner(s,{now=Date.now()}={}){
 const forecast=worldForecast(now),event=forecast.current||forecast.events[0];
 if(!event)return `<button type="button" class="adv-world-banner" data-action="adventure-forecast"><span><span class="adv-kicker">WORLD FORECAST</span><strong>Event timing unavailable</strong><small>Check your device clock to confirm the calendar.</small></span><b aria-hidden="true">→</b></button>`;
 const active=!!forecast.current;
 return `<button type="button" class="adv-world-banner ${active?'is-active':''}" data-action="adventure-forecast" aria-label="Open World Forecast. ${active?'Active now':'Coming up'}: ${esc(event.name)}"><span class="adv-banner-art">${art(event.art,{decorative:true})}</span><span class="adv-banner-copy"><span class="adv-kicker">${active?'HAPPENING NOW':'ON THE HORIZON'}</span><strong>${esc(event.name)}</strong><small>${active?`Until ${esc(day(event.endsAt))}, ${esc(time(event.endsAt))}`:`${esc(day(event.startsAt))} · ${esc(time(event.startsAt))}`}</small></span><span class="adv-banner-arrow" aria-hidden="true">→</span></button>`;
}
function quietPeriod(startsAt,endsAt){
 if(endsAt<=startsAt)return '';
 return `<li class="adv-quiet"><span aria-hidden="true">❧</span><p><strong>A quiet stretch</strong><small>${esc(precise(startsAt))} – ${esc(precise(endsAt))}</small><span>The ordinary trail has plenty to discover.</span></p></li>`;
}
export function renderForecast(s,{now=Date.now()}={}){
 const forecast=worldForecast(now),guardian=worldGuardianView(s,now);let previousEnd=now;
 const timeline=forecast.events.map(event=>{
  const gap=event.startsAt>previousEnd?quietPeriod(previousEnd,event.startsAt):'';previousEnd=event.endsAt;
  const challenge=event.active&&event.type==='guardian-stirring'?`<div class="adv-guardian-action">${button('adventure-guardian',guardian.claimed?'Reward collected':'Meet the Bloomwatch Guardian',{disabled:!guardian.canChallenge,primary:true})}${guardian.reason?`<small>${esc(guardian.reason)}</small>`:''}</div>`:'';
  return `${gap}<li class="adv-forecast-entry ${event.active?'is-active':''}"><div class="adv-forecast-date"><span>${event.active?'ACTIVE NOW':esc(day(event.startsAt))}</span><span class="adv-event-pill">${event.active?'Enjoy it today':'Coming up'}</span></div><article><div class="adv-forecast-art">${art(event.art)}</div><div class="adv-forecast-copy"><h3>${esc(event.name)}</h3><p>${esc(event.description)}</p><dl class="adv-event-facts"><div><dt>Starts</dt><dd><time datetime="${new Date(event.startsAt).toISOString()}">${esc(precise(event.startsAt))}</time></dd></div><div><dt>Ends</dt><dd><time datetime="${new Date(event.endsAt).toISOString()}">${esc(precise(event.endsAt))}</time></dd></div><div><dt>Where</dt><dd>${esc(event.location)}</dd></div></dl><p class="adv-event-effect">${esc(event.effect)}</p><p class="adv-footnote">${esc(event.condition)}</p>${challenge}</div></article></li>`;
 }).join('');
 return `<section class="adv-forecast"><header class="adv-dialog-heading"><span class="adv-kicker">THE WORLD HAS ITS OWN LITTLE RHYTHM</span><h2>World Forecast</h2><p>Special days to look forward to. Plenty of quiet days in between.</p></header><div class="adv-calendar-note"><strong>Next 21 days · ${esc(zone())}</strong><p>All dates and times use your device’s local time zone. Events are optional, repeat regularly, and never hold essential progress.</p><small>${esc(forecast.source)}${forecast.confirmed?' · no refresh required.':''}</small></div>${forecast.confirmed?`<ol class="adv-forecast-timeline">${timeline}</ol>`:'<p role="status">Event timing cannot be confirmed. Set your device clock and reopen the forecast.</p>'}<details class="adv-event-policy"><summary>When bonuses apply</summary><p>${esc(forecast.policy)}</p><p>Events begin at the displayed start time and end at the displayed end time. The forecast and gameplay share this calendar.</p></details></section>`;
}
export function renderTrackedJournalGoal(s){
 const row=journalView(s).trackedGoal;
 return row?`<section class="adv-followed-goal"><div class="adv-followed-art">${art(row.artKey,{decorative:true})}</div><div><span class="adv-kicker">YOUR JOURNAL GOAL</span><strong>${esc(row.name)}</strong>${progress(row)}</div>${button('adventure-journal',row.complete?'Collect →':'View →')}</section>`:'';
}
export function renderAdventureJournal(s){
 const view=journalView(s),regions=view.regions.filter(row=>row.discovered);
 return `<section class="adv-journal"><header class="adv-dialog-heading"><span class="adv-kicker">LITTLE MOMENTS. A GROWING STORY.</span><h2>Your trail journal</h2><p>Every companion, discovery and familiar path is part of your adventure.</p></header><div class="adv-journal-stats">${[[regions.length,'regions explored'],[view.companions.encountered,'species encountered'],[view.companions.owned,'species befriended'],[view.guardians,'guardian victories'],[view.expeditions,'expeditions begun'],[view.discoveries,'trail discoveries']].map(([n,label])=>`<div><strong>${number(n)}</strong><span>${label}</span></div>`).join('')}</div><div class="adv-section-heading"><div><span class="adv-kicker">SOMETHING TO TRY NEXT</span><h3>Follow a little curiosity</h3></div>${button('adventure-forecast','World Forecast →')}</div><p class="adv-intro">Choose one optional goal to follow. Your earlier adventures already count; keepsakes are yours to display whenever you like.</p><div class="adv-goals">${view.goals.map(row=>`<article class="adv-goal ${row.tracked?'is-tracked':''} ${row.claimed?'is-claimed':''}"><div class="adv-goal-art">${art(row.artKey)}</div><div><span class="adv-kicker">${row.claimed?'A MEMORY TO KEEP':row.tracked?'FOLLOWING THIS GOAL':'OPTIONAL JOURNAL GOAL'}</span><h4>${esc(row.name)}</h4><p>${esc(row.description)}</p>${progress(row)}<p class="adv-goal-reward">Keepsake: <strong>${esc(row.rewardText)}</strong></p><div class="adv-actions">${button('adventure-goal-track',row.tracked?'Stop following':'Follow goal',{id:row.tracked?'':row.id,disabled:row.claimed,extra:`aria-pressed="${row.tracked}"`})}${button('adventure-goal-claim',row.claimed?'Collected':'Collect keepsake',{id:row.id,disabled:!row.complete||row.claimed,primary:true})}</div></div></article>`).join('')}</div><h3 class="adv-subheading">Pages from the world</h3><div class="adv-region-journal">${view.regions.map(row=>`<article class="adv-region-entry ${row.discovered?'':'is-undiscovered'}"><div>${landArt(row.id,{uid:`journal-${row.id}`,compact:true})}${!row.discovered?'<span class="adv-undiscovered-label">Still to discover</span>':''}</div><h4>${esc(row.name)}</h4><p>${row.discovered?`${(row.distance/1000).toLocaleString(undefined,{maximumFractionDigits:2})} km explored${row.guardianDefeated?' · Guardian defeated':''}`:'A future page in your story'}</p>${row.discovered?button('lands-preview','Revisit this land →',{id:row.id}):''}</article>`).join('')}</div><details class="adv-journal-log"><summary>Recent trail moments</summary><ol>${[...(s.log||[])].reverse().map(line=>`<li>${esc(line)}</li>`).join('')||'<li>Your next walk begins the story.</li>'}</ol></details></section>`;
}
export function renderCampMoments(s,{now=Date.now()}={}){
 const event=currentWorldEvent(now),options={now,activeEvent:event},moments=campMoments(s,options),visitor=event?.type==='traveling-merchant';
 return `<section class="adv-camp"><div class="adv-section-heading"><div><span class="adv-kicker">PUT YOUR PACK DOWN FOR A MOMENT</span><h3>A little time around the fire</h3></div></div><p class="adv-intro">Share one meal or study moment at this camp. Your usual recovery and Pack controls remain above.</p><div class="adv-camp-grid">${moments.filter(row=>row.id!=='merchant'||visitor).map(row=>`<article class="adv-camp-card ${row.used?'is-used':''}"><div class="adv-camp-art">${art(row.artKey)}</div><div class="adv-camp-copy"><h4>${esc(row.name)}</h4><p>${esc(row.description)}</p>${button('adventure-camp',row.used?'Moment shared':row.id==='pack'?'Open Pack':row.id==='merchant'?'Meet the visitor':row.name,{id:row.id,disabled:!row.available,primary:row.available})}${row.reason?`<small>${esc(row.reason)}</small>`:''}</div></article>`).join('')}</div>${s.run?.camp?.adventureMessage?`<div class="adv-camp-memory" role="status"><strong>A moment to take with you</strong><p>${esc(s.run.camp.adventureMessage)}</p></div>`:''}${visitor?renderMerchantOffers(s,options):`<button type="button" class="adv-camp-forecast" data-action="adventure-forecast">A traveling merchant visits from time to time. Check the forecast →</button>`}</section>`;
}
export function renderMerchantOffers(s,{now=Date.now(),activeEvent=currentWorldEvent(now)}={}){
 const rows=merchantOffers(s,{now,activeEvent});
 return `<section class="adv-merchant" aria-label="Traveling Merchant trades"><div class="adv-section-heading"><div><span class="adv-kicker">THE CART IS OPEN</span><h3>A visitor’s small collection</h3></div><span>${number(s.run?.fruit)} fruit in your pack</span></div><p class="adv-intro">Each trade is available once per event, per expedition. Trades close when the event ends.</p><div class="adv-merchant-offers">${rows.map(row=>`<article><h4>${esc(row.name)}</h4><p>${esc(row.description)}</p>${button('adventure-merchant-trade',row.claimed?'Already traded':`Trade ${number(row.fruit)} fruit`,{id:row.id,disabled:!row.available,primary:row.available})}${row.reason?`<small>${esc(row.reason)}</small>`:''}</article>`).join('')}</div></section>`;
}
export function renderSanctuaryHome(s,{portrait=()=>'',reducedMotion=false}={}){
 const view=sanctuaryView(s),area=view.activeArea,owned=view.decorations.filter(row=>row.owned);
 return `<section class="adv-sanctuary"><header class="adv-section-heading"><div><span class="adv-kicker">SOMEWHERE TO COME HOME TO</span><h2>${esc(area.name)}</h2></div>${button('adventure-journal','Journal keepsakes →')}</header><div class="adv-home-scene ${reducedMotion?'is-still':''}" data-area="${area.id}" aria-label="Your personalized sanctuary">${art(area.artKey)}<div class="adv-home-decorations">${view.slots.map(slot=>`<span class="adv-home-slot adv-home-slot-${slot.id}" ${slot.decoration?`title="${esc(slot.decoration.name)}"`:''}>${slot.decoration?decorationArt(slot.decoration.id):''}</span>`).join('')}</div><div class="adv-home-monkeys">${view.monkeys.map((p,index)=>`<button type="button" class="adv-home-monkey" style="--friend-index:${index}" data-action="monkey-actions" data-id="${esc(p.id)}" aria-label="Visit ${esc(p.nickname||SPECIES[p.species]?.name||'companion')}">${portrait(p,{state:p.hp>0?'idle':'knockout',reducedMotion})}<span>${esc(p.nickname||SPECIES[p.species]?.name||'Companion')}</span></button>`).join('')}</div></div><p class="adv-intro">Your favorites and companions have room to relax. Arrange a few keepsakes, or simply enjoy being home. No upkeep needed.</p><div class="adv-area-options">${view.areas.map(row=>button('adventure-sanctuary-area',`<strong>${esc(row.name)}${row.selected?' · Here':''}</strong><small>${esc(row.description)}</small>`,{id:row.id,disabled:!row.unlocked,extra:`aria-pressed="${row.selected}"`})).join('')}</div><details class="adv-decorate"><summary>Make it your own <span>${owned.length} owned keepsakes</span></summary><div class="adv-display-spots">${view.slots.map(slot=>`<div><strong>${esc(slot.id[0].toUpperCase()+slot.id.slice(1))} display</strong><span>${slot.decoration?esc(slot.decoration.name):'A little space for a keepsake'}</span>${slot.decoration?button('adventure-decoration-clear','Clear spot',{extra:`data-slot="${slot.id}"`}):''}</div>`).join('')}</div><div class="adv-decoration-list">${view.decorations.map(row=>`<article class="adv-decoration ${row.owned?'':'is-locked'}"><div>${decorationArt(row.id)}</div><section><h4>${esc(row.name)}</h4><p>${esc(row.description)}</p>${row.owned?`<div class="adv-decoration-actions" aria-label="Place ${esc(row.name)}">${view.slots.map(slot=>button('adventure-decoration-place',row.slot===slot.id?`${slot.id} · placed`:slot.id,{id:row.id,extra:`data-slot="${slot.id}" aria-pressed="${row.slot===slot.id}" aria-label="Place ${esc(row.name)} in ${slot.id} spot"`})).join('')}</div>`:'<small>Earn through your trail journal</small>'}</section></article>`).join('')}</div></details></section>`;
}
export function renderTeamTechniques(s){
 const rows=teamTechniques(s),ready=rows.filter(row=>row.ready).length;
 return `<details class="adv-team-techniques" ${ready?'open':''}><summary><span>Team techniques <small>${ready?`${ready} ready`:'Optional combinations'}</small></span><b aria-hidden="true">✦</b></summary><p class="adv-intro">A little preparation gives a teammate a special moment. Ordinary moves remain useful; each combination uses your normal turn.</p><div class="adv-technique-grid">${rows.map(row=>`<article class="adv-technique ${row.ready?'is-ready':''}"><div class="adv-technique-art">${art(row.artKey)}</div><div><span class="adv-kicker">${row.used?'ALREADY SHARED':row.ready?'YOUR TEAM IS READY':'SET UP TOGETHER'}</span><h4>${esc(row.name)}</h4><p>${esc(row.description)}</p><p class="adv-technique-setup"><b>How:</b> ${esc(row.setup)}</p><p><b>Effect:</b> ${esc(row.effect)}</p><small>${esc(row.costText)}</small>${row.ready&&row.helperName?`<p class="adv-technique-helper">${esc(row.helperName)} is ready to help.</p>`:''}${button('adventure-technique',row.used?'Used this battle':row.ready?`Use ${esc(row.name)}`:'Prepare this technique',{id:row.id,disabled:!row.ready,primary:row.ready})}${!row.ready&&row.reason?`<small>${esc(row.reason)}</small>`:''}</div></article>`).join('')}</div></details>`;
}
export function renderTeamTechniqueFeedback(s){
 const row=s.run?.lastTeamTechnique;if(!row||s.run?.battle&&row.battleId!==s.run.battle.id)return '';
 return `<div class="adv-technique-feedback adv-technique-effect-${esc(row.id)}" role="status"><div class="adv-technique-feedback-art">${art(row.artKey)}</div><div><span class="adv-kicker">BETTER TOGETHER · ROUND ${number(row.round)}</span><strong>${esc(row.name)}!</strong><p>${esc(row.effect)}</p></div></div>`;
}
export function renderEventAtmosphere(s,{now=Date.now()}={}){
 const event=currentWorldEvent(now);if(!event)return '';
 const type=event.type,petals=type==='fruit-bloom',winds=type==='essence-winds';
 if(!petals&&!winds&&type!=='monkey-migration')return `<span class="adv-atmosphere-marker adv-atmosphere-${esc(type)}" aria-hidden="true">${type==='guardian-stirring'?'✦':'❧'}</span>`;
 return `<svg class="adv-atmosphere adv-atmosphere-${esc(type)}" viewBox="0 0 600 340" aria-hidden="true" focusable="false">${petals?Array.from({length:9},(_,i)=>`<g class="adv-drifting-petal" style="--petal-delay:${-i*1.3}s" transform="translate(${37+i*65} ${33+(i%3)*74})"><path d="M0 0Q-12-15-19-5Q-14 12 0 0Z" fill="${i%2?'#f2bdab':'#f5d99c'}" opacity=".8"/></g>`).join(''):winds?'<path class="adv-wind-ribbon" d="M-10 81Q110 37 212 98T410 77 610 110M-10 107Q110 63 212 124T410 103 610 136" fill="none" stroke="#e2eed3" stroke-width="5" opacity=".45"/>':'<path d="M25 45Q68 73 110 44M81 58l9 10m-34-6 7 8M491 45q42 28 84 0" fill="none" stroke="#b9d0a4" stroke-width="5" stroke-linecap="round" opacity=".7"/>'}</svg>`;
}
