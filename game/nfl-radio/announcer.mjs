import {stat} from './player-stats.mjs';
import {spokenDown} from './play-formatter.mjs';

export const STYLES={
  normal:['Professional','Clear, even-paced play calls.'],
  excited:['Excited','More energy on big gains, sacks and scores.'],
  conversational:['Conversational','A relaxed recap of each play.'],
  analytical:['Analytical','Adds player totals when reported.'],
  fantasy:['Fantasy','Includes current estimated fantasy totals.'],
  brief:['Brief','Short calls without the opening down and distance.'],
  dramatic:['Dramatic','Builds emphasis on high-stakes plays.']
};
export const GAME_ALERTS={
  score:'Score changes',lead:'Lead changes',quarter:'Quarter endings',half:'Halftime',
  two:'Two-minute warnings',overtime:'Overtime',final:'Final scores',close:'Close finishes',
  red:'Red zone entries',winning:'Potential go-ahead drives'
};
export const PLAYER_ALERTS={
  milestone:'Yardage milestones',fantasy:'Every 10 fantasy points',negative:'Fantasy point drops',injury:'Reported injuries'
};
export const PRESETS={
  minimal:['Minimal','Final scores only.','scores',[],['final'],0],
  occasional:['Occasional','Touchdowns, lead changes and finals.','touchdowns',[],['lead','final'],0],
  balanced:['Balanced','Scores, turnovers, big gains and five-minute score checks.','every',['scoring','turnover','explosive'],['half','final'],5],
  frequent:['Frequent','Key plays, conversions and close games. Scores every three minutes.','every',['scoring','turnover','explosive','third','fourth','sack'],['red','close','winning','two','half','final'],3],
  everything:['Everything','Every play and all available game and player alerts.','every',[],[...Object.keys(GAME_ALERTS),...Object.keys(PLAYER_ALERTS)],5],
  custom:['Custom','Choose individual alerts and score reminders below.']
};

export function applyPreset(settings,preset){
  if(!Object.hasOwn(PRESETS,preset))return;
  settings.preset=preset;
  if(preset==='custom')return;
  const [,,mode,types,alerts,minutes]=PRESETS[preset];
  Object.assign(settings,{mode,playTypes:[...types],alerts:[...alerts],scoreIntervalMinutes:minutes});
}

// Only vary simple, positively identified clauses. All penalties, reviews, returns,
// negations and unfamiliar plays retain the formatter's original details.
export function commentary(entry,{style='normal',variant=0,stats=[],points=()=>null,summary}={}){
  const down=spokenDown(entry.raw);
  const prefix=down&&entry.text.startsWith(down+'. ')?down+'. ':'';
  let call=entry.text.slice(prefix.length);
  const safe=!/penalty|no play|reversed|overturned|review|challenge|lateral|fumble|return|intercept|incomplete|conversion|no touchdown/i.test(call);
  const pick=choices=>choices[Math.abs(variant)%choices.length];
  if(safe){
    const pass=call.match(/^(.+?) finds (.+?)( for (?:a loss of )?\d+ yards?| for no gain)(.*)$/);
    if(pass){
      const [,from,to,gain,tail]=pass;
      call=pick([
        call,
        from+' connects with '+to+gain+tail,
        'Complete from '+from+' to '+to+gain+tail,
        from+' gets it to '+to+gain+tail,
        'A completion from '+from+' to '+to+gain+tail
      ]);
    }else if(entry.kind==='run'||entry.kind==='touchdown'){
      call=call.replace(/ runs /,pick([' runs ',' carries ',' rushes ',' takes it ']));
    }else if(entry.kind==='sack'){
      call=call.replace(' is sacked',pick([' is sacked',' goes down on a sack',' is brought down on a sack']));
    }else if(entry.kind==='field-goal'){
      call=call.replace(' makes a ',pick([' makes a ',' hits a ',' converts a ']));
    }else if(entry.kind==='punt'){
      call=call.replace(' punts ',pick([' punts ',' gets off a punt of ',' sends a punt ']));
    }
  }
  if(style==='brief')return call;
  if(style==='conversational'&&safe&&entry.yards===0)call=call.replace(' for no gain.', '. No gain on that one.');
  if(style==='dramatic'&&safe&&entry.touchdown)call=call.replace(/(.+) — touchdown([^!]*)!(.*)$/,'Touchdown$2! $1.$3');
  if(safe&&entry.important&&style==='excited'){
    call=call.replace(/\.$/,'!');
    if(entry.yards>=20)call=pick(['Big gain! ','What a pickup! ','A big play here! '])+call;
  }
  if(style==='conversational'&&safe&&entry.firstDown)call=call.replace(' and a first down.',pick(['. That moves the chains.','. Good for a first down.','. A fresh set of downs.']));
  if(style==='dramatic'&&entry.important&&safe)call=call.replace(/ — touchdown/,'. Touchdown').replace(/\.$/,'!');
  if(style==='analytical'||style==='fantasy'){
    const context=[];
    for(const row of stats){
      if(!row.hasStats||!entry.playerIds?.includes(row.id)||!call.includes(row.name))continue;
      if(style==='fantasy'){
        const total=points(row);
        if(Number.isFinite(total))context.push(row.name+' has an estimated '+total+' fantasy points.');
      }else{
        const role=entry.result?.runner===row.name?'rushing':entry.result?.passer===row.name?'passing':entry.result?.receiver===row.name?'receiving':'';
        const category=role&&stat(row,role,'YDS')!==null?role:['receiving','rushing','passing'].find(c=>stat(row,c,'YDS')!==null);
        if(category){
          const rec=category==='receiving'?stat(row,category,'REC'):null;
          context.push(row.name+' now has '+(rec===null?'':rec+' '+(rec===1?'catch':'catches')+' and ')+stat(row,category,'YDS')+' '+category+' yards.');
        }
      }
      if(context.length===2)break;
    }
    if(context.length)call+=' '+context.join(' ');
  }
  if(['analytical','conversational','dramatic'].includes(style)){
    const context=scoringContext(entry,summary);
    if(context)call+=' '+context;
  }
  return prefix+call;
}

// Only credit a change of lead after matching the actual scoring play ID.
// Cumulative scores must reconcile from 0–0, including the score on this play.
export function scoringContext(entry,summary){
  const id=entry.raw?.id;
  if(!id||!Array.isArray(summary?.scoringPlays))return '';
  let home=0,away=0;
  const led=new Set();
  for(const play of summary.scoringPlays){
    const h=numeric(play.homeScore),a=numeric(play.awayScore),points=numeric(play.scoreValue);
    if(h===null||a===null||h<home||a<away||h>home&&a>away||!points||h-home+a-away!==points)return '';
    const side=h>a?'home':a>h?'away':'';
    if(String(play.id)===String(id)){
      const team=teamName(play);
      if(!team)return '';
      if(!side)return 'The score is tied at '+a+'.';
      const previous=home>away?'home':away>home?'away':'';
      if(previous!==side)return led.has(side)?'Back in front, '+team+'.':'First lead of the game for '+team+'.';
      const drives=summary.drives?.previous;
      if(!Array.isArray(drives)||!play.team?.id)return '';
      const driveIndex=drives.findIndex(d=>d.plays?.some(p=>String(p.id)===String(id)));
      if(driveIndex<2)return '';
      const possession=drives.slice(0,driveIndex+1).filter(d=>d.team?.id===play.team.id).slice(-3);
      if(possession.length===3&&possession.every(d=>/^(td|touchdown|fg|field goal)$/i.test(d.result)))return 'Three straight scoring drives for '+team+'.';
      return '';
    }
    if(side)led.add(side);
    home=h;away=a;
  }
  return '';
}

const seconds=clock=>{
  const parts=/^(\d+):(\d\d)$/.exec(clock);
  return parts?Number(parts[1])*60+Number(parts[2]):null;
};
const teamName=c=>c.team?.shortDisplayName||c.team?.displayName||c.team?.abbreviation;
const numeric=x=>x!=null&&String(x).trim()!==''&&Number.isFinite(Number(x))?Number(x):null;
export function gameSnapshot(event){
  const c=event.competitions?.[0]||{},status=c.status||event.status||{},s=c.situation||{};
  const home=c.competitors?.find(t=>t.homeAway==='home'),away=c.competitors?.find(t=>t.homeAway==='away');
  const h=numeric(home?.score),a=numeric(away?.score);
  if(!home||!away||!teamName(home)||!teamName(away)||a===null||h===null||status.type?.state==='pre')return null;
  const offense=[home,away].find(t=>String(t.team?.id||t.id)===String(s.possession)&&s.possession!=null);
  const period=numeric(status.period),remaining=seconds(status.displayClock),difference=Math.abs(h-a);
  const late=period>4||period===4&&remaining!==null&&remaining>0&&remaining<=120;
  const margin=offense===home?h-a:a-h;
  const detail=[status.type?.name,status.type?.detail,status.type?.shortDetail].join(' ');
  return {h,a,period,remaining,detail,score:teamName(away)+' '+a+', '+teamName(home)+' '+h+'.',
    lead:h===a?'':teamName(h>a?home:away),state:status.type?.state,
    red:s.isRedZone===true&&offense?teamName(offense):'',
    quarter:/end (of )?(the )?(1st|2nd|3rd|4th|first|second|third|fourth)|end_period/i.test(detail),
    half:/halftime|half time/i.test(detail),two:/two[ _-]minute|2[ -]minute/i.test(detail+' '+(s.lastPlay?.text||'')),
    close:late&&difference<=8,
    winning:late&&offense&&margin<=0&&margin>=-7?teamName(offense):''
  };
}

// A poll can change several conditions at once. Speak the score just once,
// even if score change, lead change and final all arrive in the same update.
export function gameAlert(before,now,alerts){
  if(!before||!now||before.state==='post')return '';
  const on=key=>alerts.includes(key);
  const changed=before.h!==now.h||before.a!==now.a;
  const lead=changed&&now.lead&&before.lead!==now.lead&&on('lead');
  const score=changed&&on('score');
  if(now.state==='post')return on('final')?'Final. '+now.score:score||lead?now.score:'';
  const lines=[];
  if(lead)lines.push('New leader, '+now.lead+'.');
  if(on('half')&&now.half&&!before.half)lines.push('Halftime.');
  else if(on('overtime')&&now.period===5&&before.period===4)lines.push('Overtime.');
  else if(on('quarter')&&before.period&&((now.period>before.period&&!before.quarter&&!before.half)||(now.quarter&&!before.quarter)))lines.push('End of quarter '+before.period+'.');
  if(on('two')&&now.two&&!before.two)lines.push('Two-minute warning.');
  if(on('red')&&now.red&&now.red!==before.red)lines.push('Red zone opportunity for '+now.red+'.');
  if(on('winning')&&now.winning&&now.winning!==before.winning)lines.push('A chance to take the lead for '+now.winning+'.');
  else if(on('close')&&now.close&&!before.close)lines.push('Close game in the final minutes.');
  return score||lines.length?[...lines,now.score].join(' '):'';
}

export function playerAlerts(previous,current,selected,alerts,points){
  const lines=[];
  if(!previous?.length||!selected.length)return '';
  for(const row of current){
    if(!row.hasStats||!selected.includes(row.id))continue;
    const old=previous.find(p=>p.id===row.id);
    if(!old?.hasStats)continue;
    if(alerts.includes('milestone'))for(const category of ['passing','rushing','receiving']){
      const now=stat(row,category,'YDS'),before=stat(old,category,'YDS');
      if(before!=null&&now>=100&&Math.floor(now/100)>Math.floor(before/100))lines.push(row.name+' now has '+now+' '+category+' yards.');
    }
    const now=points(row),before=points(old);
    if(!Number.isFinite(now)||!Number.isFinite(before))continue;
    if(alerts.includes('fantasy')&&now>=10&&Math.floor(now/10)>Math.floor(before/10))lines.push(row.name+' has reached '+now+' estimated fantasy points.');
    if(alerts.includes('negative')&&now<before)lines.push(row.name+' is down to '+now+' estimated fantasy points.');
  }
  return lines.join(' ');
}
