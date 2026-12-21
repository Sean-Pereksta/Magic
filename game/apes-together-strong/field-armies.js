/* Ruler View forces own rosters, never copies of apes. The siege engine owns
   orders, navigation, combat and the saved progress of individual marchers. */
(() => {
  'use strict';
  const colors = ['#92d5d0','#e9b66c','#9fbae5','#e3b3a0','#dab1df','#b8d992','#76cfff','#d2a85d'];
  const names = ['River Guard','Gold Canopy','Blue Ridge','Ember March','Night Watch','Vine Guard','Rain Watch','Rosewood'];
  const formations = ['Bands','Block','Line','Column','Loose'];
  const labels = {move:'Marching',attack:'Attacking',attackArea:'Securing area',charge:'Charging',defend:'Guarding',
    recall:'Returning',follow:'Following',hold:'Holding',retreat:'Returning',shield:'Shield wall',climb:'Climbing'};
  const position = p => ({x:p.x,y:p.y});
  const finite = p => p && Number.isFinite(p.x) && Number.isFinite(p.y);
  const cleanName = text => typeof text==='string' ? text.trim().replace(/\s+/g,' ').slice(0,24) : '';
  const records = g => g.fieldArmies ||= {serial:0,scope:null,forces:[]};
  const find = (g,id) => records(g).forces.find(f=>f.id===id);
  const fit = (g,a) => a && a.hp>0 && g.ownsApe(a) && !a.captive && !a.prisoner && !a.prisonEscort &&
    !a.divisionId && !a.kingdomMission && !a.scoutMission && !a.recoveryRemaining;
  const field = (g,a) => fit(g,a) && !a.settlementId && g.siege.eligible(a);
  function prune(g) {
    const roster=records(g);
    for(const f of roster.forces){
      f.memberIds=f.memberIds.filter(id=>{
        const a=g.apesById.get(id);
        if(field(g,a) && a._fieldArmyId===f.id)return true;
        if(!a||a.hp<=0)f.losses++;
        if(a?._fieldArmyId===f.id)delete a._fieldArmyId;
        return false;
      });
    }
    roster.forces=roster.forces.filter(f=>f.memberIds.length);
    if(roster.scope && !find(g,roster.scope))roster.scope=null;
  }
  function reserve(g) {
    return g.apes.filter(a=>field(g,a) && !a._fieldArmyId);
  }
  // Leave the governor, deputies, trainees, tower crews and at least half the
  // standing guard at home. A village under attack cannot spare a levy.
  function levy(g,s) {
    if(!s || s.attack || s.regionalAlarm?.until>g.time || s.frontierAlarm?.until>g.time)return [];
    const residents=g.settlementMembers.get(s.id)||[], available=[], guards=[];
    let guardCount=0;
    for(const a of residents){
      if(a.state!=='settled'||a.settlementId!==s.id||a.hp<=0)continue;
      if(a.job==='guardian')guardCount++;
      if(!fit(g,a)||a._fieldArmyId||a.id===s.governorId||a.id===s.archDeputyId||a.id===s.archGovernorId||
         a.id===s.leadershipCourse?.id||a.champion||a.trainingFacilityId||a.towerId||a.expeditionCargo||
         a.carrying||a.workTargetId||a.materialProjectId||a.engineerRepairId||a.blastReaction||
         a.armyOrder||a.attackTimer>0||Math.hypot(a.x-s.x,a.y-s.y)>(s.radius||100)+120)continue;
      if(a.job==='guardian')guards.push(a);
      else if(!a.job||a.job==='resident')available.push(a);
    }
    const keep=Math.max(Math.ceil(guardCount/2),s.frontierGuardReserve||0);
    return available.concat(guards.slice(0,Math.max(0,guards.length-keep))).slice(0,Math.floor(residents.length/3));
  }
  function candidates(g,source='reserve') {
    if(source==='selected')return g.siege.selected.length ? g.siege.selectedMembers().filter(a=>field(g,a)&&!a._fieldArmyId) : [];
    if(source==='reserve')return reserve(g);
    return levy(g,g.settlement(source));
  }
  function enlist(g,f,actors) {
    const home=actors[0]?.settlementId && g.settlement(actors[0].settlementId);
    for(const a of actors) {
      if(home) {
        g.tactics.clearOrder(a);
        g.suspendSettlementAssignment(a);
        delete a.garrisonPost;
        a.state='hold';a.target=position(a);
      }
      a._fieldArmyId=f.id;
      f.memberIds.push(a.id);
    }
    if(home) {
      g.refreshSettlements();
      home._members=g.settlementMembers.get(home.id)||[];
      home._adults=home._members.filter(a=>a.state!=='young'&&a.state!=='scout');
      home.cohorts=[];home._jobsAt=0;home._staffAt=0;
    }
  }
  function summary(g,f) {
    if(!f)return null;
    let count=0,x=0,y=0,kind='',target=null,blocked=false,health=0,route=null;
    const cursors=[];
    for(const id of f.memberIds) {
      const a=g.apesById.get(id);
      if(!field(g,a)||a._fieldArmyId!==f.id)continue;
      count++;x+=a.x;y+=a.y;health+=a.hp/Math.max(1,a.maxHp);
      const group=a.armyOrder && g.siege.groupFor(a), task=group?.orders[a.armyOrder.index];
      if(group?.blocked)blocked=true;
      if(task?.approach?.via?.length&&task.approach.via.length<=32&&Array.isArray(task.approach.via)){
        route||=task.approach;
        const i=Math.min(route.via.length,Math.max(0,a.armyOrder.approachIndex|0));
        cursors[i]=(cursors[i]||0)+1;
      }
      const state=task?.type || (a.nearestOrder?'charge':a.recallOrder && a.retreatUntil>g.time?'recall':a.state);
      if(!kind){
        kind=state;
        if(task && state!=='hold')target=position(task);
        else if(state==='recall'||state==='follow')target=position(g.king);
        else if(a.nearestOrder?.goal)target=position(a.nearestOrder.goal);
      }else if(kind!==state)kind='mixed';
    }
    if(!count)return null;
    let approach;
    if(route&&kind!=='mixed'){
      let k=0,left=count/2;
      while(k<route.via.length&&(left-=(cursors[k]||0))>0)k++;
      approach=route.via.slice(k).filter(finite).map(position);
    }
    return {id:f.id,name:f.name,color:f.color,count,x:x/count,y:y/count,formation:f.formation,
      ...(approach?{approach,flank:route.side}:{}),
      order:kind==='mixed'?'Mixed orders':labels[kind]||'On duty',blocked,losses:f.losses,
      health:Math.round(health*100/count),target:kind==='mixed'?null:target};
  }
  function list(g) {
    prune(g);return records(g).forces.map(f=>summary(g,f));
  }
  function active(g) {
    return g.fieldArmies?.scope ? summary(g,find(g,g.fieldArmies.scope)) : null;
  }
  function scope(g,id) {
    if(id && !summary(g,find(g,id)))return false;
    records(g).scope=id||null;
    g.siege.select([]); // Explicit scope selection ends the previous manual selection.
    return true;
  }
  function newForce(g,name,formation) {
    const roster=records(g),n=roster.serial++;
    const f={id:'banner-'+n,name:cleanName(name)||names[n%names.length]+(n>=names.length?' '+(1+Math.floor(n/names.length)):''),
      color:colors[n%colors.length],memberIds:[],losses:0,formation:formations.includes(formation)?formation:'Bands'};
    roster.forces.push(f);return f;
  }
  function create(g,{name='',count,source,formation}={}) {
    const actors=candidates(g,source);
    if(g.ended||!actors.length||!Number.isInteger(count)||count<1||count>actors.length)return null;
    const f=newForce(g,name,formation);enlist(g,f,actors.slice(0,count));
    return summary(g,f);
  }
  function reinforce(g,id,source,count) {
    const f=find(g,id),actors=candidates(g,source);
    if(g.ended||!f||!Number.isInteger(count)||count<1||count>actors.length)return false;
    enlist(g,f,actors.slice(0,count));return true;
  }
  function configure(g,id,name,formation) {
    const f=find(g,id);
    if(!f||!cleanName(name)||!formations.includes(formation))return false;
    f.name=cleanName(name);f.formation=formation;return true;
  }
  function split(g,id,count,name) {
    prune(g);
    const f=find(g,id);
    if(!f||!Number.isInteger(count)||count<1||count>=f.memberIds.length)return null;
    const other=newForce(g,name,f.formation);
    other.memberIds=f.memberIds.splice(-count);
    for(const member of other.memberIds)g.apesById.get(member)._fieldArmyId=other.id;
    return summary(g,other);
  }
  function merge(g,id,into) {
    prune(g);
    const f=find(g,id),dest=into && find(g,into);
    if(!f||id===into||into&&!dest)return false;
    for(const member of f.memberIds) {
      const a=g.apesById.get(member);
      if(dest){a._fieldArmyId=dest.id;dest.memberIds.push(member)}
      else delete a._fieldArmyId;
    }
    if(dest)dest.losses+=f.losses;
    const roster=records(g);
    roster.forces.splice(roster.forces.indexOf(f),1);
    if(roster.scope===f.id)roster.scope=dest?.id||null;
    return true;
  }
  // Issue through the existing selected-unit dispatcher, preserving the
  // player's separate drag selection and unfinished tactical route.
  function usingSelection(g,actors,action) {
    if(!actors.length)return false;
    const s=g.siege,previous=s.selected,ids=s.unitIds;
    try { s.selectUnits(actors.map(a=>a.id));return action(s) }
    finally {
      s.selected=previous;s.unitIds=ids;
      if(ids?.length) {
        const remaining=new Set(previous);
        for(const id of ids) {
          const a=g.apesById.get(id);
          if(a?.armyOrder && remaining.delete(a.species))s.focusGroup(a);
          if(!remaining.size)break;
        }
      }
    }
  }
  function known(g,p) {
    if(!finite(p))return false;
    const close=(a,r)=>Math.hypot(a.x-p.x,a.y-p.y)<=r;
    return g.siege.known(p)||close(g.king,350)||g.settlements.some(s=>close(s,(s.radius||120)+100))||
      records(g).forces.some(f=>f.memberIds.some(id=>close(g.apesById.get(id),190)))||
      [...g.world.sites.values()].some(s=>s.known&&close(s,(s.radius||300)+100));
  }
  function recall(g,actors) {
    g._hordeCommandSerial=(g._hordeCommandSerial||0)+1;
    for(const a of actors)g.receiveHordeRecall(a,'field',g._hordeCommandSerial);
    g.lastHordeCommand={cmd:'recallScope',kind:'force',count:actors.length,mobilized:0,time:g.time};
    g.effect('wave',g.king.x,g.king.y,{color:'#a8bbf0',life:.8,range:190});
    g.sound('recall',.85);return true;
  }
  function hold(g,actors) {
    for(const a of actors) {
      g.tactics.clearOrder(a);delete a.throwWindup;
      a.state='hold';a.target=position(a);
    }
    g.sound('hold');return true;
  }
  function order(g,id,cmd,p) {
    if(g.ended||g.blastActive(g.king))return false;
    prune(g);
    const f=find(g,id),actors=id==='reserve'?reserve(g):f?.memberIds.map(id=>g.apesById.get(id));
    if(!actors?.length)return false;
    if(cmd==='recall')return recall(g,actors);
    if(cmd==='hold')return hold(g,actors);
    if(cmd==='target'||cmd==='breach'||cmd==='scale') {
      const o=g.world.objects.get(p?.objectId||p?.id);
      const scale=cmd==='scale';
      if((cmd==='breach'||scale)!==(o?.type==='wall')||scale&&!o.climbAccess)return false;
      if(!o||o.dead||!(o.hp>0)||o.civilian||o.combatTarget===false||o.settlementId||
         o.faction==='ape'||o.owner==='ape'||o.team==='ape'||!finite(o))return false;
      if(window.ATSHumanFronts ? !ATSHumanFronts.canTarget(g,o) : !g.siege.known(o))return false;
      const party=scale?actors.filter(a=>['chimpanzee','gibbon','capuchin'].includes(a.species)):actors;
      if(!party.length)return false;
      const sent=usingSelection(g,party,s=>s.issue(s.selected,[{id:'order-'+ ++s.serial,type:scale?'climb':'attack',targetId:o.id,
        ...(scale?{scaleOver:true}:{}),
        targetKind:'object',siteId:o.siteId,...(cmd==='breach'?{breach:true}:{}),...position(o)}]));
      // A first dispatch from the site panel also needs a persistent banner
      // so the remote guard can see it and the player can redirect it.
      if(sent && id==='reserve')enlist(g,newForce(g),party);
      return sent;
    }
    if(!['move','defend','attackArea'].includes(cmd)||!known(g,p))return false;
    // A scouted destination may have streamed out while the King travelled.
    // Queue the landing area, then resolve physical obstacles once per group
    // when the terrain is ready. The existing navigator streams each leg.
    const cold=g.world.boundsReady?.(p.x-10,p.y-10,p.x+10,p.y+10)===false;
    if(cold&&g.world.terrain(p.x,p.y).water)return false;
    const goal=!cold&&g.navigation.blocked(p.x,p.y,10,'ape') ? g.findOpen(p.x,p.y) : position(p);
    if(!cold&&g.navigation.blocked(goal.x,goal.y,10,'ape'))return false;
    const sent=usingSelection(g,actors,s=>{
      if(cmd==='move'){
        const from=s.center(),distance=Math.hypot(goal.x-from.x,goal.y-from.y);
        if(!ATSSquads.march(s,goal,f?.formation||'Bands'))return false;
        // A short march should not send the last ranks thousands of paces
        // backwards. Keep the shape and shrink it to the trip when needed.
        let extent=1;
        for(const a of actors){
          const offset=a.armyOrder.offset;
          extent=Math.max(extent,Math.hypot(offset.x,offset.y));
        }
        const scale=Math.min(1,Math.max(80,Math.min(860,distance*.75))/extent);
        if(scale<1)for(const a of actors){
          a.armyOrder.offset.x*=scale;a.armyOrder.offset.y*=scale;
        }
        return true;
      }
      if(!s.immediate(cmd,goal))return false;
      // Defend and secure use one compact footprint across all species.
      // Every detachment can react within the objective's perimeter.
      const radius=Math.min(145,Math.sqrt(actors.length-1)*18);
      actors.forEach((a,i)=>{
        const r=radius*Math.sqrt(i/actors.length),angle=i*2.39996323;
        a.armyOrder.post={x:r*Math.cos(angle),y:r*Math.sin(angle)};
      });
      return true;
    });
    if(sent&&cold){
      g.world.requestCorridor?.(goal,goal,{id:'arrival:'+id});
      for(const a of actors)g.siege.groupFor(a).orders[0].checkDestination=true;
    }
    return sent;
  }
  const G=ATSGame.prototype,command=G.command,save=G.serialize,load=ATSGame.fromJSON;
  const scoped=new Set(['charge','spreadCharge','attackNearest','nearestTarget','nearestHuman','hold']);
  G.command=function(cmd,...args) {
    const id=this.fieldArmies?.scope;
    if(cmd==='recallScope')return id ? order(this,id,'recall') : command.call(this,'recallField',...args);
    if(!id||!scoped.has(cmd)||args[1]?.allField||this.siege.selected.length&&!args[1]?.quick)
      return command.call(this,cmd,...args);
    if(this.ended||this.blastActive(this.king))return false;
    prune(this);
    const actors=find(this,id)?.memberIds.map(id=>this.apesById.get(id));
    if(!actors?.length)return false;
    if(cmd==='hold')return hold(this,actors);
    return usingSelection(this,actors,s=>cmd==='nearestTarget'||cmd==='nearestHuman' ?
      command.call(this,cmd,...args) : s.shortcut(cmd,args[0]||this.aim||{x:1,y:0}));
  };
  G.serialize=function() {
    if(this.fieldArmies)prune(this);
    const data=save.call(this);
    if(this.fieldArmies)data.fieldArmies={...this.fieldArmies,forces:this.fieldArmies.forces.map(f=>({...f,memberIds:f.memberIds.slice()}))};
    return data;
  };
  ATSGame.fromJSON=function(data,...args) {
    const g=load.call(this,data,...args),saved=data.fieldArmies;
    if(!Array.isArray(saved?.forces))return g;
    const roster=records(g);
    for(const a of g.apes)delete a._fieldArmyId;
    for(const row of saved.forces.slice(0,g.apes.length)) {
      if(typeof row?.id!=='string'||!/^banner-\d{1,9}$/.test(row.id)||!Array.isArray(row.memberIds)||find(g,row.id))continue;
      const n=Number(row.id.slice(7)),f={id:row.id,name:cleanName(row.name)||names[n%names.length],
        formation:formations.includes(row.formation)?row.formation:'Bands',color:colors[n%colors.length],
        memberIds:[],losses:Number.isSafeInteger(row.losses)&&row.losses>0?row.losses:0};
      for(const member of row.memberIds) {
        const a=g.apesById.get(member);
        if(!field(g,a)||a._fieldArmyId)continue;
        a._fieldArmyId=f.id;f.memberIds.push(member);
      }
      if(f.memberIds.length)roster.forces.push(f);
      roster.serial=Math.max(roster.serial,n+1);
    }
    if(Number.isSafeInteger(saved.serial)&&saved.serial<1e9)roster.serial=Math.max(saved.serial,roster.serial);
    if(find(g,saved.scope))roster.scope=saved.scope;
    return g;
  };
  window.ATSFieldArmies={list,active,scope,create,configure,reinforce,split,merge,order,reserve,candidates,formations,prune};
})();
