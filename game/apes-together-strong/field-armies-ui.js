/* Compact force controls, mounted only while Ruler View is open. */
(() => {
  'use strict';
  const armies=window.ATSFieldArmies;
  function el(parent,tag,label,cls) {
    const n=document.createElement(tag);
    if(label!=null)n.textContent=label;
    if(cls)n.className=cls;
    parent?.append(n);return n;
  }
  const row=(parent,cls='rv-row')=>el(parent,'div',null,cls);
  const note=(parent,text)=>el(parent,'p',text,'rv-note');
  function button(parent,label,click,cls='') {
    const b=el(parent,'button',label,cls);
    b.type='button';b.onclick=click;return b;
  }
  function field(parent,tag,label) {
    const n=el(parent,tag);
    n.setAttribute('aria-label',label);
    n.style.maxWidth='100%';
    return n;
  }
  function choice(select,text,value) {
    const n=el(select,'option',text);n.value=value;return n;
  }
  function nameField(parent,label,value='') {
    const input=field(parent,'input',label);
    input.maxLength=24;input.placeholder=label;input.value=value;
    return input;
  }
  function quantity(parent,label,n,value=n) {
    const line=row(parent),slider=field(line,'input',label),output=el(line,'output');
    slider.type='range';slider.style.cssText='flex:1;min-width:70px;width:55%;accent-color:#9ce3b2';
    const update=()=>output.textContent=slider.disabled?'None':slider.value+' of '+slider.max;
    function set(max,initial=max) {
      slider.min=1;slider.max=Math.max(1,max);slider.disabled=max<1;
      slider.value=Math.min(max,initial);update();
    }
    slider.oninput=update;
    set(n,value);return {set,value:()=>+slider.value};
  }
  function panel(g,selected,refresh,context) {
    const root=el(null,'div'),forces=armies.list(g);
    const f=forces.find(x=>x.id===selected?.id),current=armies.active(g);
    function show(next,message) {
      if(next)context.focus(next);
      refresh(message);
    }
    function enlistment(parent,army) {
      const sources=[];
      function add(source,label) {
        const count=armies.candidates(g,source).length;
        if(count)sources.push({source,label,count});
      }
      add('selected','Current selection');
      add('reserve','Unassigned field apes');
      for(const s of g.settlements)add(s.id,s.name+' levy');
      if(!sources.length){
        note(parent,'No spare apes. Call more followers or wait for a village to have guards to spare.');
        return;
      }
      const input=army?null:nameField(parent,'Force name (optional)');
      const source=field(parent,'select','Source of apes');
      for(const entry of sources)choice(source,entry.label+' · '+entry.count,entry.source);
      const count=quantity(parent,'Number of apes',sources[0].count,60);
      const detail=note(parent,'');
      function update(){
        const item=sources[source.selectedIndex];
        count.set(item.count,60);
        detail.textContent=item.source==='reserve'||item.source==='selected' ?
          'Excludes villagers, other forces and champion divisions. Current orders stay in effect.' :
          'Moves these adults out of the village. Leaders, essential workers and at least half the guard stay home.';
      }
      source.onchange=update;update();
      button(parent,army?'Add apes':'Form force',()=>{
        if(army){
          if(!armies.reinforce(g,army.id,source.value,count.value()))return refresh('Availability changed. Choose a smaller group.');
          return refresh('Reinforced. Issue a new order to bring everyone together.');
        }
        const made=armies.create(g,{count:count.value(),name:input.value,source:source.value});
        if(!made)return refresh('Availability changed. Review the roster.');
        show(made,made.name+' formed with '+made.count+' apes.');
      },'primary');
    }
    if(f){
      const card=row(root,'rv-card');
      el(card,'h3',f.name).style.color=f.color;
      note(card,f.count+' apes · '+f.health+'% health · '+f.losses+' lost').id='rvStrength';
      el(card,'p',f.blocked?'Route blocked. Choose a new approach.':f.order+' · '+f.formation+' formation').id='rvActivity';
      const grid=row(card,'rv-grid');
      for(const [cmd,label] of [['move','Move'],['defend','Guard'],['attackArea','Secure area']])
        button(grid,label,()=>context.pick(cmd,f.id),cmd==='move'?'primary':'');
      for(const [cmd,label] of [['hold','Stop here'],['recall','Recall force']])
        button(grid,label,()=>refresh(armies.order(g,f.id,cmd) ?
          f.name+(cmd==='recall'?' returning to King.':' holding position.') : 'Order unavailable.'));
      const scoped=current?.id===f.id;
      button(grid,scoped?'Use all field':'Use this force',()=>{
        const ok=armies.scope(g,scoped?null:f.id);
        refresh(!ok?'Force unavailable.':scoped?'Quick orders use all field apes.':'Quick orders use '+f.name+'.');
      },scoped?'primary':'');
      note(card,'Quick charge and recall apply to '+(current?.name||'all field apes')+'. Select a human site to target a district.');
      const details=el(root,'details',null,'rv-card');
      el(details,'summary','Organize force');
      const name=nameField(details,'Force name',f.name),shape=field(details,'select','March formation');
      for(const formation of armies.formations)choice(shape,formation,formation);
      shape.value=f.formation;
      button(details,'Save',()=>refresh(armies.configure(g,f.id,name.value,shape.value)?'Updated for the next march.':'Enter a force name.'));
      if(f.count>1){
        el(details,'h4','Split off a new force');
        const size=quantity(details,'Apes to split',f.count-1,Math.floor(f.count/2));
        const title=nameField(details,'New name (optional)');
        button(details,'Split',()=>{
          const next=armies.split(g,f.id,size.value(),title.value);
          show(next,next?'Split complete. Both groups keep their orders.':'Review the new troop count.');
        });
      }
      el(details,'h4','Transfer all members');
      const destination=field(details,'select','Destination');
      for(const other of forces)if(other.id!==f.id)choice(destination,'Join '+other.name,other.id);
      choice(destination,'Return to unassigned field','');
      button(details,'Transfer',()=>{
        const to=destination.value;
        if(!armies.merge(g,f.id,to))return refresh('Transfer unavailable.');
        show(forces.find(item=>item.id===to),'Transferred. Current orders stay in effect.');
      });
      const reinforce=el(root,'details',null,'rv-card');
      el(reinforce,'summary','Reinforce this force');enlistment(reinforce,f);
    }
    const add=el(root,f?'details':'div',null,'rv-card');
    el(add,f?'summary':'h3','New force');enlistment(add,null);
    return root;
  }
  armies.panel=panel;
})();
