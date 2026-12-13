// Local outline symbols keep the navigation available offline.
const paths={
 wave:'M2 10v4m4-7v10m4-14v18m4-15v12m4-10v8m4-6v4',
 mic:'M9 5a3 3 0 0 1 6 0v7a3 3 0 0 1-6 0zM5 10v2a7 7 0 0 0 14 0v-2M12 19v3',
 focus:'M3 9V5q0-2 2-2h4m6 0h4q2 0 2 2v4m0 6v4q0 2-2 2h-4m-6 0H5q-2 0-2-2v-4M8 12a4 4 0 1 0 8 0 4 4 0 1 0-8 0',
 refresh:'M3 11a9 9 0 0 1 16-5l2 3m0-6v6h-6M21 13A9 9 0 0 1 5 18l-2-3m0 6v-6h6',
 sliders:'M3 7h10m4 0h4M3 17h4m4 0h10M13 7a2 2 0 1 0 4 0 2 2 0 1 0-4 0M7 17a2 2 0 1 0 4 0 2 2 0 1 0-4 0',
 home:'M3 10 12 2l9 8v10q0 1-1 1h-5v-7H9v7H4q-1 0-1-1z',
 ball:'M3 21C0 10 10 0 21 3c3 11-7 21-18 18ZM6 10l8 8M10 6l8 8M9 15l6-6M11 11l2 2',
 radio:'M8 6a7 7 0 0 0 0 12m8-12a7 7 0 0 1 0 12M5 3a11 11 0 0 0 0 18M19 3a11 11 0 0 1 0 18M10 12a2 2 0 1 1 4 0 2 2 0 1 1-4 0',
 star:'M12 2l3 6 7 1-5 5 1 7-6-3-6 3 1-7-5-5 7-1z',
 settings:'M10 2h4l.7 2.5 2 .9 2.4-1.2 2.5 3.5-1.8 2 .3 2.3 2 1.5-1.3 4-2.7-.1-1.6 1.5-.2 2.4-4.3.7-1.2-2.2-2.2-.6-2.2 1.4-3-3 1.2-2.5-.9-2.1L2 12l.6-4 2.6-.5 1.3-1.8-.3-2.1zM8.5 12a3.5 3.5 0 1 0 7 0 3.5 3.5 0 1 0-7 0',
 car:'M3 18V11l3-6h12l3 6v7zM3 11h18M6 14h2m8 0h2M5 18v2m14-2v2',
 next:'M5 5v14l11-7zM19 5v14',prev:'M19 5v14L8 12zM5 5v14',play:'M6 4v16l14-8z',pause:'M7 5h3v14H7zM14 5h3v14h-3z',
 sound:'M3 9v6h4l5 5V4L7 9zM16 8q4 4 0 8m3-11q7 7 0 14',
 chart:'M4 19V9m6 10V4m6 15v-6m5 6H2',
 grid:'M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z',
 bolt:'M14 2 4 14h7l-1 8 10-12h-7z',
 flag:'M5 22V4q4-3 8 0t8 0v10q-4 3-8 0t-8 0',
 trophy:'M7 3v6a5 5 0 0 0 10 0V3zM7 5H3q0 7 5 7m9-7h4q0 7-5 7M12 14v6m-4 1h8',
 arrow:'M9 5l7 7-7 7',up:'M6 15l6-6 6 6',down:'M6 9l6 6 6-6'
};
export const $=id=>document.getElementById(id);
export function el(tag,text,cls){
 const n=document.createElement(tag);
 if(text!=null)n.textContent=text;
 if(cls)n.className=cls;
 return n;
}
export function icon(name){
 const ns='http://www.w3.org/2000/svg',svg=document.createElementNS(ns,'svg'),path=document.createElementNS(ns,'path');
 for(const [key,val] of Object.entries({viewBox:'0 0 24 24',width:21,height:21,stroke:'currentColor',fill:['play','next','prev','pause'].includes(name)?'currentColor':'none','stroke-width':1.85,'stroke-linejoin':'round','stroke-linecap':'round','aria-hidden':true}))svg.setAttribute(key,val);
 path.setAttribute('d',paths[name]||paths.radio);svg.append(path);return svg;
}
export function button(text,fn,cls,name){
 const b=el('button',text,cls);b.type='button';b.onclick=fn;if(name)b.prepend(icon(name));return b;
}
export function row(title,desc,fn,name){
 const b=button(null,fn,'menuRow',name),copy=el('span');
 copy.append(el('b',title));if(desc)copy.append(el('small',desc));b.append(copy,icon('arrow'));return b;
}
export const emit=(name,detail)=>window.dispatchEvent(new CustomEvent('nfl-radio:'+name,{detail}));
export const on=(name,fn)=>window.addEventListener('nfl-radio:'+name,e=>fn(e.detail));
export const close=()=>$('sheet').close();
export function sheet(title,...content){
 $('sheetHeading').textContent=title;
 $('sheetBody').replaceChildren(...content);
 if(!$('sheet').open)$('sheet').showModal();
 $('sheet').scrollTop=0;
 return $('sheetBody');
}
export function select(title,options,value,change){
 const label=el('label',title,'selectLine'),input=el('select');
 for(const [k,v] of Object.entries(options))input.add(new Option(v,k));
 input.value=value;
 input.onchange=()=>change(input.value);
 label.append(input);return label;
}
