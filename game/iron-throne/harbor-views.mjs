// Plate coordinates are measured in fractions of the illustrated WIDTH from
// the top left. The anchor sits on the waterline, not the centre of the image.
// Each view is painted from above. Only left/right symmetry is permitted.
export const quays = {
  south:{
    frame:'arcade',scale:1,anchor:[.5,.216],street:[.38,.059],
    standard:[.922,.043,.103],beacon:[.166,.155,.17],yard:[.735,.152,.155],
    towers:'dockTown',height:.331,shade:[.47,.136,.48,.063],
    lights:[[.24,.254],[.313,.243],[.395,.226],[.482,.22],[.566,.225],[.654,.239],[.733,.251]],
    posts:[[.153,.312],[.27,.325],[.764,.266],[.875,.265]],
    dry:[[.135,.16],[.5,.117],[.86,.156]]
  },
  gulf:{
    frame:'sunwharf',scale:.9,anchor:[.51,.414],street:[.545,.22],
    standard:[.098,.346,.116],beacon:[.795,.202,.16],yard:[.308,.379,.147],
    towers:'gulf',height:.667,shade:[.464,.304,.434,.099],
    lights:[[.26,.541],[.337,.505],[.414,.47],[.486,.433],[.551,.395],[.625,.367],[.69,.34],[.75,.31]],
    posts:[[.102,.63],[.195,.656],[.319,.603],[.854,.313],[.949,.285]],
    dry:[[.123,.45],[.45,.309],[.836,.176]]
  },
  east:{
    frame:'haven',scale:.621,anchor:[.563,.528],street:[.073,.757],
    standard:[.31,.1,.159],beacon:[.283,.799,.211],yard:[.775,.27,.207],
    towers:'east',height:1,shade:[.245,.677,.25,.418],
    lights:[[.534,.668],[.591,.563],[.633,.472],[.682,.395]],
    posts:[[.769,.328],[.927,.332],[.613,.884],[.754,.877],[.881,.879]],
    dry:[[.467,.173],[.346,.551],[.301,.849]]
  },
  inlet:{
    frame:'dawnwharf',scale:.765,anchor:[.519,.30],street:[.073,.728],
    standard:[.196,.427,.124],beacon:[.785,.59,.17],yard:[.638,.409,.17],
    towers:'inlet',height:.75,shade:[.417,.58,.45,.183],
    lights:[[.348,.183],[.626,.351],[.791,.462]],
    posts:[[.674,.081],[.846,.177],[.961,.286],[.888,.366]],
    dry:[[.135,.229],[.282,.584],[.522,.577],[.822,.656]]
  },
  north:{
    frame:'northwharf',scale:.94,anchor:[.5,.16],street:[.494,.49],
    standard:[.414,.294,.106],beacon:[.852,.275,.177],yard:[.598,.204,.14],
    towers:'north',height:.5,shade:[.482,.389,.499,.137],
    lights:[[.329,.134],[.506,.129],[.669,.137]],
    posts:[[.311,.043],[.506,.044],[.684,.042]],
    dry:[[.162,.268],[.5,.331],[.83,.268]]
  }
};

// A single piece of dressed stone carries the industry or the whole village
// above it. Steps, small jetties, piles and lanterns are part of the model.
export const platforms = {
  south:{
    frame:'frontPier',scale:1,anchor:[.49,.365],street:[.456,.079],
    plot:[.447,.174,.685],height:.471,shade:[.46,.271,.49,.144],
    lights:[[.263,.362],[.46,.362],[.652,.362]],posts:[[.85,.449],[.97,.452]]
  },
  gulf:{
    frame:'bayPier',scale:.965,anchor:[.49,.47],street:[.24,.245],
    plot:[.37,.27,.563],height:.648,shade:[.454,.353,.464,.23],
    lights:[[.4,.529],[.561,.457],[.715,.398]],posts:[[.679,.604],[.807,.627]]
  },
  east:{
    frame:'sideport',scale:.898,anchor:[.642,.477],street:[.029,.441],
    plot:[.381,.598,.498],height:.943,shade:[.334,.687,.382,.272],
    lights:[[.392,.913],[.652,.631],[.709,.421]],posts:[[.971,.384],[.948,.83]]
  },
  net:{
    frame:'netPier',scale:.857,anchor:[.538,.538],street:[.153,.706],
    plot:[.291,.543,.476],height:.852,shade:[.225,.657,.332,.223],
    lights:[[.439,.68],[.54,.566],[.65,.412]],posts:[[.824,.565],[.968,.362]]
  },
  riverRear:{
    frame:'rearPier',scale:.957,anchor:[.5,.172],street:[.497,.723],
    plot:[.505,.489,.683],height:.75,shade:[.491,.565,.497,.2],
    lights:[[.29,.148],[.752,.132]],posts:[[.224,.096],[.744,.092]]
  },
  north:{
    frame:'anchorage',scale:.986,anchor:[.5,.45],street:[.497,.886],
    plot:[.505,.665,.711],height:.912,shade:[.491,.788,.497,.167],
    lights:[[.12,.434],[.882,.438]],posts:[[.233,.075],[.316,.075],[.689,.079],[.758,.078]]
  },
  inlet:{
    frame:'inletPier',scale:.93,anchor:[.521,.45],street:[.126,.917],
    plot:[.377,.704,.627],height:.96,shade:[.399,.726,.419,.252],
    lights:[[.283,.346],[.729,.502]],posts:[[.81,.16],[.928,.331]]
  }
};

export function aspect(nx,ny){
  const style=ny>.96?'south':ny>.37?'gulf':ny<-.96?'north':ny<-.37?'inlet':'east';
  return {style,flip:nx<-.01};
}
export function quayPoint(d,[u,v]){
  const [x,y]=d.view.anchor;
  return {x:d.x+(d.flip?-1:1)*(u-x)*d.width,y:d.y+(v-y)*d.width/d.pitch};
}
export function quayFootprint(d){
  const {view}=d;
  const mid=quayPoint(d,[.5,view.height*.5]);
  return {x:mid.x,y:mid.y,rx:d.width*.5,ry:d.width*view.height*.5/d.pitch};
}
