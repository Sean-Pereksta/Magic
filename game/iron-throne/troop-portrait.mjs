// Same atlas and coordinates in army inspection, splitting and recruitment.
export const portraits=[
  'levy','archer','cavalry','spearman',
  'menAtArms','heavyInfantry','veteranArcher','crossbow',
  'scout','lightCavalry','knight',null,
  'siege','ram','catapult','trebuchet'
];
export function troopPortrait(id){
  const index=portraits.indexOf(id);
  if(id==null||index<0)return '';
  return `<span class="company-portrait" aria-hidden="true" style="background-position:${index%4*100/3}% ${Math.floor(index/4)*100/3}%"></span>`;
}
