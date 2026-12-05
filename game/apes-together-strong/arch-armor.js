/* The promotion kit uses ordinary equipment so wounds, training, animation
   and saved health all follow the same rules as a workshop fitting. */
(()=>{
'use strict';
function equip(g,s,a){
 if(!a||s?.governorId!==a.id||a.id==='king'||a.state==='young'||!(a.hp>0))return false;
 if(a.outfit?.body!=='heavyArmor'&&!g.equipment.fitItem(a,'heavyArmor'))return false;
 a.regalia='sovereign';
 window.ATSOutfitArt?.warm(a);
 return true;
}
window.ATSArchArmor={equip};
})();
