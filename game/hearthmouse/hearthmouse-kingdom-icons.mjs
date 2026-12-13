// Field-guide stamps. The same silhouettes are used in the journal and pack.
const stamps={
  thread:["#be5037","M8 6H24V26H8ZM5 4H27V7H5ZM5 25H27V28H5ZM8 13L24 9M8 18L24 14M8 23L24 19M24 20Q31 19 30 28"],
  acorn:["#bd743b","M5 13Q16 6 27 13Q26 24 16 29Q5 24 5 13ZM3 14Q4 6 16 6T29 14Q16 11 3 14ZM15 6Q16 1 21 2M9 16L12 22"],
  twig:["#b67a40","M4 27L12 17 10 7 14 8 16 14 26 4 29 7 21 15 28 14 28 17 18 19 8 29Z"],
  leaf:["#719d50","M6 25Q0 9 28 3Q29 28 6 25ZM3 29L23 9M9 22L9 15M13 18H22M17 14V9"],
  dew:["#5ab9ca","M16 2C13 9 5 15 5 21A11 10 0 0 0 27 21C27 15 19 8 16 2ZM10 19Q8 23 13 25"],
  seed:["#dcb466","M3 27Q2 14 13 14Q15 28 3 27ZM12 12Q13 3 25 4Q23 16 12 12ZM17 27Q15 15 28 13Q30 27 17 27Z"],
  mushroom:["#df6550","M13 17H19L21 28H11ZM2 18C2 1 30 1 30 18ZM10 12L11 11M17 9L17 10M22 13L23 14"],
  key:["#edb646","M5 28V21L16 12A8 8 0 1 1 21 17L17 21 13 20 14 24 10 24 10 28ZM20 10a3 3 0 1 0 6 0a3 3 0 1 0 -6 0"],
  needle:["#bccfda","M3 29L21 5Q29 -1 28 7Q28 11 23 13ZM21 10L25 6M21 9Q6 7 7 14"],
  hook:["#92a9bb","M16 3A4 4 0 1 1 15.9 3M16 11V23Q15 30 24 26L28 18 24 21M6 13Q6 17 12 16"],
  clip:["#90a6b7","M18 10L9 21C6 28 13 26 15 23L25 11C31 3 20 1 17 6L5 20C-1 29 12 34 19 26L28 15"],
  fabric:["#b8605a","M4 8L15 4 28 8V26L16 29 4 25ZM4 12L16 16 28 12M8 19L16 21 24 19M16 8V29"],
  blueprint:["#528db6","M5 6L13 3 20 7 27 4V25L20 28 13 24 5 27ZM13 3V24M20 7V28M8 17L16 11 24 16"],
  silk:["#d8e9ec","M16 2L29 10V23L16 30 3 23V10ZM16 8L23 13V20L16 24 9 20V13ZM3 10L29 23M3 23L29 10M16 2V30"],
};
const variants={fiber:["thread","#d19d51"],wire:["thread","#a1b7c5"],wool:["thread","#fff2d6"],
  feather:["leaf","#ecdfbe"],herb:["leaf","#50937b"],resin:["dew","#fa9e34"],wax:["dew","#f6d974"],
  cardboard:["fabric","#bc8850"],wood:["fabric","#ae6a43"],metal:["fabric","#8298a4"]};
export function stamp(id){
  const [type,tint]=variants[id]??[id], [base,path]=stamps[type];
  const node=document.createElement("span");
  node.className="kb-stamp";
  node.innerHTML='<svg aria-hidden="true" viewBox="0 0 32 32"><path fill-rule="evenodd" fill="'+(tint??base)+'" stroke="#503823" stroke-linecap="round" stroke-linejoin="round" stroke-width="1.6" d="'+path+'"/></svg>';
  return node;
}
