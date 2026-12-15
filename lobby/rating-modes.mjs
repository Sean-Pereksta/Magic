// A rating policy is opt-in. New co-op games can keep their account links
// without accidentally enabling client-hosted scoring for a server ladder.
export const hostedLimits = Object.freeze({
  quipclash:12, ironthrone:6, crowncouncil:2, grass:20, warrealms:4, mountain:4, stockkings:8,
  dutchblitz:4, biblegame:20, catmobile:8, rogueduel:2, warspan:4,
  balatle:8, turncraft:2, chesswarlord:8
});
export const codeLimits = Object.freeze({
  historyrush:4, mobamania:6, cardrealmsmulti:2, stonefall:8, triplefrontier:2,
  lastsignal:8, acornrally:8, rock:2
});
export function ratingMode(key) {
  if(['trashtactics','cat','bannerlands'].includes(key))return 'official';
  if(Object.hasOwn(hostedLimits,key))return 'lobby';
  if(Object.hasOwn(codeLimits,key))return 'code';
  return 'activity';
}
