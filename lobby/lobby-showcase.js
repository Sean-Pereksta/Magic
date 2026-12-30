(function (root) {
  'use strict';
  // Editorial metadata only: routes, modes and permissions come from GAMES.
  const config = Object.freeze({
    assetBase: '/lobby/assets',
    // Optional per-key {tile, thumb, hero} paths; relative paths use assetBase.
    artworkOverrides: Object.freeze({}),
    // Optional pick fields: badges:["New chapter"], categoryLabel:"Campaign".
    flagships: Object.freeze([
      {key:'cat', label:'The chase starts here', pitch:'Gather cheese, build defenses and outsmart the cat.', color:'#ff9dbd'},
      {key:'theinstitute', label:'Bring their standard home', pitch:'Lead a cavalry charge, break two castle gates and escape with the flag. Face a rival commander or fight side by side.', color:'#f5ba5b'},
      {key:'ironthrone', label:'Claim the throne', pitch:'Negotiate with rival houses and lead your armies across the realm.', color:'#c0b4ff'},
      {key:'bannerlands', label:'Raise your banner', pitch:'Build a capital and lead your companies into a siege.', color:'#ffd786'},
      {key:'pirates', label:'Command the seas', pitch:'Trade between islands, fire a broadside and board rival ships.', color:'#64d8f3'},
      {key:'apestogetherstrong', label:'Lead the uprising', pitch:'Rescue your tribe and lead a siege on the city walls.', color:'#91e5b4'},
      {key:'stonefall', label:'Enter the arena', pitch:'Choose your armor and weapons, fight rivals or hold off the undead.', color:'#f0b981'}
    ]),
    premium: Object.freeze([
      {key:'falsewake', label:'Hide in orbital traffic', color:'#76e7f1'},
      {key:'turncraft', label:'Three factions. One shattered front.', color:'#6ee7ff'},
      {key:'crowncouncil', label:'Draft your army', color:'#efbf79'},
      {key:'monkeytrails', label:'Walk the city after the last bell', color:'#ffd786'},
      {key:'neonbreach', label:'Break into the arena', color:'#fb82dc'},
      {key:'arcanewilds', label:'Find your magic', color:'#b7a0ff'},
      {key:'chrisrunner', label:'One more run', color:'#ffbb78'},
      {key:'spacetyrants', label:'An empire among the stars', color:'#92b5ff'},
      {key:'chesswarlord', label:'The board is a battlefield', color:'#e8cf94'},
      {key:'hearthmouse', label:'A small mouse. A giant world.', color:'#c2db8e'}
    ]),
    // These complete experiences join the flagships/premium games in the top tier.
    builtOut: Object.freeze([
      {key:'warrealms', label:'Build your deck and battle a rival realm', color:'#ffd786'},
      {key:'matchwars', label:'Match runes. Command an elemental army.', color:'#e6c589'},
      {key:'ironfield', label:'Every soldier. Every order.', color:'#d7bc88'},
      {key:'bramblebound', label:'A little traveler. An endless road.', color:'#bcd9a4'},
      {key:'mountonline', label:'Raise your banner. Conquer the realm.', color:'#e5bf7c'},
      {key:'cheesehold', label:'Build your last line of defense', color:'#e7ca8a'},
      {key:'gridbound', label:'A shared world of adventures', color:'#a8deb3'},
      {key:'roguecards', label:'A tiny squad. A mighty adventure.', color:'#e0b4f5'},
      {key:'dwarfworld', label:'A kingdom beneath the mountain', color:'#e5be85'},
      {key:'biblegame', label:'Begin your Scripture quest', color:'#e6d7a2'},
      {key:'bibleroguelike', label:'Adventure through Scripture', color:'#d8bd87'},
      {key:'receiverwindowqb', label:'Build your football franchise', color:'#9ec7ee'},
      {key:'basketball2', label:'Your journey to the court', color:'#efb285'},
      {key:'jesusjumper', label:'Run the journey', color:'#e7cf9e'},
      {key:'gateguard', label:'Five defenders. One last stand.', color:'#a7c2dc'},
    ]),
    // Keep these games' existing placement independent of their display names.
    experimental: Object.freeze(['flag','balatle']),
    tools: Object.freeze(['pdfreader','nflradio','mtgcatalog','fantasyfootball','versemem'])
  });
  if (typeof module === 'object' && module.exports) module.exports = config;
  else root.GameHubShowcase = config;
})(globalThis);
