// The editor's active group, individual speaker buttons and the listening mix
// are independent. A player in two enabled lists still gets one play call.
export function mixPlayers(groups){
  return [...new Set(groups.filter(g=>g.announce).flatMap(g=>g.players))];
}
export function mixGames(board,players){
  const teams=new Set(players.map(p=>p.team).filter(Boolean));
  return board.filter(e=>e.competitions?.[0]?.competitors?.some(c=>teams.has(c.team?.abbreviation))).map(e=>String(e.id));
}
export function listCommand(text,groups){
  const clean=s=>s.toLowerCase().replace(/[^\p{L}\p{N}]+/gu,' ').trim();
  const match=clean(text).match(/^(?:play|hear|listen to) (?:lists?|groups?) (.+)$/);
  if(!match)return null;
  const find=name=>groups.find(g=>clean(g.name)===name);
  const exact=find(match[1]);
  const chosen=exact?[exact]:match[1].split(' and ').map(find);
  return chosen.every(g=>g?.players.length)?chosen.map(g=>g.id):[];
}
export function mixRule(options,ids){
  return {...options,mode:options.mode==='off'?'off':'players',alerts:[],playTypes:[],selectedPlayerIds:ids};
}
