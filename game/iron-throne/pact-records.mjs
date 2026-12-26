// Only an appeal and the warning actually served on a House are public to it.
// A petition must look identical before and after a third party's secret reply.
export const GRAIN=40;
export function grainSent(s,request){
  const owner=s.kingdoms.find(k=>k.id===request.actor);
  return (owner?.relations?.[request.target]?.gifts||[])
    .filter(g=>g.resource==='food'&&g.turn>=request.started)
    .reduce((n,g)=>n+g.amount,0);
}
export const pactId=t=>t.id||[t.type,...t.parties,t.expires].join(':');
export function petitionsFor(s,viewer){
  if(!s.cooperation?.mail)return s.cooperation?.petitions||[];
  return s.cooperation.mail.schemes.filter(p=>p.target===viewer&&p.closed===null&&
    s.treaties.some(t=>t.type==='alliance'&&t.expires>s.turn&&pactId(t)===p.pact))
    .map(p=>({from:p.actor,started:p.started,warned:p.warned,reason:p.reason,
      remaining:Math.max(0,GRAIN-grainSent(s,p))}));
}
export function reliefRequest(s,viewer,ruler){
  return petitionsFor(s,viewer).find(p=>p.from===ruler&&p.remaining>0);
}
