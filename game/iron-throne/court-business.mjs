// An optional, bounded account of interactions the two speakers already
// share. Only take the player's projected state. No private ledger, treasury,
// courier, map location, unsent draft or third-party negotiation crosses here.
export function courtBusiness(view,actor,ruler,message=''){
  if(view.knowledgeView!==actor)return null;
  const business={};
  const plea=view.cooperation.petitions?.find(p=>p.from===ruler);
  if(plea)business.relief={
    from:ruler,requestedFrom:actor,opened:plea.started,warningIssued:plea.warned,
    resource:'food',remaining:plea.remaining,
    status:plea.remaining?'Appeal outstanding. No war declared by this notice.':'Grain received. Awaiting review.'
  };
  const invitation=view.royalBonds?.invitations?.find(i=>i.to===actor&&i.from===ruler&&i.status==='open'&&i.expires>=view.turn);
  if(invitation)business.invitation={from:ruler,issued:invitation.turn,expires:invitation.expires,
    status:'Invitation to discuss marriage only. No match or dowry agreed.'};
  // A quotation is information voluntarily disclosed in THIS message.
  // Later replies the player missed can never be inferred from the archive.
  const quote=(view.intelligence?.letters||[]).find(l=>l.owner===actor&&[l.from,l.to].includes(ruler)&&
    message.includes(l.text));
  if(quote)business.quotation={from:quote.from,to:quote.to,turn:quote.turn,kind:quote.intent,
    status:'Only this dated passage was presented. It does not prove subsequent actions. Never identify a source.'};
  const record=view.cooperation.formalProposals?.filter(p=>p.approved&&!p.councilId&&p.proposer===actor&&
    p.requestedHouses.length===1&&p.requestedHouses[0]===ruler&&p.sentTurn>=view.turn-3&&p.responses[ruler]).at(-1);
  if(record){
    const r=record.responses[ruler],revision=['counter','alternative'].includes(r.status);
    business.lastProposal={from:actor,to:ruler,direction:record.direction,kind:record.intent?.type||'operation',
      turn:record.sentTurn,reply:r.status,...(revision?{responseToRevision:r.offerAnswered||
        (record.expires<view.turn?'expired':'awaiting player approval')}:{} )};
  }
  return Object.keys(business).length?business:null;
}
