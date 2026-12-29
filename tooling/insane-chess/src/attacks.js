// 3 is the signal for a landmark changing hands. It is never a piece attack.
export const attacks = [9,10,4,5,6,7,8,0,1,2]
const names = {0:'Uzi burst',1:'Machete',4:'Spring punch',5:'UFO snatch',6:'Piano drop',7:'Shark attack',8:'Rocket ride',9:'Chokehold',10:'Rip apart'}
const special = {p:'Bomb toss',r:'Meteor drop',n:'Lightning',b:'Violet storm',q:'Crown crash',k:'Royal strike'}
export const attackName = (style,unit) => style===2?special[unit]:names[style]

// Shuffle once per ten full captures. Distant reduced-detail effects do
// not consume the queue and the next bag never starts with a repeat.
export function attackDeck(random=Math.random) {
 const bag=[]
 let last
 return ()=>{
   if(!bag.length){
     bag.push(...attacks)
     for(let i=bag.length-1;i>0;i--){
       const j=Math.floor(random()*(i+1))
       ;[bag[i],bag[j]]=[bag[j],bag[i]]
     }
     if(bag.at(-1)===last)bag.push(bag.shift())
   }
   last=bag.pop()
   return last
 }
}
