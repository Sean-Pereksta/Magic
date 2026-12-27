// After each decision, what is different when the player walks the streets
// again? Each entry has a place name, a sender and a letter from that place.
// Each option is positional and aligned with the choices in chronicle-stories.
import {LANDS} from './lands.mjs';

export const streets=[
  [
    ['The family tree','Nera',
      'Somebody has cut a door through the bottom of my register. I was furious until I saw the little ones walking through it. They’re playing at coming home. The first rule is that whoever comes out the other side gets a welcome.\nI have moved the ink up a little.'],
    ['The curtain house','Nera',
      'You remember the two mothers who made the curtain? Today two old men arrived with matching pieces of a leaf. One went in. The other sat with me on the steps for three hours.\nIn the end he asked for chalk and wrote a joke on the stone. There was a very familiar laugh from the other side.']
  ],[
    ['The ring market','Daro',
      'The first day your debt board went up, the wind tore off a corner. Somebody mended it with a strip of red skirt. Then another person added a square with their name on it.\nWhen the rain came we stretched the whole thing over the flour. You and I are now standing surety for an excellent roof.'],
    ['The witness wagon','The fruit seller',
      'On the journey back they asked me how many people lived down there. I told them eighty people ate breakfast with me. That’s all I counted.\nThere were two who couldn’t come to the table. I put their prints on the inside of the wagon, where I can keep my promise and still remember their hands.']
  ],[
    ['The listening booths','The night nurse',
      'You left the end of my record blank. I thought that would be the end of it. A kitchen porter came in after his shift and asked if a blank was a place anybody could use.\nI put up curtains. We have had to order a second needle.'],
    ['The open horn','The night nurse',
      'We found a grown monkey in a hillside shop who remembered the lullaby I sang into the horn. I sang it again, quite badly. He corrected the last line.\nHe wants to meet the woman who carried him out of the nursery. I am trying to put together the courage to tell him it was me.']
  ],[
    ['The morning ferry','Sella',
      'The old crossing took just long enough to tell my passengers the whole story of my life. We’re at the far bank now before I get to the good bit.\nI put a bench outside the milk stall. On my last trip four passengers were sitting there waiting to hear about the time I stole a watchtower.'],
    ['The willow signal','Sella',
      'Two pulls mean take me across. Three mean there’s someone on the bank who needs help. Last night somebody gave the line the most beautiful little shake. I went anyway.\nIt was a wedding. I thought you’d like to know the boat and I were both invited.']
  ],[
    ['The warm ward','A retired runner',
      'I was taking a hot stone to the far bed when I heard my own name. The little macaque had stitched it into a pair of mittens. I had to explain I don’t run any more.\nHe said he knew. He’d noticed I get cold on the way to the window.'],
    ['The soup station','The kitchen runner',
      'The far huts started sending the jars back full. In one I found a glove, then six buttons, then an angry little drawing of the hill I climb every night.\nI pinned the drawing over the stove. Three cooks have asked if they can take the hill tomorrow.']
  ],[
    ['The storm tower','Toru',
      'Our first warning brought half the old shift straight back to the gates. I was standing at the front of the line with my lunch tin.\nSo we have been practising. One low note, take cover. Two quick notes, come out. At the end we open our tins and share whatever we have. I still bring mine.'],
    ['The roof choir','Toru',
      'The farmer at the last house tied a line to the root under her floorboards. Now the warning tips a spoon against the breakfast bowl.\nShe sent me a drawing. All my bells and wires and calculations, and the best part of the whole thing is a spoon.']
  ],[
    ['The ladle kitchens','The third cook',
      'At first the copied ring only opened the pot when I stirred the way you walk. You favour your left foot, did you know? I tried the same turn with the ladle.\nNow the next cook is teaching it a new rhythm. You can tell who made supper by listening at the door.'],
    ['The two-hand gate','Toru',
      'One handle was too high for the baker to reach. I lowered it. Then a monkey with only one arm asked how he was supposed to open the gate when he was the first one up.\nWe argued until sunrise. I live next door now. He wakes me with a loaf of bread.']
  ],[
    ['The two-lock orchard','Min',
      'Today a patient brought me back the little blue jar, still sealed. She wanted me to sit with her while she tried remembering without it.\nIt took the whole afternoon. The jar sat between us. Neither of us will agree to put it out of reach.'],
    ['The night kitchen','Min',
      'We sold out of tea at midnight. I was afraid everyone would leave. Instead someone asked if we had any cups that needed washing.\nI have sixty clean cups and a list of people who would like to do the washing tomorrow. I think we can stop buying so much tea.']
  ],[
    ['The blue beacon','A cartographer',
      'We followed the coordinates to a blue lamp hanging in a pear tree. The meeting place moved twice while we waited, once to make room for a rainy-day market.\nI’ve taken to drawing it on my paw in chalk. When it washes off, I have to go and ask again. This seems to be the point.'],
    ['The reed post','Piko',
      'The sender asked me to eat the map after delivery. I am the last trained post runner in this city and I have standards.\nI returned it, folded into a boat. This morning the boat came back with a second letter aboard and a much nicer piece of paper for me to eat.']
  ],[
    ['The speaking square','Sen’s daughter',
      'I asked the drum what a good daughter should do when her father lied. It gave me three answers. Father said all three were wrong. It was the first thing he’d said all morning.\nNext Thursday I’m going to ask him the question directly. I’m keeping the drum in case he needs a minute.'],
    ['The open ledger','Sen’s daughter',
      'The oldest fine in the ledger was for stealing a fig. The orchard was long gone. So was the thief. Father asked me what good it would do to go on.\nWe found her granddaughter still paying a fig every Tuesday. We’re going on.']
  ],[
    ['The coral nursery','Pip',
      'My first crop of coral was no bigger than the little nail on my thumb. I took the class out to look at it and we spent the whole tide keeping one hungry fish away.\nTomorrow we build a fence. I’m saving a piece of blue coral for the post office window.'],
    ['The diving bell','Pip',
      'The young divers can hear the old orders in the pipe now. I taught them how to tap back. At noon the pipe told us to clear the bay and fourteen little hammers asked it why.\nThe fish didn’t even move. I think they have heard this lesson before.']
  ],[
    ['The high market','A cable house merchant',
      'A trader tried to pay his toll with the same piece of news three times. On the third crossing he had to admit the story was about his own son.\nHe was very proud. We gave him the biggest stall in the middle and let him tell it again.'],
    ['The twin spans','A cable house keeper',
      'One bell means a visitor from the west. The higher note comes from the east. Sometimes we hear them both at once.\nYesterday my sisters came up the ladders at exactly the same time. They had rehearsed for a week to make that chord.']
  ],[
    ['The night library','The night clerk',
      'I used to stamp a little bowl beside every name. I have started stamping a moon instead, for a story still owed. There are seven beside mine.\nThe children have just informed me that a debt can be forgiven if the ending is sufficiently good. I should very much like your advice.'],
    ['The spoon mill','The mill keeper',
      'We carved enough spoons for the whole district. The old wheel tried to start a second batch. Nobody could think what we needed them for.\nFor a while we just stood there. Then my sister reached over and turned it off. Come on the next hot day. We swim in the channel now.']
  ]
];

export const STAGE=76.2,JOURNEY=STAGE*3;
const number=n=>Number.isFinite(n)?Math.max(0,Math.min(1e9,n)):0;
const walked=(s,id)=>number(s.meta?.journeys?.[id]?.distance);
// Never move the player to a different painting in the middle of a crossing.
export function firstReturn(s,id){
  const distance=walked(s,id),round=Math.floor((distance+1e-6)/JOURNEY);
  return round+(distance-round*JOURNEY>=STAGE-1e-6?1:0);
}
export function streetFor(index,choice){
  if(!streets[index]||![0,1].includes(choice))return null;
  const n=index*2+choice,[place,sender,text]=streets[index][choice];
  return {index,choice,place,sender,paragraphs:text.split('\n'),
    sheet:'homecoming'+String(1+Math.floor(n/4)).padStart(2,'0'),tile:n%4};
}
export function districtPost(s,index){
  const id=LANDS[index]?.id,book=s.meta?.chronicle;
  if(!id||!book)return null;
  const choice=book.decisions?.[id];
  if(![0,1].includes(choice))return null;
  const road=book.routes?.[id];
  const first=Number.isSafeInteger(road)&&road>=0?road:firstReturn(s,id);
  const after=first*JOURNEY+2*STAGE;
  const meters=Math.max(0,after-walked(s,id));
  const delivered=meters<1e-6,read=delivered&&!!(book.postRead&(1<<index));
  return {...streetFor(index,choice),id,region:LANDS[index].name,first,delivered,read,
    feet:Math.max(0,Math.ceil(meters/.3048-1e-5))};
}
export function passStreet(post,round){
  return !!post&&round>=post.first&&(round-post.first)%3===0;
}
