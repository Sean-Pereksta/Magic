// The Orchard That Counted Us. Text, decisions and aftereffects are authored
// separately from the quest ledger. Positions within a chapter follow its
// seven existing tasks, including the regions that swap two tasks.
export const BOOK='The Orchard That Counted Us';
export const cast=[
 {name:'Piko',job:'Last post runner',text:'A tamarin with a mailbag full of letters to addresses the city erased. He is looking for his sister Iri. He still collects postage, usually in the form of gossip.'},
 {name:'Nera',job:'Keeper of the nursery rolls',text:'The silver langur wrote our first names into brass. She can recognize any of us by the curl of a thumbprint. There are names she refuses to say aloud.'},
 {name:'Toru',job:'Bell engineer',text:'A mandrill who can hear a bent tooth inside a running clock. He has kept the same pair of cracked spectacles since the bells stopped.'},
 {name:'Iri',job:'Surveyor of the waterworks',text:'Piko’s older sister. She carries a red cord and ties directions where a blind paw can read them. Her last letter took six rainy seasons to arrive.'}
];
export const opening={
 title:'Postage due',art:0,alt:'A golden tamarin holds a split brass ring out beneath a broken sun arch.',
 text:[
  'I wake to the sound of a monkey going through my bag. He has the good manners to look offended when I catch him.',
  '“Six rains,” he says. “Six rains I’ve been chasing the owner of this wrist.”',
  'He holds a broken ring against the strip of pale fur on my arm. The three nicks fit my three little scars. Somewhere under the trees, a thing that has been dead for years counts my heartbeat.',
  'I remember my first lesson in the nursery. Walk when the bell sings. Eat when the bowl opens. If you miss someone, finish your blue pear.',
  '“I’m Piko. This was in my sister’s last letter.” He slips the ring over my paw. “She told me to follow you home.”',
  'We both look up at the empty branches. Neither of us knows the way.'
 ]
};

// A scene is [title, prose]. A decision contains two [action, immediate
// consequence, later outcome] entries. A callback refers to a different
// region by index and is optional when regions are played out of order.
export const chapters=[
 {
  title:'The second bowl',hook:'My old food ring still works. It feeds two of us.',
  art:['Two gold pears wait at a stone counter in the forest.','Nera studies two pawprints on a single leaf.','Piko looks into an empty nursery cut into a giant tree.','Piko lifts a knotted red cord in the rain.'],
  scenes:[
   ['Breakfast for two','The temple has kept its little serving hatch. I press my bare heel to the green tile. There’s a cough in the wall and out roll two bowls, each with a golden pear.\nPiko steals one. The hatch clicks again when I move my foot. Two little chimes.\n“Who else is wearing your ring?” he asks.'],
   ['The leaf print','I lay a leaf over the old nursery seal and rub it with charcoal. Two baby handprints appear, side by side. I know the bent thumb. It’s mine.\nThe second print has a little tail-drag running through it. A tamarin’s mark. Piko puts both paws in his pockets.'],
   ['Nera’s arithmetic','An old langur steps around the roots. Her name is Nera. She used to weigh us at birth and pin a job to our blankets.\n“One bowl for a walking child,” she says, holding the rubbing to the light. “One for somebody who couldn’t.”\nI ask why I was never told. Nera rolls the leaf up very small. “I was paid in pears too.”'],
   ['The nursery roll','The monkeys who still live in the canopy want their childhood names back. Behind a loose tile we find the slips that once matched children to their mothers.\nSome families were split for missing a quota. Some hid their young here under borrowed names. One mother asks me to call the names down from the tree. Another catches my tail and shakes her head.'],
   ['The very good children','Piko and I climb past the painted beds. Every third one has two warm-water pipes. I used to warm my feet on the second pipe and wonder where it went.\nHe tugs my sleeve. At the bottom of the first row somebody has scratched a line we all had to sing. A good child loves every branch the same.\nI remember singing it with my face in my blanket.'],
   ['The old guard','The guardian drops its guard as soon as the blows stop. It crouches over an empty nest, cupping its huge hands the way you shelter a candle.\nUnder its palm is a mail slot. Piko feeds in a dry twig and catches a little silver tube. The address is three cuts deep. My wrist begins to itch.'],
   ['A letter for my feet','A red cord spills out. One short knot, two long. Piko makes them again with his eyes shut. “Iri taught me that one. It means leave a place for me.”\nInside is a sliver of packing straw from Sunstone. Somebody has folded a note around it.\nKeep walking, it says. They still get supper when you do.']
  ],
  decision:[
   ['Open a family register','We hang a sheet in the square. The first monkey to sign it writes a name, crosses it out and writes two.','Three families find each other. A fourth asks that their line be struck through, and Nera lends them her knife.'],
   ['Arrange private reunions','I give each family a half print. The halves can be joined only if both sides bring theirs.','Two mothers come forward in secret. One of them has made a little curtain for the next pair.']
  ]
 },
 {
  title:'A debt in sunlight',hook:'An empty caravan has been drawing a full ration for six years.',
  art:['Blue pears grow beside an abandoned caravan at Sunstone Arch.','An old driver and Piko unfasten a delivery pack.','A memory of workers waiting beneath three gilded scales.','A firelit memory of the crew opening the hollow floor of a wagon.'],
  scenes:[
   ['The wagons','Grass grows through the axles. A blue pear tree has taken root in the driver’s seat. Yet when the sun touches the old toll arch, a brass tongue slides out and stamps a fresh cargo slip.\nPiko counts the little round holes. “Enough food for eighty.” He turns the slip over. “Paid in full. By you.”'],
   ['A perfectly clean pack','The bag beneath the cart is perfectly clean. Someone washes it, mends the straps and puts it back every night.\nI wait beneath the axle. In the morning a black-and-white colobus in a magnificent straw hat steps on my tail. We both yelp. He sits down beside me and offers half his breakfast.'],
   ['The broken seal','His name is Daro. He used to pick up the lost and injured when their walking rings went dark. He broke the seal on his last delivery and switched fruit for passengers.\n“Every driver did it once,” he says. “Then we had to do it again the next day, on account of them still being alive.”'],
   ['The new tally','The stallkeepers think Daro is stealing. They see fruit leave each week and a clean, empty pack return. They’re down to a fortnight of seed grain themselves.\nDaro will show them the old loading slips. He won’t show them the route. They ask me to vouch for a delivery I have never seen.'],
   ['A lesson in weights','In the dust I find a set of school scales. Root children lifted a sack. Bough children sorted its contents. Crown children moved a little brass weight to decide whether it was full.\nI can still do my part. I put my back under the beam. Piko waits for me to notice that there is nothing on it.'],
   ['Overweight','We beat the sentinel and a panel swings loose. The last inspector left his verdict in red wax. Excess cargo. Eighty mouths.\nDaro pries off the wax. “I thought he’d turned us in.” Inside the panel is a neat row of stamps for the next eighty days, each one signed in advance.'],
   ['A cup for each','Daro has a little picture of the first load. I recognize Piko’s sister in a red hood, a smith wearing glasses, and Nera checking cups for cracks. Under the fruit are eighty little drinking cups.\nOne of them is chipped in exactly the place where my front tooth sits. I ask Daro if I was a passenger.\n“You drove the cart.”']
  ],
  decision:[
   ['Stand surety for Daro','I put my ring on the line. If the food goes missing my name will go on the debt board.','The next load reaches the underground kitchens. There’s a new column beside my name. Twelve stallkeepers have signed it.'],
   ['Send a witness with the load','The stallkeepers elect the youngest among them, a quiet fruit seller who can count in the dark.','The witness brings back an empty wagon and eighty thumbprints in flour. She declines to draw a map.']
  ],
  echo:[0,'A mother from the open registry recognizes Daro’s seal and sends her son a pair of good gloves.','Daro sews a hidden pocket in the bag for the families’ matching half prints.']
 },
 {
  title:'What the stone heard',hook:'There’s a second voice buried under the morning pledge.',
  art:['A brass listening horn stands among violet crystals.','Iri appears in the crystal beside Piko’s reflection.','Young monkeys rehearse the same smile in gilded nursery mirrors.','Nera lifts a recorder crystal out of its lathe.'],
  scenes:[
   ['Public happiness','All through the caves I hear little taps coming up from the stone. When I stop, the tapping stops. When I cough, a thousand monkeys applaud.\nThe horns here once carried the morning assembly into every home. There’s a dial for music and a dial for laughter. The laughter dial is stuck all the way up.'],
   ['Play it slower','An echo crystal has a groove as fine as a hair. I draw my claw along it. Our nursery pledge pours out too fast and too high. Piko gently slows my paw.\nBehind a choir of bright little voices a woman whispers, “If you can hear me, leave a gap after happy.”'],
   ['One missing tooth','A voice in the crystal calls Piko by a ridiculous nursery name. He starts laughing before I can ask. “She promised she’d never tell anybody that one.”\nHis sister Iri is counting the gaps between voices. There’s a whole conversation hidden in the pauses. Every pause is the length of a missed step.'],
   ['The listening room','In the prism cluster I hear a nurse crying over a child who has been sent away. Another voice gives the order. Both say their names.\nThe families want the recording played in the square. The nurse still lives here. She has asked to be left out of the story.'],
   ['Smile practice','We turn up a classroom reel. A row of children bares its teeth on cue. One child looks away from the glass, trying to catch the eye of the child beside him.\nThe instructor says my old nursery number.\nFor years I thought I had imagined the little boy in the next mirror.'],
   ['The true pitch','The guardian’s last blow strikes the horn. The applause cuts off. For the first time I hear what the crowd actually sounded like.\nSome are singing. Some are arguing about whether the soup needs salt. In the back two little monkeys have dissolved into giggles. I press my face against the cold crystal. I know that laugh.'],
   ['The missing minute','Nera eases the last cylinder loose. A whole minute of the final assembly is smooth to the touch. “Where are the voices?” I ask.\n“Listen to the roof.”\nRain. A ladle falling. A baby hiccuping. The machine was working. An entire city had chosen to keep quiet.']
  ],
  decision:[
   ['Broadcast the order alone','I lift the needle before the nurse speaks. We hear the order twice, the second time in our own uneasy voices.','The nurse returns to work. Other former staff ask for a room where they can testify privately.'],
   ['Let the nurse tell it herself','I leave the horn with her. We wait three nights. On the fourth she opens the shutters.','The nurse names the district that took the child. A search party leaves at first light with her at its head.']
  ],
  echo:[1,'Daro’s creditors send a crate of food for the families who wait outside the listening room.','The fruit seller from Sunstone knows how to mark a sound without naming its source. Her tally fills a whole wall.']
 },
 {
  title:'Ferry for the uncounted',hook:'The ferry takes the long way around a lake that can be crossed in minutes.',
  art:['A deserted ferry waits under a willow full of fireflies.','The ferrypilot steadies her boat in the reeds.','Sleeping little monkeys fill woven baskets below deck.','Nera and the pilot exchange nursery rings at dawn.'],
  scenes:[
   ['A fare in fireflies','A row of fireflies floats across the lagoon against the wind. From the dock I can see the thread joining them. Glass beads, each with a little light inside.\nThey draw up neatly at my feet. An empty ferry slides out of the mist behind them. The ticket box wants the weight of a sleeping infant.'],
   ['The reed clue','Under the seat I find a reed cut to fit a breathing tube. The boat takes on water the instant I pull it free.\nPiko stuffs his tail in the hole. A voice from the reeds says, “Good. You’ve both passed the first part of the interview.”'],
   ['The interview','The pilot is a proboscis monkey called Sella. She asks what I would do with a child born without a branch assignment. I give her the answer from school. Report it at the nearest bell.\nI can hear the words leaving my mouth and I can’t stop them. Sella waits.\n“Can I try again?” I ask. She steps aside to let me board.'],
   ['Moonreed milk','The fruit of the moonreed gives a rich white milk. Sella used to boil it in the hold so that babies stayed asleep through inspection.\nThere are families on both shores who still need the boat. The nearest journey cuts past the old watchtower. The long way misses the morning market, every time.'],
   ['Three to a basket','Sella shows me how the baskets hung underneath the deck. As she talks I can see them filling up, one small face and another and another.\nWe were told the nursery sent its unassigned infants to a garden in the sky. Sella used to get paid by the basket to take them beyond the city gates.'],
   ['A very long crossing','When the lagoon guardian finally dives, the ferry rocks hard to port. Water runs down the deck and outlines a hatch.\nBelow us is a ramp. It goes down a great deal farther than the water is deep. Sella passes me a lantern. “You wanted to know where the garden was.”'],
   ['Two old friends','A copper pipe runs down the ramp toward the salt country. The end is just wide enough for a basket. On the wall, a picture of Nera passing a fistful of rings to Sella.\nI ask who painted it.\n“My oldest passenger,” Sella says. “He came back on his wedding day to show me how big he’d got.”']
  ],
  decision:[
   ['Reopen the direct crossing','We scrape the old registry seal off the dock. Sella makes her first public run at sunrise.','A stall selling moonreed milk opens on the short route. The first coin goes toward taking down the watchtower.'],
   ['Keep the hidden channel','We hang a new string of lights among the willows. Anyone on either bank can tug it twice.','The night boat is full again. Market traders start leaving a basket of unsold fruit at the landing.']
  ],
  echo:[0,'Sella has been crossing names off the public nursery roll. Each stroke means she has carried a family home.','A passenger shows me two halves of a leaf print tied to her wrist. She’s on her way to meet a brother.']
 },
 {
  title:'Warm rooms',hook:'A line of lanterns leads to the place where tired workers went to get well.',
  art:['Smoke rises from a shelter on the far side of the ice bridge.','Nera holds a string of brass cuffs in a warm room behind frosted glass.','Piko shines a lantern on pairs of footprints preserved in ice.','A memory of Iri helping to light the shelter lamps beneath the aurora.'],
  scenes:[
   ['A winter custom','There is a bench every dozen paces on the way to the summit. They are all too low for a grown monkey and too high for a child. Piko tries one upside down.\nFrom a chimney above us a little puff of smoke goes up. A second puff. Somebody is laughing.'],
   ['The frost crystal','Inside a block of clear ice is a bent copper pin. Piko warms it in his mouth until I can pull it free. It fits a hole in the back of the bench.\nThe seat drops. An old monkey could sit here while a younger one turned the handle. On the far wall a little red needle registers a step.'],
   ['Nera’s bad leg','I know the silver langur in the frosted window. Nera, the nursery registrar. She takes half an hour to come down the stairs, waving away my paw at every landing.\n“When I broke my leg, my ring stopped buying fuel. The children took it for a run.” She shows me the long string of rings she’s kept. “They made a sport of it.”'],
   ['Who gets a turn','The shelter has one working stove and two cold rooms. The patients want the stove in the ward. The runners want it in the kitchen so they can take hot broth to the outlying huts.\nA sleepy little macaque has already drawn a chalk line around the stove. I ask what that’s for. “So we know if the grown-ups steal it.”'],
   ['The race','Beneath a crust of snow two sets of frozen prints appear, toe to toe along the ridge. One small runner went up the steps backward so that a slower friend could hold her hands.\nI trace the pattern with my fingers. Somebody has made a game of the worst invention in the world. I think I might know the rules.'],
   ['The eighth lamp','The mountain guardian backs into its den. It was keeping the wind off a lamp. Seven others glow on the opposite slope.\nPiko strikes a match. The flame bends toward a crack beneath the floor. Warm air is coming up through the rock, smelling faintly of salt and fried onions.'],
   ['A shift change','Nera kept a picture of the first lamp crew. Iri, red hood up against the snow, is hanging a light. Each flame meant another shelter had enough heat for the night.\nI recognize the last runner. The angle of my left knee gives me away. I’m carrying so many rings that my tail is wrapped around my wrist to keep them from slipping off.']
  ],
  decision:[
   ['Warm the ward','We wheel the stove right through the chalk line. The little macaque comes to watch us draw a new one.','The ward becomes a meeting place. Two old patients teach the runners to seal hot stones inside their mittens.'],
   ['Make the kitchen a soup station','The cooks fill every jar they own. I take the longest round, six steaming jars under my coat.','Every hut gets a hot meal. The runners sleep beside the patients that night to keep the ward warm.']
  ],
  echo:[3,'The direct ferry brings fresh reed mats for the ward before the first heavy snow.','A basket of moonreed milk turns up at the kitchen door at midnight. There is a glass firefly inside.']
 },
 {
  title:'The minute without feet',hook:'The old bell keeper can account for every second of the collapse.',
  art:['Lightning splits an enormous bell above the mountain bridge.','A bespectacled mandrill studies a red wire and a blue wire.','A whole city lifts one foot in the workers’ square.','Iri hauls on a red cable as water rushes from a broken pipe.'],
  scenes:[
   ['Thunder after the flash','There’s a crack down the middle of the largest bell. Lightning gets inside it and the note goes straight through my ribs.\nA mandrill with red cheeks and spectacles so small they look borrowed comes running down the stairs. “Did it hurt?” he asks hopefully. “Oh, good. I thought I’d lost the lower register.”'],
   ['The inscription','His name is Toru. He built the machine our grandparents called the Measure. It told the kitchens how many mouths to feed by counting the feet that reached them.\nUnder the bell is a little brass dedication. Nobody shall queue in the rain again. Someone has taken a chisel to the names beneath it.'],
   ['Two wires','Toru shows me two frayed ends. The blue wire carried the count. The red one let a keeper open every store if the first went quiet. It was cut clean through.\n“The morning it happened I thought I’d done it in my sleep.” He holds out his pliers. The blades have rusted shut.'],
   ['The warning','The cloud stations want their warning bell back before the rains. A single call from this tower used to bring every family indoors within seconds. It also used to send them to work.\nThe station keepers have smaller bells. Their calls would have to pass from village to village. Toru can only spare one spool of wire.'],
   ['Still','A carved storm stone catches the lightning. The square appears around us, bright as a memory. Root, Bough and Crown, every monkey holding one foot off the ground.\nA minute of rest for those who couldn’t earn a meal. Someone had taught it to the whole city in the gaps between the nursery songs.\nFor sixty heartbeats the Measure counted nobody.'],
   ['The evacuation rule','The warden yields and the clock turns again. A shutter drops across the food hatch. I hear bolts shooting home in the villages below. Toru wedges a spanner into the works.\n“When a district emptied, we locked its stores against floodwater.” He covers his face. “We never tried it with every district empty.”'],
   ['Sixty-one','There is one more impression in the storm stone. A worker in a red hood pulls the emergency cable until it comes away in her paws. Then she climbs into a turning wheel.\nAt the sixty-first heartbeat one district begins to eat again.\nToru looks down at my ring. “There were two of you on that line. How did you get out?”']
  ],
  decision:[
   ['Restore the storm bell','We cut through the work chimes and leave the low storm note. Toru gives every child a turn pulling it.','The warning reaches the far farms in a breath. The first time it sounds, a whole shift of old workers lines up at the factory.'],
   ['Wire the village bells together','I climb from roof to roof with the spool. Each keeper chooses a different note.','It takes a minute longer to pass the warning. A deaf farmer learns to feel the last bell through the roots of her tree.']
  ],
  echo:[2,'The recording of the order has reached the tower. Toru knows the voice. It belongs to the king’s reader.','The nurse sends Toru a slip with the time the children were moved. It matches the moment the wire was cut.']
 },
 {
  title:'The spare heart',hook:'Someone made a key in the shape of my left foot.',
  art:['Stone handprints lead to a brass foundry on a volcanic ridge.','Toru and Piko fit a ring to a black glass footprint.','Two delicate heart-shaped mechanisms share a single cuff.','Toru takes off his spectacles on the foundry steps.'],
  scenes:[
   ['The clean floor','Every surface in the foundry is six rains deep in soot, except a path of handprints that runs from the door to the furnace.\nThe smith has enormous blue hands. He sets them on the first two prints and walks the entire length of the workshop upside down. The old counter never moves.\n“I’m Toru,” he says, righting himself. “I like a little privacy at work.”'],
   ['The little commissions','A shard of obsidian shows me what this place used to make. A cage to keep a crooked finger straight. A hinge for a lame tail. A brass box to keep a baby warm. Each one carries the same tiny maker’s mark as the lock on the city gates.\nToru has a price list. The gate paid for all the others.'],
   ['A perfect fit','We fit my ring to a strip of glass at the entrance to the shrine. It turns easily. Underneath is a cast of my foot, two little toes bent together, a round scar under the ball.\nToru says he made hundreds of casts before he found a walk the machine could pick out in a crowd. “You kept coming back until I got yours right.”'],
   ['A dangerous mold','Here is the mold that let one runner draw rations for somebody else. With enough copies, every kitchen could feed its own housebound neighbors. Whoever holds a copy could also follow my movements from one end of the country to the other.\n“Your foot,” says Toru. “Your call.”'],
   ['The spare heart','Two small wheels turn inside the cuff. The first pays for my breakfast. The second passes a single beat down a copper wire. At the other end, a shutter stays open until the beat fades.\n“How long between beats?”\n“A day. I built in time for sleep.” Toru smiles. “We had to argue about that.”'],
   ['A blank signature','The crater guardian drops a hammer. The handle splits. Rolled inside it is my consent slip, stamped with my palm and the date of the last assembly.\nThe space for the number of people on my line is blank. I smell a little of that day again. Hot metal. Wet fur. Something sweet enough to hurt my teeth.'],
   ['The first lie','On the steps Toru takes off his spectacles. “I told you it was one other monkey. You agreed to one. By nightfall I had the whole settlement on your wire.”\nI want to knock the glasses out of his hand. Instead I sit beside him until the light comes up.\n“Then who’s been walking for them while I was gone?”']
  ],
  decision:[
   ['Let the kitchens copy my ring','I ask Toru to scratch my name on every copy so that nobody mistakes whose foot it was.','A cook changes the mold so it can recognize the regular motion of a stirring spoon. One pot now feeds six houses.'],
   ['Break the mold','Toru hands me the hammer. The glass breaks into little stars. We keep the working ring.','Toru spends a week filing a new key. It takes two willing hands to turn it, and they can be anybody’s.']
  ],
  echo:[5,'When the storm bell sounds, Toru goes still. We wait together until he remembers which of its notes we kept.','The keepers’ notes move down the valley. Toru hums the last one half a breath before it arrives.']
 },
 {
  title:'A fruit for every grief',hook:'The city grew a cure for missing someone. I once asked for a second helping.',
  art:['Luminous blue fruit hangs above a path of moonlit petals.','An herbalist holds a blue pear against a candle.','Iri offers a blue porcelain cup and holds a red cord.','Piko breaks a blue pear in the light of the well.'],
  scenes:[
   ['The moonwell','Six rains without a gardener and the orchard still grows in straight lines. Little cups sit in the wall at the height of a child’s mouth. I find mine by touch in the dark.\nThe cup tastes of copper. For a few breaths I have the most extraordinary feeling that everything is going to be all right.'],
   ['An excellent medicine','A green-faced herbalist called Min opens a cupboard of silverleaf prescriptions. The first is for a monkey who cannot sleep after a flood. The second is for his daughter.\nThe last page is an order for a barrel at every nursery. The reason given is shorter queues at the visiting doors.'],
   ['What it takes','Min turns a blue pear against a candle. “The flesh settles pain. Boil the seeds and you can let go of a whole afternoon. Keep the dose up and a face goes with it.”\nPiko looks over at me. He has been telling me the same story about his sister every morning, a little more slowly each time.'],
   ['The last tree with seeds','The new trees grow seedless. One silver bloom by the well has held on to the old strain. A queue of patients has formed at Min’s door. Some have walked for days to ask for a single quiet night.\nA former nursery attendant begs us to burn the bloom before another council gets hold of it.'],
   ['An afternoon comes back','At the smell of hot silverleaf I remember Iri. Her hood is soaking wet. She holds out my old cup and tells me what the inspectors will ask when they find me. The way down. The name of the ferrypilot. The houses on the extra line.\n“You’ll be able to tell them everything you know,” she says. “That’s the important part.”'],
   ['Just one more','The sentinel by the well falls back. The water settles. In it I see my own hand reaching for a second measure. I wanted the first cup to hide the route. The second was for me.\nIri had offered to take my place until the search ended. I knew I would spend every night imagining her feet going round and round.'],
   ['A small, sour thing','Piko splits a fruit. We take the seeds out very carefully. He gives me the bigger half.\n“I remembered her face today,” I tell him.\n“What did she look like?”\n“Frightened.”\nHe nods and chews. “Everybody keeps telling me how brave she was. I was beginning to think they had the wrong sister.”']
  ],
  decision:[
   ['Put Min in charge of the bloom','Min keeps the seeds under two locks. She gives the second key to the patients who asked for help.','Min’s first visitor asks to remember just one part of a terrible day. They work out a smaller dose together.'],
   ['Grow only the seedless fruit','We keep the painkilling flesh and burn the bloom. The attendants bring chairs to sit through the night with the patients.','The clinic starts a night kitchen. Between midnight and dawn it serves more tea than all the rest of the forest put together.']
  ],
  echo:[4,'Min has a standing invitation to the warm ward. The old patients have been saving a chair by the stove.','A runner delivers soup from the ridge. Min keeps the jar for packing medicine that needs to stay warm.']
 },
 {
  title:'The borrowed city',hook:'The capital’s map still shows a neighborhood that never had an address.',
  art:['The tiered capital and its aqueducts rise through the clouds.','Nera points at a small group of lights on a brass map.','Piko traces a bright thread on a celestial globe.','A worker lights a signal lamp above the clouds.'],
  scenes:[
   ['The view from above','From here the capital looks almost exactly like the model we carried in the Founding Parade. Furnaces at the roots. Schools and sleeping houses on the boughs. A bright crown among the clouds.\nThe model left out the stairs between them. Crown monkeys rode in baskets. My job was to pull the rope.'],
   ['Light duty','A beacon inscription promises a light in the heavens for every loyal worker. The monkeys tending the terrace laugh so hard when I read it out that one drops a bucket.\n“Look underneath,” she says. Each star is the end of a copper wire. We could see the city’s lights long after the city had forgotten our names.'],
   ['A fault in the map','Nera runs her nail around a cluster of lights below the last street on the map. She tells me the clerks called this the fault. They were told to subtract its lights from the population every morning.\n“How many?”\nShe doesn’t need to count. “Eighty, when they sent me away. There are children of their own down there now.”'],
   ['The sky census','The beacon keepers can send a signal to every end of the wire. If the lost district answers, we can give its people a place on the new map. Anyone with a pair of good eyes will see where they live.\nPiko wants to send a private signal first. It could take a week to carry the answer back by hand.'],
   ['One bright star','Piko climbs inside the globe and follows a thread to my ring. A light goes red as I sit down. For one hideous instant I think I’ve shut off the kitchens.\nThen I see a second light take the weight. I stand. It goes dim. I sit. It shines.\nSomewhere in the world a monkey is matching my stride.'],
   ['The blind spot','We get past the guardian by following the shadow of the mirror across the floor. Behind it is a row of little lenses aimed at the nursery beds.\nA supervisor could sit up here and count how often a child woke in the night. Someone has carefully rubbed butter over every lens. I hope she got away with it.'],
   ['Weather report','The keeper lifts a lantern. The lamps along the old causeway light one after another. They keep going past the edge of the city, across the reef, right out to the salt flats.\nThere is a pause. Then the lights answer in reverse order.\nIn my old job that meant the other runner wanted to change shifts.']
  ],
  decision:[
   ['Send a public invitation','We light a ring of beacons and let the district decide whether to answer. A single blue dot appears at its edge.','The new map has a district without a border. Its residents have sent the cartographers the name of a meeting place instead.'],
   ['Send a sealed invitation','Piko rolls the letter inside a reed and tucks it in the quietest corner of his bag.','The reply comes in a child’s handwriting. She has drawn a street map on the back and asked us not to copy it.']
  ],
  echo:[6,'The kitchen rings make a constellation of their own. We can tell which cooks are stirring soup.','Toru’s two-handed key lights a pair of stars so close together that Piko has to squint.']
 },
 {
  title:'The crown has no head',hook:'For six years the king has been signing orders in an empty room.',
  art:['A gold crown hangs by chains over two stone monkeys.','A seedling grows through the cushion of an empty throne.','A white-haired palace reader keeps a rack of keys behind a curtain.','Nera sets her old medallion on cracked marble.'],
  scenes:[
   ['The petitioners','Piko shows me a picture of his sister waiting here, years ago. There’s still a line outside the palace. The first monkey wants a new roof. The second has come to appeal a fine imposed on her grandmother. The third is selling tea to the first two.\n“They answer on Thursdays,” the tea seller says. He shrugs when I ask what day it is. Nobody wants to lose a good place in line.'],
   ['The tablets','In the royal tablets the first king is a fruit sorter with a beautiful tail. After a great flood he asks the smiths to send food where the footsteps are loudest. The next king makes a profession of listening.\nBy the last tablet the hungry have become very good at stamping their feet.'],
   ['An audience','We are admitted on a Thursday. A little tree is growing right through the velvet seat. The throne pronounces my name and offers condolences on my recent death.\nPiko bows. “We’re appealing that.”\nThe throne asks him to bring a signed statement from me. A laugh escapes from somewhere behind the curtain.'],
   ['The reader','An old proboscis monkey in a faded robe sits behind a bank of tubes. The last king died before I was born. This monkey, Sen, has spent his life fitting recorded words together to answer petitions.\nHe asks for a head start before I open the curtain. The monkey with the fine is his daughter.'],
   ['Three approved answers','The golden shrine pieces fit around a little speaking drum. I can make it say yes, wait, or for the good of the Orchard. There is a fourth key under the cloth.\nSen says that one used to let petitioners answer each other. His first duty as reader was to stuff the pipe with wool.'],
   ['The order','The guardian steps aside. Inside its helmet is a little red length of wire, trimmed flat at both ends. The emergency release.\nSen shows me the instruction that sealed the food stores during the Minute. It bears thirteen small stamps. Every district feared the others would take more than their share. Every district voted to close somebody else’s door.'],
   ['The thirteenth stamp','Nera lays her bronze sun on the marble. It fits the thirteenth impression. “There was a flood coming,” she says. “I thought the children would be safer if the gates shut first.”\nOutside, the petitioners start to talk to one another through the pipe. I hear somebody offer the first monkey a ladder.']
  ],
  decision:[
   ['Ask Sen to speak to the queue','I open the curtain. Sen stands on the stool so the people in the back can see him. “My name is Sen,” he says three times.','Sen’s daughter keeps the speaking drum. Every Thursday her father has to sit in the square and correct the answers it gives.'],
   ['Give him time to tell his daughter','We carry the throne into the sunlight while Sen slips through the kitchen. I take his place at the front of the line.','Sen returns with his daughter and a ledger of cancelled fines. She insists we start with the oldest.']
  ],
  echo:[2,'The recording of the nurse’s order plays back in the king’s voice. I can hear the join between the words.','The nurse gave me a name to ask for. A clerk called Sen signed the transfer.']
 },
 {
  title:'The low tide line',hook:'At low tide a bell under the reef rings from the inside.',
  art:['A great cracked bell lies beneath the water by a village on stilts.','A pearl diver passes a shell up to Piko’s boat.','A red cord ties a shell to a copper pipe under the bell.','Piko laughs with a shell held to his ear.'],
  scenes:[
   ['Three knocks','Three knocks shake the hull. Piko counts them on his fingers. Short, long, short. He knocks back.\nA small black-and-white head in enormous goggles surfaces beside the boat. “Would you mind not doing that?” says the diver. “You’ve just ordered forty lengths of drainpipe.”'],
   ['The reef seal','The diver’s name is Pip. She carves the tides into mother-of-pearl for the pilots. A single groove means safe passage. Two means wait. Three means somebody on the other side needs help.\nShe puts my wrist and a shell together. They make a perfect little set of stairs.'],
   ['A family resemblance','Pip turns the shell over. Three neat taps have been worn into the lip by a crooked thumbnail. Piko and his sister both have that thumb.\nFor the rest of the afternoon he sits on the gunwale, practicing the face he’s going to make when he finds her. He settles on a rather stern one.'],
   ['The ferry’s voice','A storm has filled the bell with gravel. We can clear it by opening the sluice and letting the tide do the work. The reef nursery is just downstream. Pip says we could take the gravel out by hand, one boatload a day.\nPiko looks at the shell and then at me. He can’t bring himself to ask.'],
   ['A speaking tube','The divers guide us down under the bell. A rope of bright red fibers binds a shell to a copper pipe. Out come two bubbles close together, then one, then a whole silver sentence.\nI put my jaw to the pipe. Someone is tapping out a work song I used to know all thirteen verses of.'],
   ['The password','Once the reef guardian leaves the channel, Pip brings the loose end of the tube aboard. Piko takes a very deep breath.\n“What did you do with my good hat?” he shouts.\nA long silence. Every bell on the line shivers. A small exhausted voice says, “You looked awful in that hat.”'],
   ['One seat left','So much for the stern face. Piko is laughing so hard he has to lie down. Iri’s voice comes and goes with the waves. She is below the salt flats. She can hear us only when she rounds the bottom of the wheel.\n“Tell the runner I kept a place,” she says. “And bring my brother. I owe him a hat.”']
  ],
  decision:[
   ['Open the sluice on the ebb','We hang nets to catch the worst of it. Clouds of white dust fill the water. The bell rings clear before the sun goes down.','Pip starts a coral nursery in the quiet bay. Piko sends his first month’s postage to pay for new nets.'],
   ['Clear the bell by hand','We bring the empty mail sacks down to the boats. It takes four tides and a good deal of singing.','The little reef fish move back under the bell. Pip teaches a whole class of young divers to listen for the drainpipe order.']
  ],
  echo:[8,'The public map marks this very dock as a meeting place. There are already half a dozen visitors from inland.','The child’s private map has a good likeness of Pip’s goggles. Pip requests a copy for her mother.']
 },
 {
  title:'A bridge with two beginnings',hook:'Each end of the broken bridge has a different account of who cut it.',
  art:['Two mountains face each other across the severed silk bridge.','A white weaver and a brown rigger compare two ends of a cable.','Piko and a weaver pull together at the old winch.','A procession carries lanterns over a bridge of luminous silk.'],
  scenes:[
   ['A knot halfway across','The old bridge hangs in ribbons. The west colony points to the clean ends of the ropes and says the east cut them. The east colony shouts back the exact same thing.\nSomething glitters halfway down the ravine. I lower a hook. A knot the size of my head comes up, still warm in the middle.'],
   ['A word for together','In the west, a knot pulled this way means pull with me. The east uses it to mean hold still. They used to have a third village in the middle to translate.\nThe last census gave the village a population of zero. It was built entirely over the gap. Nobody’s feet ever touched the ground.'],
   ['The two ends','The weaver and the rigger lay the ends on a table. Under the silk is a thin core of melted copper. The bridge carried a second load the night it fell.\nThe moment the kitchens locked, the whole region’s ration line had gone through that one cable. Both colonies cut it to stop the fire reaching the houses.'],
   ['What to carry','There is silk enough for one broad span or a pair of narrow ones. A broad span will take a loaded wagon and a heavy brass axle. Twin spans will let people come and go even if one fails again.\nThe weaver calls me over. “There’s a third village to think of this time.”'],
   ['The weight of a letter','I take the winch with Piko. He’s getting tired. I offer to empty his mailbag. He snarls at me.\nThen I see the addresses. Every envelope belongs to somebody from the vanished village. They have been waiting for the post for six rainy seasons.\nI put the strap over my shoulder. We haul together.'],
   ['The first crossing','The guardian lets us pass with the first load. The span hums and a dozen small faces appear over the edge. A whole village has stayed on the underside of the cliff, living in the old cable houses.\nThe first letter Piko delivers is an invitation to a wedding. The couple have a five-year-old daughter. She demands a second wedding.'],
   ['A place on the line','At the feast they show us a picture of Iri and the first cable crew crossing under the aurora. She marked a handhold on every upright. “When the wheel gives out,” she told them, “take a little of the weight.”\nThe weaver climbs up on the table. One by one the guests stand up and take hold of the rope.']
  ],
  decision:[
   ['Build a wide market bridge','We put the market on the middle platform and give the first stall to the village under the cliff.','The bridge carries a wagon on its first morning. The village in the middle collects its toll in news.'],
   ['Build twin footbridges','We weave a second way home. A little ladder from each span reaches the cable houses.','The villagers braid bells into both handrails. Two different notes tell them which side the visitor comes from.']
  ],
  echo:[5,'Toru sends a hammer from the storm bell. Both colonies recognize its note and fall silent long enough to listen.','The village bells sound from both ends. For once the two sides agree on what the signal means.']
 },
 {
  title:'The city beneath the salt',hook:'At the bottom of the world somebody is finishing my shift.',
  art:['Piko climbs toward the sun door in a pink salt canyon.','An underground market thrives beneath the aqueducts.','A tired Iri in a scarlet hood walks inside a giant wheel.','Two siblings reach through the spokes, almost touching.'],
  scenes:[
   ['The fourth footprint','At sunset the sun door throws three enormous shadows on the salt. Root, Bough and Crown. I stand in the space between them. A fourth outline appears under my feet, exactly my size.\nPiko goes through first. When he comes back he is carrying a bowl of soup. “They want to know what kept us.”'],
   ['The explorer seal','The clerk by the spring stamps my pass with a little carved stone. No occupation. No daily count. Just the impression of a bowl.\n“Do I show this when I eat?” I ask her.\nShe turns it over and points out the little scratches around the edge. It’s a recipe.'],
   ['The garden in the sky','Down here they have a school, three kitchens, a noisy paper mill and a shocking shortage of spoons. Every time somebody goes up to the surface they take a spoon as proof that the place is real.\nI have one in my bag. I’ve used it to dig roots for six years. On the handle is the small print of a tamarin’s thumb.'],
   ['A way out','The wheel keeps the air moving and the spring flowing. To free the runner inside it we need a second source of power. A crew can take turns at the capstan tonight. A channel from the spring could drive the wheel forever, but digging it will take every hand in the kitchens.\nThe whole room is waiting for somebody to give an order. Old habits.'],
   ['My other foot','There she is. A little older than the face I remember. Iri steps around the wheel and her left foot turns in at exactly the angle of mine.\n“For months we took turns pretending to be you,” she says. “I got the heel right first.”\nShe has taught a whole town to walk my walk. I laugh until I have to sit down. She keeps walking.'],
   ['Why the guardian stayed','When the guardian lowers its arms, a brood of little monkeys slides down its back. Half the painted warnings outside were for our benefit. The rest were to keep these children out of the gears.\nIri nods toward the great clutch. It will let go only when every district has accepted a share of the load. The lights above it are beginning to answer.'],
   ['Leave a place for me','Piko walks alongside the wheel, his hand a finger’s width from Iri’s. Through the spokes she tells me what the second bowl was for.\n“When we were small you walked for me. I couldn’t stand on my own yet. I ate because you kept coming back.”\nShe looks at the lights. “You thought you were taking my place. All that time I thought I was taking yours.”']
  ],
  decision:[
   ['Start a voluntary night shift','I write my name on the wall first. The next volunteer is the clerk with the little bowl stamp. We leave a gap after every name for a day off.','Nobody keeps a tally of hours. There is a much fought-over tally of who owes whom a bedtime story.'],
   ['Cut a channel from the spring','We close the kitchens for a day. The children bring us bread and make an elaborate game of getting underfoot.','The channel turns a little mill of its own. The first thing the town makes with the spare power is a box of spoons.']
  ],
  echo:[11,'An axle from the new market bridge arrives in a wagon. The drivers have brought the wedding cake too.','The first volunteers come over the twin spans, singing the two notes of the handrails.']
 }
];

export const endings=[
 {
  title:'Thirteen keys',art:1,alt:'Monkeys exchange keys around a sunlit courtyard with different kinds of fruit.',
  action:'Give every district its own key',cost:'Each community will set its own rules for the storehouses.',
  text:['I ask Toru to cut the master spindle into thirteen keys. It costs us the first harvest. The ferries wait in the wrong harbors and a great many squash go soft before we learn one another’s clocks.',
    'In the second rainy season I visit a stranded family in Sunstone. They’ve brought the wrong key. A small monkey has to run across the square to wake the keeper.',
    'I wait to see what she’ll do. She opens the door, grumbles about the hour and goes back to bed. I am absurdly happy to hear her grumble.']
 },
 {
  title:'The open bell',art:2,alt:'A circle of workers gathers under a restored bell with a rope within reach of everyone.',
  action:'Keep one bell under public watch',cost:'The old network can deliver every ration. Someone must guard the controls.',
  text:['The first bell I help build hangs low enough for a little monkey to pull. It sounds once for breakfast. Pulling it twice stops every machine in the city until a worker from each district has looked inside.',
   'On our third morning it rings twice. A baby has caught the rope with her tail. There is flour absolutely everywhere.',
   'A councilor proposes we raise the rope a little. I watch thirteen tired faces consider the idea. The baker finally shakes her head. “I’ll sweep.”']
 },
 {
  title:'An ordinary orchard',art:3,alt:'An old brass bell filled with earth shelters a green sapling beside an open kitchen.',
  action:'Take the counting engine apart',cost:'The kitchens will need hands at every meal until the new gardens grow.',
  text:['We take the Measure apart from the outside in. By the time we reach the center, the nursery has claimed the copper pipes for slides. The city eats cold beans for a month.',
   'There are mornings when I miss the old pear dropping neatly into a bowl. I can say this now without anyone deciding that I need treatment.',
   'Piko brings me the first fruit from the little tree we planted in the overturned bell. It has a worm in it. We split the pear carefully so the worm gets a fair piece.']
 }
];
