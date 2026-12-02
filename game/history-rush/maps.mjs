// Arena geography and historical scenarios.

const DEFINITIONS = [
  {
    id: "mediterranean-crossroads",
    name: "Mediterranean Crossroads",
    description: "Short sea lanes meet long inland roads. Hold a port to open a flank across the island chain.",
    layout: ["chppphc","phfpfhp","ph...hc","ph.h.hp","ph...hp","chppphc"],
    areaLayout: ["RRRGGMM", "RRRGGMM", "RR...MM", "RR.G.MM", "RR...GG", "RRRGGGG"],
    areas: {
      R: ["Western Mediterranean", "Rome"],
      G: ["Greek Shores", "Greece"],
      M: ["Macedonian Coast", "Macedonia"],
    },
    palette: {"water":"#4c9292","deep":"#244f63","land":"#b7985c","high":"#c6a55f","light":"#dec593","ink":"#463219","rim":"#9b8152"},
    feature: "coast",
    chapterIds: ["punic-wars","peloponnesian-war","chaeronea"],
    gates: [],
    bridges: [["b3","d4",7,"sea"],["d4","f3",7,"sea"],["b4","f4",12,"sea"],["b5","f5",10,"sea"],["b1","f1",10,"sea"]],
    routesOverride: [],
    names: ["Bronze Gate","Ochre Port","Cypress Road","Forum Heights","Pine Bluff","Limestone Quay","Marble Gate","Wax Road","Western Haven","Cypress Ridge","Saffron Plain","Olive Hills","Eastern Haven","Hill Road","Mosaic Fields","Lantern Harbor","Sundial Fort","Salt Garden","Trading Quay","Sunward Grove","Temple Isle","Pilgrim Wharf","Bronze Road","Terrace Fields","Anchor Bay","Sailmaker Coast","Amber Trail","Stone Citadel","White Cliffs","Grape Fields","Dry Plain","Olive Road","Seaward Dock","Aster Fortress"],
  },
  {
    id: "two-rivers",
    name: "Two Rivers",
    description: "Irrigated plains sit between two rivers. Multiple fords give a plan B when a rival seals a bank.",
    layout: ["cwrprwc","pprfrpp","wrrprrw","fprcrpf","prprprp","cwrrrwc"],
    areaLayout: ["AAAAPPP", "AAAAPPP", "AAASPPP", "SSSSSPP", "SSSSSPP", "SSSSSPP"],
    areas: {
      A: ["Upper Tigris", "Assyria"],
      S: ["Sumerian Plain", "Sumer"],
      P: ["Persian Borderlands", "Persia"],
    },
    palette: {"water":"#648d7a","deep":"#476454","land":"#b7965d","high":"#b28050","light":"#debf80","ink":"#493021","rim":"#8b5f38"},
    feature: "twin",
    chapterIds: ["lagash-umma","fall-of-nineveh","cyrus-and-lydia"],
    gates: [{"axis":"x","lines":[2,2,2,2,2,2],"open":[0,2,4,5],"seconds":7,"kind":"ford"},{"axis":"x","lines":[5,5,5,5,5,5],"open":[0,1,3,5],"seconds":7,"kind":"ford"}],
    bridges: [],
    routesOverride: [],
    names: ["West Gate","Reed Marsh","Silt Landing","Mudbrick Road","East Landing","Bird Marsh","East Gate","Date Fields","Brick Mound","Green Ford","Palm Garden","Copper Ferry","Dune Road","Clay Kilns","Marsh Outpost","Willow Bank","Levee Village","Canal Road","Wheat Landing","Sedge Ford","Thistle Marsh","Black Palm Grove","Ceramic Yard","Middle Ferry","Canal Citadel","Harvest Landing","Salt Flats","Tamarisk Grove","Sand Gate","Granary Bank","Blue Tile Road","Palm Ford","Twin Outlets","Caravan Track","Date Market","South Gate","Pale Marsh","Wetland Terrace","Old Reservoir","Southern Landing","Canal Mouth","Sun Gate"],
  },
  {
    id: "the-nile-ribbon",
    name: "The Nile Ribbon",
    threePlayerStarts: [
      { capital: "b2", holdings: ["a2","b3"] },
      { capital: "f2", holdings: ["g2","f3"] },
      { capital: "e5", holdings: ["f5","e6"] },
    ],
    description: "Race along the river or cross the slower desert tracks to reconnect a cut-off landing.",
    layout: ["cdrrdpc","ddrrddd","ddrrrdd","cdrrrdc","ddrrddd","cdrrdpc"],
    palette: {"water":"#428783","deep":"#23505a","land":"#bd9855","high":"#b7794b","light":"#e6c784","ink":"#553321","rim":"#9d733f"},
    feature: "nile",
    chapterIds: ["kadesh"],
    gates: [{"axis":"x","lines":[3,3,3,4,3,3],"open":[0,2,4,5],"seconds":7,"kind":"ford"}],
    bridges: [],
    routesOverride: [],
    names: ["North Desert Gate","Clay Dunes","West Delta","East Delta","Wind Cut","Date Road","North Oasis","Chalk Flats","Ivory Dunes","Lotus Grove","Reed Landing","Sun Track","Red Barrens","Palm Wells","Gold Sand","Stone Dunes","Western Reach","Flood Terrace","Eastern Reach","Fox Trail","Ochre Waste","West Oasis","Wind Dunes","Crocodile Ford","Blue Landing","Heron Bank","Rock Shelf","Eastern Oasis","Dust Track","Gilded Flats","Scribe Quay","Market Landing","Chert Ridge","Desert Path","Amber Sands","South Oasis","Copper Dunes","Papyrus Bend","South Landing","Caravan Dunes","Warm Valley","Sun Gate"],
  },
  {
    id: "northern-seas",
    name: "Northern Seas",
    description: "Fjords divide the coast. Fewer direct routes make ports and clearly timed coastal crossings matter.",
    layout: ["crf.frc","ffh.hff","pfh.hfp","p.h.h.p","fh...hf","crppprc"],
    palette: {"water":"#4e7182","deep":"#28435a","land":"#718667","high":"#818c85","light":"#a1aa8a","ink":"#233824","rim":"#516c5f"},
    feature: "fjords",
    chapterIds: ["edington"],
    gates: [],
    bridges: [["c2","e2",8,"sea"],["c3","e3",9,"sea"],["c4","e4",13,"sea"],["c4","b5",9,"sea"],["e4","f5",9,"sea"],["b5","f5",14,"sea"]],
    routesOverride: [],
    names: ["Wester Hall","Snow Ford","Pine Crest","Fir Head","Icy Ford","Eastern Hall","Driftwood","Raven Grove","Sealskin Port","Whale Harbor","Birch Wood","Longhouse Grove","Heather Land","Raven Bluff","West Fjord","East Fjord","Amber Woods","Turf Land","Slate Shelf","Storm Hook","Sleet Hook","East Shelf","Wolf Wood","Longship Sound","Trade Sound","Fir Thicket","Southern Hall","Salmon Bank","Thaw Pasture","Market Heath","Oar Meadow","Ice Bank","Snow Hall"],
  },
  {
    id: "silk-frontier",
    name: "Silk Frontier",
    description: "The grasslands favor fast flanks. Walled towns anchor open fronts with larger garrisons.",
    layout: ["cgmgmgc","gggmggg","pppcppp","gggcggg","ggggggg","cgcgcgc"],
    palette: {"water":"#5c818c","deep":"#3a4e59","land":"#a0a876","high":"#7e8c80","light":"#c4bd8a","ink":"#3c3e29","rim":"#777e56"},
    feature: "steppe",
    chapterIds: ["han-xiongnu"],
    gates: [],
    bridges: [["b2","c3",4,"trail"],["e2","f3",4,"trail"],["b5","c4",4,"trail"],["e4","f5",4,"trail"]],
    routesOverride: [],
    names: ["West Gate","Wind Downs","Marmot Ridge","High Meadow","Cloud Ridge","Sky Downs","East Gate","Horse Flats","Falcon Plain","Salt Grass","Stone Gate","Green Steppe","Wild Rye","Lark Fields","Dune Trail","Shell Plain","Loom Road","Jade Market","Ink Road","Drum Plain","Gale Trail","Saddle Ground","Amber Steppe","Orchard Path","Silk Garrison","Sheep Run","Grass Crossing","Raven Steppe","Longwind","Twilight Steppe","Larch Steppe","Open Prairie","Fox Prairie","Spear Hollow","Dry Grass","Glass Gate","Cricket Meadow","Western Market","Yellow Grass","Eastern Market","Dawn Field","Gate of Lanterns"],
  },
  {
    id: "andean-passes",
    name: "Andean Passes",
    description: "Ridges leave parallel passes. Use terraced towns to support a second route through the cloud forest.",
    layout: ["cftmtfc","fttmtff","ttcmctt","fftmtff","tttcttt","cftmtfc"],
    palette: {"water":"#5e8979","deep":"#394e4a","land":"#899366","high":"#7d8068","light":"#b9af83","ink":"#323727","rim":"#657660"},
    feature: "andes",
    chapterIds: ["inca-chimu"],
    gates: [{"axis":"x","lines":[3,3,3,3,3,3],"open":[0,2,4,5],"seconds":9,"kind":"pass"},{"axis":"x","lines":[4,4,4,4,4,4],"open":[0,2,4,5],"seconds":9,"kind":"pass"}],
    bridges: [],
    routesOverride: [["c3","d3",7,"pass"],["d3","e3",7,"pass"],["c5","d5",6,"pass"],["d5","e5",6,"pass"]],
    names: ["Cloud Gate","Condor Grove","Ochre Terrace","North Saddle","Frost Terrace","Fern Grove","Dawn Gate","Green Rise","Stone Steps","Terrace Slope","Cloud Peak","Winter Crofts","Bromeliad Walk","East Grove","High Cornfields","Maize Terrace","West Terrace Town","Wind Pass","East Terrace Town","Ridge Crofts","Dawn Terrace","Cinchona Grove","Orchid Trail","Stone Wall","Cloud Ridge","Llama Trail","Fern Slope","Hummingbird Woods","South Steps","Stone Terraces","Cliff Path","River Pass","Andean Market","Garden Slopes","Qhapaq Road","High Sun Gate","Hanging Forest","Sun Terrace","South Saddle","Twin Terraces","Cloudwood","High Moon Gate"],
  },
  {
    id: "valley-of-lakes",
    name: "Valley of Lakes",
    threePlayerStarts: [
      { capital: "b2", holdings: ["b1","c2"] },
      { capital: "f2", holdings: ["f1","e2"] },
      { capital: "c5", holdings: ["b5","c6"] },
    ],
    description: "Close a quick causeway or slip across one of the longer canoe routes into the back line.",
    layout: ["cwpppwc","wwh.hww","ph.h.hp","ph.h.hp","wwh.hww","cwpppwc"],
    palette: {"water":"#58908a","deep":"#366565","land":"#9fab71","high":"#788b62","light":"#c1b985","ink":"#3b3f28","rim":"#7c825a"},
    feature: "lakes",
    chapterIds: ["aztec-tlaxcala"],
    gates: [],
    bridges: [["c2","d3",6,"causeway"],["d3","e2",6,"causeway"],["b3","d3",10,"canoe"],["d3","f3",10,"canoe"],["d3","d4",4,"causeway"],["b4","d4",11,"canoe"],["d4","f4",11,"canoe"],["c5","d4",6,"causeway"],["d4","e5",6,"causeway"]],
    routesOverride: [],
    names: ["West Market","Marsh Terrace","Hill Fields","North Road","Sunlit Fields","Blue Marsh","East Market","Gourd Marsh","Reed Bend","North Garden Port","Trade Landing","Heron Marsh","Lake Edge","Chili Plots","Eel Bay","Island Market","Bird Bay","Bean Fields","Salt Garden","Canoe Wharf","Stone Temple Isle","Heron Dock","Reed Garden","Green Mat","Stone Reeds","South Quay","South Floating Garden","Canal Wall","Marsh Gate","Ember Market","Sedge Bank","Sunflower Fields","South Road","Pumpkin Fields","Lake Terrace","Dawn Market"],
  },
  {
    id: "niger-bend",
    name: "Niger Bend",
    threePlayerStarts: [
      { capital: "b2", holdings: ["b1","c2"] },
      { capital: "f2", holdings: ["f1","e2"] },
      { capital: "c6", holdings: ["c5","b6"] },
    ],
    description: "Fast river towns can form a long front. Caravan paths let an army keep its supply through dry country.",
    layout: ["cgrrrgc","ggrprgg","gprcrpg","rgpccgr","cgrrrgc","cgpggpc"],
    palette: {"water":"#759775","deep":"#4d6f59","land":"#aa9961","high":"#a37752","light":"#cfbb78","ink":"#513a22","rim":"#8e7647"},
    feature: "niger",
    chapterIds: ["mali-songhai"],
    gates: [],
    bridges: [["a1","b2",6,"caravan"],["g1","f2",6,"caravan"],["b5","c6",6,"caravan"],["f5","e6",6,"caravan"],["c1","e1",5,"river"],["c3","e3",5,"river"],["c5","e5",5,"river"]],
    routesOverride: [],
    names: ["Western Gate","Grain Grass","Date Quay","Northern Bend","Rising Sand Port","Dawn Meadow","Eastern Gate","Baobab Pasture","Cotton Plain","Pottery Quay","Mound Road","Fishing Village","Sahel Grass","Dry Scrub","Lizard Meadow","Trade Field","Clay Landing","River Market","East Wharf","Yellow Road","Millet Meadow","Salt Landing","Thorn Pasture","Net Road","Scholar's Court","Clay Fort","Open Grass","Light Ford","West Caravan Gate","Tall Grass","Fisher Bend","Southern Bend","Stillwater Landing","Dried Outwash","East Caravan Gate","Dust Gate","Soft Grass","Caravan Road","Hare Fields","Palm Pasture","Fallow Track","River Gate"],
  },
  {
    id: "aegean-city-states",
    name: "Greece · Aegean City-States",
    capitals: ["e4", "b6", "a1", "g1"],
    thumbnailUsesBoard: true,
    description: "March through Central Greece and the Peloponnese or cross the Aegean islands for a sea flank.",
    layout: ["cfmpphc", "ffp.h.h", "hppch.h", ".hcphh.", "pfmp.hh", "cpmh.hc"],
    areaLayout: ["NNNNNNI", "CCC.C.I", "CCCCC.I", ".PPCCI.", "PPPP.II", "PPPP.II"],
    areas: {
      N: ["Northern Greece", "Greece"],
      C: ["Central Greece", "Greece"],
      P: ["Peloponnese", "Greece"],
      I: ["Aegean Islands", "Greece"],
    },
    palette: { water: "#59a099", deep: "#204d63", land: "#b59e63", high: "#caad71", light: "#ecd3a0", ink: "#3a3928", rim: "#91884e" },
    feature: "coast",
    chapterIds: ["peloponnesian-war"],
    gates: [],
    bridges: [
      ["a3", "a5", 8, "sea"], ["e2", "g2", 10, "sea"], ["e3", "g3", 9, "sea"],
      ["f4", "g3", 8, "sea"], ["g3", "g5", 9, "sea"], ["d6", "f6", 10, "sea"],
    ],
    routesOverride: [
      ["f1", "g1", 8, "sea"], ["g1", "g2", 8, "sea"], ["g2", "g3", 7, "sea"],
      ["e3", "e4", 6, "sea"], ["e4", "f4", 7, "sea"], ["f4", "f5", 6, "sea"],
      ["f5", "g5", 8, "sea"], ["f5", "f6", 9, "sea"], ["g5", "g6", 10, "sea"],
    ],
    names: [
      "Dodona", "Pindus", "Mount Olympus", "Tempe Pass", "Pherae", "Pagasae", "Thasos",
      "Ambracia", "Aetolia", "Lamia", "Eretria", "Lesbos",
      "Naupactus", "Delphi", "Boeotia", "Thebes", "Chalcis", "Chios",
      "Aegium", "Corinth", "Megara", "Athens", "Andros",
      "Elis", "Olympia", "Arcadia", "Argos", "Delos", "Kos",
      "Messenia", "Sparta", "Taygetus", "Gytheion", "Kydonia", "Knossos",
    ],
  },
  {
    id: "punic-sea",
    name: "Rome · The Punic Sea",
    capitals: ["f1", "d6", "a3", "g5"],
    thumbnailUsesBoard: true,
    description: "Italy and North Africa field armies on opposite shores. Hold Sicily, Sardinia, or the Balearic Islands to open new routes.",
    layout: ["cfhmccc", "phh.hpc", "ch.h.hc", "ch.h.hh", "ch...hc", "cphchpc"],
    areaLayout: ["WWWIIII", "WWW.III", "WW.S.II", "WW.S.IZ", "AA...ZZ", "AAAAAAA"],
    areas: {
      W: ["Iberia and the Western Coast", "Rome"],
      I: ["Italy", "Rome"],
      S: ["Corsica and Sardinia", "Rome"],
      Z: ["Sicily", "Rome"],
      A: ["North Africa", "Rome"],
    },
    palette: { water: "#478b93", deep: "#203c57", land: "#b48c5c", high: "#c89b6c", light: "#f0d3a0", ink: "#493229", rim: "#a0754b" },
    feature: "coast",
    chapterIds: ["punic-wars"],
    gates: [],
    bridges: [
      ["c2", "d3", 9, "sea"], ["d3", "e2", 8, "sea"], ["d4", "f4", 11, "sea"],
      ["b4", "d4", 12, "sea"], ["d4", "c6", 10, "sea"], ["d4", "e6", 10, "sea"],
      ["e6", "f5", 8, "sea"],
    ],
    routesOverride: [
      ["a3", "b3", 6, "sea"], ["a4", "b4", 7, "sea"], ["b2", "b3", 7, "sea"],
      ["b3", "b4", 6, "sea"], ["a4", "a5", 11, "sea"], ["b4", "b5", 9, "sea"],
      ["d3", "d4", 6, "sea"], ["f4", "g4", 5, "sea"], ["f4", "f5", 8, "sea"],
      ["f5", "f6", 9, "sea"], ["g5", "g6", 10, "sea"],
    ],
    names: [
      "Emporion", "Pyrenees", "Massalia", "Alpine Pass", "Etruria", "Rome", "Samnium",
      "Ilerda", "Tarraco", "Rhône Mouth", "Ostia", "Latium", "Capua",
      "Saguntum", "Ebusus", "Corsica", "Neapolis", "Tarentum",
      "Carthago Nova", "Mallorca", "Sardinia", "Rhegium", "Messana",
      "Numidia", "Hippo Regius", "Lilybaeum", "Syracuse",
      "Cirta", "Bagradas", "Utica", "Carthage", "Hadrumetum", "Byzacium", "Thapsus",
    ],
  },
  {
    id: "macedon-and-boeotia",
    name: "Macedonia · Road to Chaeronea",
    capitals: ["d1", "g6", "a6", "g1"],
    thumbnailUsesBoard: true,
    description: "Mountain passes link the Macedonian heartland to Thessaly and Boeotia. The Euboean coast offers an eastern bypass.",
    layout: ["cmfcfhc", "pfcrphp", "fmmp.h.", "ppcrph.", "fmfchhp", "cftcrpc"],
    areaLayout: ["NNNNNNN", "NNNNNNN", "TTTT.E.", "TTTTTE.", "PPPPPEE", "PPBBBBB"],
    areas: {
      N: ["Macedonian Heartland", "Macedonia"],
      T: ["Thessaly", "Macedonia"],
      P: ["Phocis and the Passes", "Greece"],
      E: ["Euboea and the Coast", "Greece"],
      B: ["Boeotia", "Greece"],
    },
    palette: { water: "#63858c", deep: "#2e485d", land: "#a49966", high: "#b5a37c", light: "#e3c9a0", ink: "#423a29", rim: "#837d5b" },
    feature: "coast",
    chapterIds: ["chaeronea"],
    gates: [{ axis: "x", lines: [2, 2, 2, 2, 2, 2], open: [0, 2, 4, 5], seconds: 8, kind: "pass" }],
    bridges: [["d4", "f3", 11, "sea"]],
    routesOverride: [
      ["f2", "f3", 9, "sea"], ["f3", "f4", 8, "sea"], ["e4", "f4", 7, "sea"],
      ["e5", "f5", 6, "sea"], ["f5", "f6", 6, "sea"], ["g5", "g6", 7, "sea"],
    ],
    names: [
      "Edessa", "Vermion", "Lynkestis", "Pella", "Therma", "Acanthus", "Olynthus",
      "Aegae", "Beroea", "Dion", "Haliacmon", "Pydna", "Potidaea", "Torone",
      "Upper Pindus", "Olympus", "Tempe", "Larissa", "Skiathos",
      "Trikka", "Pharsalus", "Pherae", "Pagasai", "Iolcus", "Oreus",
      "Oeta", "Thermopylae", "Amphissa", "Elateia", "Atalante", "Chalcis", "Eretria",
      "Delphi", "Parnassus", "Lebadeia", "Chaeronea", "Cephisus", "Orchomenus", "Thebes",
    ],
  },
];

const CHAPTERS = [
  ["punic-wars", "The Punic Wars", "Rome", "264–146 BCE", "https://openstax.org/books/world-history-volume-1/pages/6-4-the-roman-republic", "Rome and Carthage clashed over western Mediterranean power, beginning with a struggle for Sicily.",
    ["rome","Roman Republic","Italian republic with growing sea power","Eagle","#ad4640","#ffe1a0"],
    ["carthage","Carthage","North African trading city and maritime power","Galley","#356f9b","#e8d9a7"],
  ],
  ["peloponnesian-war", "The Peloponnesian War", "Greece", "431–404 BCE", "https://www.pbs.org/empires/thegreeks/background/37_p1.html", "Athens and Sparta led opposing alliances during the war.",
    ["athens","Athens","City at the head of the Delian League","Owl","#368f9d","#dcecad"],
    ["sparta","Sparta","City at the head of the Peloponnesian League","Shield","#b35043","#f6d481"],
  ],
  ["chaeronea", "Chaeronea", "Macedonia", "338 BCE", "https://academic.oup.com/edited-volume/61673/chapter-abstract/548753637", "Philip II faced an alliance led by Athens and Thebes at Chaeronea.",
    ["macedon","Macedon","Kingdom led by Philip II","Star","#7465a3","#f7d691"],
    ["theban-alliance","Athens & Thebes","Allies in the southern Greek coalition","Hoplite","#ac853f","#e6e6b6"],
  ],
  ["lagash-umma", "Lagash and Umma", "Sumer", "Third millennium BCE", "https://oi.uchicago.edu/sites/default/files/uploads/shared/docs/sumerians.pdf#page=68", "Records describe the neighboring city-states’ long dispute over border land.",
    ["lagash","Lagash","City-state of the southern plain","Vulture","#555e91","#e3c797"],
    ["umma","Umma","City-state bordering Lagash","Reeds","#a06b28","#f2dd9b"],
  ],
  ["fall-of-nineveh", "The Fall of Nineveh", "Assyria", "612 BCE", "https://www.iranicaonline.org/articles/babylonian-chronicles/", "Babylonian and Median armies took Nineveh in 612 BCE.",
    ["assyria","Neo-Assyrian Empire","Empire whose capital stood at Nineveh","Lion","#983d4b","#f0ce9d"],
    ["babylon-medes","Babylon & the Medes","Alliance opposing the Assyrian Empire","Gate","#3c7097","#e6c18e"],
  ],
  ["cyrus-and-lydia", "Cyrus and Lydia", "Persia", "Mid-6th century BCE", "https://www.iranicaonline.org/articles/croesus/", "Cyrus II and Croesus competed for control of western Anatolia.",
    ["persia","Achaemenid Persia","Empire of Cyrus II","Sun","#af4c4b","#e9d8a5"],
    ["lydia","Lydia","Western Anatolian kingdom ruled by Croesus","Coin","#8470aa","#f0c577"],
  ],
  ["kadesh", "The Battle of Kadesh", "Ancient Egypt", "13th century BCE", "https://resources.metmuseum.org/resources/metpublications/pdf/Assyria_to_Iberia_Art_and_Culture_in_the_Iron_Age.pdf#page=107", "Egypt under Ramesses II and the Hittite Empire under Muwatalli fought at Kadesh. The match board draws on Nile terrain.",
    ["egypt","New Kingdom Egypt","Kingdom under Ramesses II","Lotus","#347997","#ffd894"],
    ["hittites","Hittite Empire","Anatolian empire under Muwatalli","Stag","#a77d43","#fae2aa"],
  ],
  ["edington", "Edington", "Scandinavia", "878 CE", "https://historicengland.org.uk/listing/heritage-gateway/results/record/0d636742-8028-4a8c-8b7c-e1f9aaf2d338/212115", "Wessex under Alfred and the Danish army under Guthrum met at Edington. The match board depicts a stylized northern coast.",
    ["wessex","Wessex","Kingdom led by Alfred","Oak","#458675","#e9df9f"],
    ["guthrum","Guthrum’s army","Danish army led by Guthrum","Longship","#466c97","#d9e3a7"],
  ],
  ["han-xiongnu", "Han and Xiongnu", "Ancient China", "Western Han era", "https://education.asianart.org/resources/an-introduction-to-the-han-dynasty/", "The Han court used diplomacy and military expeditions in dealing with the Xiongnu.",
    ["han","Han Dynasty","Empire with fortified frontier posts","Banner","#a6463c","#f8d78b"],
    ["xiongnu","Xiongnu","Steppe confederation on the Han frontier","Horse","#7e6542","#f0db98"],
  ],
  ["inca-chimu", "Inca and Chimú", "Ancient Inca", "Late 15th century CE", "https://www.metmuseum.org/de/toah/ht/08/sanc.html", "The Inca conquered the Chimú capital of Chan Chan during their northward expansion.",
    ["inca","Inca Empire","Andean empire with Cusco at its center","Sun Disc","#bf743b","#ffe29b"],
    ["chimu","Chimú Kingdom","Coastal kingdom centered at Chan Chan","Wave","#468277","#e9ddac"],
  ],
  ["aztec-tlaxcala", "Triple Alliance and Tlaxcala", "Ancient Aztec", "Late Postclassic period", "https://academic.oup.com/edited-volume/34663/chapter-abstract/295349895", "Tlaxcala remained independent despite repeated attempts at conquest by its powerful neighbors.",
    ["triple-alliance","Aztec Triple Alliance","Coalition including Tenochtitlan, Texcoco and Tlacopan","Turquoise","#2c8785","#f8d89a"],
    ["tlaxcala","Tlaxcala","Independent rival to the east of the lakes","Heron","#a76e40","#fee3a0"],
  ],
  ["mali-songhai", "Mali and Songhai", "Ancient Mali", "15th century CE", "https://www.metmuseum.org/de/exhibitions/sahel-art-empire-sahara/inside-the-exhibition", "Mali’s control of Gao and Timbuktu gave way to Songhai during the fifteenth century.",
    ["mali","Mali Empire","Empire tied to trans-Saharan trade networks","Baobab","#b5703a","#fce0a4"],
    ["songhai","Songhai","River power with a center at Gao","River","#487e9b","#f4dfa4"],
  ],
];

const WIDTH = 1000;
const HEIGHT = 650;
const COLUMNS = 7;
const ROWS = 6;
const VIEW_BOX = Object.freeze([0, 0, WIDTH, HEIGHT]);
const TERRAIN = {
  c: { id: "town", capacity: 8 },
  d: { id: "desert", capacity: 6 },
  f: { id: "forest", capacity: 6 },
  g: { id: "grassland", capacity: 6 },
  h: { id: "port", capacity: 6 },
  m: { id: "ridge", capacity: 7 },
  p: { id: "plain", capacity: 6 },
  r: { id: "riverbank", capacity: 6 },
  t: { id: "terrace", capacity: 7 },
  w: { id: "marsh", capacity: 6 },
};

function hashSeed(value) {
  let hash = 2166136261;
  for (const character of String(value)) {
    hash = Math.imul(hash ^ character.codePointAt(0), 16777619);
  }
  return hash >>> 0;
}

function randomSource(seed) {
  let value = hashSeed(seed);
  return () => {
    value = (Math.imul(value, 1664525) + 1013904223) >>> 0;
    return value / 2 ** 32;
  };
}

function territoryId(column, row) {
  return `${String.fromCharCode(97 + column)}${row + 1}`;
}

function boardGeometry(definition) {
  const rand = randomSource(definition.id);
  const phase = rand() * Math.PI * 2;
  const vertices = Array.from({ length: ROWS + 1 }, (_, row) =>
    Array.from({ length: COLUMNS + 1 }, (_, column) => {
      const left = 62;
      const top = 55;
      const x = left + column * (WIDTH - 2 * left) / COLUMNS;
      const y = top + row * (HEIGHT - 2 * top) / ROWS;
      return [
        Math.round(x + Math.sin(row * .9 + phase + column * .24) * 22 + (rand() - .5) * 34),
        Math.round(y + Math.cos(column * .72 + phase + row * .34) * 18 + (rand() - .5) * 26),
      ];
    }),
  );
  const splitEdge = (first, second, amplitude) => [
    Math.round((first[0] + second[0]) / 2 + (rand() - .5) * amplitude),
    Math.round((first[1] + second[1]) / 2 + (rand() - .5) * amplitude),
  ];
  const horizontal = vertices.map((row) =>
    row.slice(0, -1).map((point, column) => splitEdge(point, row[column + 1], 27)),
  );
  const vertical = vertices.slice(0, -1).map((row, index) =>
    row.map((point, column) => splitEdge(point, vertices[index + 1][column], 27)),
  );
  return { vertices, horizontal, vertical };
}

function buildTerritories(definition, geometry) {
  const { vertices, horizontal, vertical } = geometry;
  const territories = [];
  for (let row = 0; row < ROWS; row += 1) {
    for (let column = 0; column < COLUMNS; column += 1) {
      const terrain = TERRAIN[definition.layout[row][column]];
      if (!terrain) continue;
      const polygon = [
        vertices[row][column], horizontal[row][column], vertices[row][column + 1], vertical[row][column + 1],
        vertices[row + 1][column + 1], horizontal[row + 1][column], vertices[row + 1][column], vertical[row][column],
      ];
      const [x, y] = polygon.reduce(([sumX, sumY], [px, py]) => [sumX + px / 8, sumY + py / 8], [0, 0]);
      const area = definition.areas?.[definition.areaLayout[row][column]];
      territories.push({
        id: territoryId(column, row),
        name: definition.names[territories.length],
        ...(area ? { area: area[0], topic: area[1] } : {}),
        x: Math.round(x),
        y: Math.round(y),
        column,
        row,
        polygon,
        terrain: terrain.id,
        garrisonCap: terrain.capacity,
      });
    }
  }
  if (territories.length !== definition.names.length || territories.some(({ name }) => !name)) {
    throw new Error(`Territory names do not match the ${definition.id} layout`);
  }
  if (definition.areas && territories.some(({ area }) => !area)) {
    throw new Error(`Question areas do not match the ${definition.id} layout`);
  }
  return territories;
}

function adjacentRoute(definition, from, to) {
  if (from.row === to.row) {
    const gate = definition.gates.find((entry) =>
      entry.axis === "x" && entry.lines[from.row] === Math.max(from.column, to.column),
    );
    if (gate) return gate.open.includes(from.row) ? { seconds: gate.seconds, kind: gate.kind } : null;
  }

  const pair = [from.terrain, to.terrain];
  if (definition.feature === "niger" && pair.every((terrain) => terrain === "riverbank" || terrain === "town")) {
    return { seconds: 4, kind: "river" };
  }
  if (definition.feature === "nile" && pair.every((terrain) => terrain === "riverbank")) {
    return { seconds: 4, kind: "river" };
  }
  if (definition.feature === "niger" && pair.includes("grassland")) {
    return { seconds: 7, kind: "caravan" };
  }
  if (pair.includes("ridge")) return { seconds: 9, kind: "pass" };
  if (pair.includes("desert")) return { seconds: 8, kind: "trail" };
  if (pair.includes("marsh")) return { seconds: 8, kind: "trail" };
  if (pair.includes("forest")) return { seconds: 7, kind: "trail" };
  if (pair.every((terrain) => terrain === "grassland")) return { seconds: 4, kind: "trail" };
  return { seconds: 6, kind: "road" };
}

function buildRoutes(definition, territories) {
  const territoryById = new Map(territories.map((territory) => [territory.id, territory]));
  const routes = new Map();
  const connect = (from, to, seconds, kind) => {
    if (!territoryById.has(from) || !territoryById.has(to)) {
      throw new Error(`Invalid ${definition.id} route ${from}–${to}`);
    }
    routes.set([from, to].sort().join("-"), { from, to, seconds, kind });
  };
  for (const from of territories) {
    const neighbors = [
      from.column < COLUMNS - 1 ? territoryById.get(territoryId(from.column + 1, from.row)) : null,
      from.row < ROWS - 1 ? territoryById.get(territoryId(from.column, from.row + 1)) : null,
    ];
    for (const to of neighbors) {
      if (!to) continue;
      const route = adjacentRoute(definition, from, to);
      if (route) connect(from.id, to.id, route.seconds, route.kind);
    }
  }
  for (const bridge of definition.bridges) connect(...bridge);
  for (const override of definition.routesOverride) connect(...override);
  return [...routes.values()];
}

function buildStarts(definition, territories, routes) {
  const territoryById = new Map(territories.map((territory) => [territory.id, territory]));
  const connected = (id) => routes.flatMap(({ from, to, seconds }) => {
    if (from !== id && to !== id) return [];
    return [{ id: from === id ? to : from, seconds }];
  });
  const centrality = ({ id }) => {
    const { column, row } = territoryById.get(id);
    return Math.abs(column - 3) + Math.abs(row - 2.5);
  };
  const capitalLayouts = {
    2: ["a1", "g6"],
    3: ["a1", "g1", "d6"],
    4: ["a1", "g1", "g6", "a6"],
  };
  return Object.fromEntries(Object.entries(capitalLayouts).map(([count, defaults]) => {
    const capitals = definition.capitals?.slice(0, Number(count)) ?? defaults;
    const taken = new Set(capitals);
    const seats = capitals.map((capital) => {
      const holdings = connected(capital)
        .filter(({ id }) => !taken.has(id))
        .sort((a, b) => centrality(a) - centrality(b) || a.seconds - b.seconds || a.id.localeCompare(b.id))
        .slice(0, 2)
        .map(({ id }) => id);
      if (holdings.length !== 2) throw new Error(`Starting capital ${capital} has fewer than two holdings`);
      holdings.forEach((id) => taken.add(id));
      return { capital, holdings };
    });
    return [count, seats];
  }));
}

function artHref(name) {
  return new URL(`./art/${name}`, import.meta.url).href;
}

const chapterById = new Map(CHAPTERS.map(([id, name, questionTopic, era, sourceUrl, summary, ...factions]) => [id, {
  id,
  name,
  questionTopic,
  era,
  sourceUrl,
  summary,
  factions: factions.map(([factionId, factionName, caption, crest, background, highlight]) => ({
    id: factionId,
    name: factionName,
    caption,
    crest,
    colors: [background, highlight],
    portraitUrl: artHref(`faction-${factionId}.jpg`),
  })),
}]));

function createMap(definition) {
  const geography = boardGeometry(definition);
  const territories = buildTerritories(definition, geography);
  const routes = buildRoutes(definition, territories);
  const starts = buildStarts(definition, territories, routes);
  if (definition.threePlayerStarts) starts[3] = definition.threePlayerStarts;
  const artUrl = artHref(`${definition.id}.svg`);
  return {
    id: definition.id,
    name: definition.name,
    description: definition.description,
    viewBox: VIEW_BOX,
    artUrl,
    thumbnailUrl: definition.thumbnailUsesBoard ? artUrl : artHref(`${definition.id}-painted.jpg`),
    palette: definition.palette,
    chapters: definition.chapterIds.map((id) => chapterById.get(id)),
    territories,
    routes,
    starts,
    geography,
  };
}

export const MAPS = Object.freeze(DEFINITIONS.map(createMap));
export const MAP_BY_ID = Object.freeze(Object.fromEntries(MAPS.map((map) => [map.id, map])));

export function selectMap({ mapId = "random", players = 4, seed = 0, previousMapId = null } = {}) {
  const supported = MAPS.filter((map) => map.starts[players]);
  if (!supported.length) throw new RangeError("History Rush supports two to four factions");
  if (mapId !== "random") {
    const requested = supported.find((map) => map.id === mapId);
    if (!requested) throw new RangeError(`Unknown History Rush map: ${mapId}`);
    return requested;
  }

  const remaining = supported.filter((map) => map.id !== previousMapId);
  const pool = remaining.length ? remaining : supported;
  return pool[hashSeed(`map:${seed}`) % pool.length];
}

export function selectChapter(map, { chapterId = "random", seed = 0 } = {}) {
  if (chapterId !== "random") {
    const requested = map.chapters.find((chapter) => chapter.id === chapterId);
    if (!requested) throw new RangeError(`Unknown chapter for ${map.name}: ${chapterId}`);
    return requested;
  }
  return map.chapters[hashSeed(`chapter:${seed}`) % map.chapters.length];
}

export function cartographyDefinition(id) {
  return DEFINITIONS.find((item) => item.id === id);
}
