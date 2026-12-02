import {warBoards} from './war-boards.mjs';

// Boundaries follow adjacent cells. Only the listed ferry, bridge and pass routes connect separated land.
const DEFINITIONS = [
  {
    id: 'mediterranean-crossroads', name: 'Straits of Sicily', theme: 'mediterranean', feature: 'coast',
    era: '3rd century BCE', chapterId: 'punic-wars', chapterName: 'The Punic Wars', topic: 'Rome',
    description: 'Ferry a Roman army down the peninsula, sail from Carthage through the western ports, or hold the narrow approach to Syracuse.',
    sourceUrl: 'https://openstax.org/books/world-history-volume-1/pages/6-4-the-roman-republic',
    summary: 'Rome and Carthage fought for Sicily. Syracuse held power on the eastern coast, while Numidian kingdoms occupied the North African interior.',
    palette: {water:'#438b9c', deep:'#173b52', land:'#bf9b64', high:'#b98b64', light:'#e4c790', ink:'#4d3927', rim:'#9e7750'},
    nations: {
      R: {name:'Roman Republic', area:'Roman Italy', color:'#a84645', crest:'Eagle', caption:'Legions and ports of the Italian peninsula', portrait:'rome'},
      C: {name:'Carthage', area:'Punic ports', color:'#3c7e86', crest:'Galley', caption:'Trading cities and naval bases', portrait:'carthage'},
      S: {name:'Syracuse', area:'Syracusan Sicily', topic:'Greece', color:'#9b7d2f', crest:'Dolphin', caption:'Greek cities of eastern Sicily'},
      N: {name:'Massylii', area:'Eastern Numidia', color:'#786044', crest:'Horse', caption:'Numidian horsemen of the African highlands'},
    },
    layout: ['...fcpm', '.hh.hpf', '.hh..hh', 'cp..hhc', 'ppch.ph', 'cgch..h'],
    areaLayout: ['...RRRR', '.CC.RRR', '.CC..RR', 'NN..CCS', 'NNCC.SS', 'NNCC..S'],
    names: [
      'Etruscan Hills|Etruria|Rome|Apennine Gate', 'Aleria|Corsican Anchorage|Ostia|Latium|Samnite Forest',
      'Tharros|Olbia|Neapolis|Rhegion', 'Numidian Lookout|Cork Oak Plain|Lilybaeum|Panormus|Leontinoi',
      'Cirta|Medjerda Uplands|Utica|Gulf of Tunis|Akrai|Syracuse', 'Hill Citadel|Numidian Pastures|Bagradas Valley|Carthage|Heloros',
    ],
    seats: [['f1','e1','f2'], ['d6','c6','d5'], ['g5','f5','g4'], ['a5','a4','b5']],
    barriers: [['f2','g2','ridge'], ['b4','b3','river'], ['f3','f4','river'], ['b5','c5','ridge']],
    crossings: [
      ['c2','e2',8,'sea'], ['b3','a4',9,'sea'], ['c3','e4',10,'sea'], ['d5','e4',7,'sea'],
      ['g3','g4',7,'sea'], ['e4','f5',7,'trail'],
    ],
  },
  {
    id: 'northern-seas', name: 'The Danelaw Marches', theme: 'north-sea', feature: 'fjords',
    era: 'Late 9th century CE', chapterId: 'edington', chapterName: 'Alfred and Guthrum', topic: 'Scandinavia',
    description: 'The Severn divides the western hill forts from Mercia. Control the fords or take a slower coastal passage around the marshes.',
    sourceUrl: 'https://www.english-heritage.org.uk/learn/story-of-england/early-medieval/introduction',
    summary: 'Alfred of Wessex defeated Guthrum at Edington in 878. Welsh kingdoms, Mercia and Danish settlements shaped the surrounding frontiers.',
    palette: {water:'#507c8d', deep:'#233e54', land:'#71886b', high:'#818b7e', light:'#b6b795', ink:'#293b36', rim:'#566d66'},
    nations: {
      W: {name:'Wessex', area:'West Saxon shires', color:'#687847', crest:'Wyvern', caption:'Alfred’s West Saxon kingdom', portrait:'wessex'},
      D: {name:'Danish host', area:'Danish settlements', color:'#487c97', crest:'Longship', caption:'Danish forces and settlements in eastern England', portrait:'guthrum'},
      M: {name:'Mercia', area:'Mercian heartland', color:'#a3843f', crest:'Cross', caption:'Western Mercian towns along the Severn'},
      G: {name:'Gwynedd', area:'Gwynedd and its marches', color:'#835f77', crest:'Dragon', caption:'A Welsh kingdom of the western hills'},
    },
    layout: ['mf.c.hc','cprrpph','fmcmcfp','hpprrch','.h.frph','.hpcfhh'],
    areaLayout: ['GG.M.DD','GGMMMDD','GGMMDDD','GGMMWDD','.W.WWWW','.WWWWWW'],
    names: [
      'Eryri|Conwy Valley|Chester|Humber Mouth|York', 'Aberffraw|Dee Valley|River Dee|Trent Crossing|Repton|Danish Camp|Humber Haven',
      'Oak Downs|Marcher Ridge|Tamworth|Midland Heights|Derby|Sherwood|Lindsey', 'Welsh Landing|Hill Pastures|Worcester|Severn Ford|Thames Meadows|Thetford|East Anglian Haven',
      'Bristol Channel|Selwood|Avon Crossing|Winchester|Sussex Shore', 'Somerset Landing|Athelney|Edington|New Forest|Hamble Haven|South Downs',
    ],
    seats: [['f5','e5','f6'], ['f2','f1','g2'], ['c3','c2','d3'], ['a2','a1','b2']],
    barriers: [['b2','c2','river'],['b3','c3','ridge'],['d2','d3','river'],['e3','e4','river'],['d4','d5','wall'],['f4','f5','river']],
    crossings: [['b4','c4',7,'ford'],['c2','d2',6,'ford'],['d3','d4',5,'ford'],['g4','g5',9,'sea'],['a4','b5',9,'sea'],['b5','d5',8,'sea']],
  },
  {
    id: 'silk-frontier', name: 'Gates of the Silk Road', theme: 'silk-road', feature: 'steppe',
    era: 'Late 2nd century BCE', chapterId: 'han-xiongnu', chapterName: 'The Western Regions', topic: 'Ancient China',
    description: 'Follow the oasis chain through Loulan or turn north into the grasslands. The Tian Shan divides both routes until the mountain passes meet.',
    sourceUrl: 'https://whc.unesco.org/en/list/1442/',
    summary: 'Han frontier forts linked the Hexi Corridor to the Tarim Basin. Loulan lay near Lop Nur, the Wusun occupied the Ili country, and Xiongnu power extended across the northern steppe.',
    palette: {water:'#447d83', deep:'#2e4951', land:'#b69c62', high:'#967955', light:'#d6c392', ink:'#4c392a', rim:'#89714d'},
    nations: {
      H: {name:'Han Empire', area:'Han frontier', color:'#a65343', crest:'Banner', caption:'Fortified stations along the Hexi Corridor', portrait:'han'},
      X: {name:'Xiongnu', area:'Xiongnu steppe', color:'#786041', crest:'Horse', caption:'Steppe confederation north of the corridor', portrait:'xiongnu'},
      L: {name:'Loulan', area:'Loulan oases', color:'#438783', crest:'Reed', caption:'An oasis kingdom beside Lop Nur'},
      W: {name:'Wusun', area:'Wusun highlands', color:'#756989', crest:'Ibex', caption:'Pastoral communities around the Ili Valley'},
    },
    layout: ['mcgmggc','grggcgg','cmmmgmp','ppdcdcf','rcdrdpc','cprcppc'],
    areaLayout: ['WWWXXXX','WWWXXXX','WWWXXHH','LLLLLHH','LLLLHHH','LLLLHHH'],
    names: [
      'Ili Heights|Ili Camp|Summer Pastures|Altai Approach|North Steppe|Reed Grass|Steppe Encampment',
      'Horse Fair|Ili River|Wusun Grazing Grounds|Sky Meadow|Northern Ordu|Falcon Grass|East Pastures',
      'Highland Camp|Western Saddle|Tian Shan Crest|Mountain Gate|Southern Grasslands|Eastern Spur|Frontier Trail',
      'Tarim Road|Tamarisk Way|Sand Sea|Northern Caravanserai|Dune Crossing|Jade Gate|Poplar Stand',
      'Tarim Channel|Loulan|Salt Flats|Lop Nur|Gravel Expanse|Beacon Road|Dunhuang',
      'Oasis Town|Reed Track|Southern Marsh|Southern Oasis|Hexi Road|Post Station|Jiuquan',
    ],
    seats: [['g5','f5','g4'], ['e2','e1','f2'], ['b5','a5','b6'], ['b1','a1','b2']],
    barriers: [['b3','b4','ridge'],['c3','c4','ridge'],['e3','e4','ridge'],['f3','f4','ridge'],['d4','e4','ridge'],['f4','f5','wall']],
    crossings: [['a3','a4',7,'pass'],['d3','d4',8,'pass'],['g3','g4',6,'pass'],['a4','b5',5,'caravan'],['e5','f5',5,'caravan'],['e2','f3',5,'trail']],
  },
  {
    id: 'andean-passes', name: 'Road of the Condor', theme: 'andes', feature: 'andes',
    era: '15th century CE', chapterId: 'inca-chimu', chapterName: 'Coast and Cordillera', topic: 'Ancient Inca',
    description: 'Coastal roads run past the adobe courts of Chan Chan. Only three saddles cross the cordillera to the eastern terraces and cloud forest.',
    sourceUrl: 'https://www.metmuseum.org/de/toah/ht/08/sanc.html',
    summary: 'Chimú and Chincha prospered on the Pacific coast, Chachapoya communities lived in the northern cloud forests, and the Inca expanded from Cusco during the fifteenth century.',
    palette: {water:'#438495', deep:'#274958', land:'#979562', high:'#85816c', light:'#cbb991', ink:'#403d2d', rim:'#746b51'},
    nations: {
      I: {name:'Inca Empire', area:'Inca highlands', color:'#9b633e', crest:'Sun', caption:'Stone roads and terraced valleys around Cusco', portrait:'inca'},
      M: {name:'Chimú', area:'Chimú north coast', color:'#38887f', crest:'Wave', caption:'Irrigated coastal valleys ruled from Chan Chan', portrait:'chimu'},
      A: {name:'Chachapoya', area:'Northern cloud forest', color:'#707d53', crest:'Condor', caption:'Highland communities of the eastern slopes'},
      C: {name:'Chincha', area:'Chincha coast', color:'#99686b', crest:'Fish', caption:'A coastal trading polity in the south'},
    },
    layout: ['.hcmftf','.pcmtcf','hpdmfft','hpcmtct','.ctmtct','.hpmtcg'],
    areaLayout: ['.MMMAAA','.MMMAAA','MMMMAAA','CCCIIII','.CCIIII','.CCIIII'],
    names: [
      'Northern Landing|Lambayeque Valley|North Saddle|Cloudwood|Upper Terraces|Misty Trail',
      'Moche Fields|Chan Chan|Cordillera Spine|Hill Terraces|Kuélap|Forest Rise',
      'Huanchaco|Canal Plain|Dry Ravine|Wind Peak|Orchid Glen|Amazonas Foothills|Cliffside Plots',
      'Pacific Haven|Coastal Road|River Market|Central Saddle|High Crofts|Urubamba|Sacred Valley',
      'La Centinela|Chincha Valley|Snow Ridge|Maize Terraces|Cusco|Valley Steps',
      'Chincha Landing|South Coast Road|Southern Saddle|High Pastures|Highland Storehouses|Puna Grass',
    ],
    seats: [['f5','e5','g5'], ['c2','b2','c1'], ['f2','e2','g2'], ['b5','c5','b4']],
    barriers: [['d2','e2','ridge'],['d3','e3','ridge'],['d5','e5','ridge'],['b3','b4','river'],['f3','f4','ridge'],['c4','c5','river']],
    crossings: [['d1','e1',8,'pass'],['d4','e4',6,'pass'],['d6','e6',7,'pass'],['b4','b5',6,'ford'],['f4','f5',6,'pass']],
  },
  {
    id: 'valley-of-lakes', name: 'The Obsidian Lake', theme: 'mexico', feature: 'lakes',
    era: 'Late 15th century CE', chapterId: 'aztec-tlaxcala', chapterName: 'The Triple Alliance and Tlaxcala', topic: 'Ancient Aztec',
    description: 'Three causeways lead to Tenochtitlan. Canoes cross the lake to Texcoco while the eastern mountain passes guard Tlaxcala.',
    sourceUrl: 'https://www.metmuseum.org/ja/toah/ht/08/canm.html',
    summary: 'Tenochtitlan, Texcoco and Tlacopan formed the Triple Alliance. Beyond the mountains east of the basin, Tlaxcala remained independent.',
    palette: {water:'#418f99', deep:'#1c515e', land:'#98a269', high:'#838465', light:'#cbbe88', ink:'#344332', rim:'#778356'},
    nations: {
      M: {name:'Tenochtitlan', area:'Mexica lake towns', color:'#448c87', crest:'Eagle', caption:'The Mexica island capital and its southern approaches', portrait:'triple-alliance'},
      L: {name:'Tlaxcala', area:'Tlaxcalan highlands', color:'#a96e4b', crest:'Heron', caption:'Independent communities beyond the eastern passes', portrait:'tlaxcala'},
      T: {name:'Texcoco', area:'Acolhua shore', color:'#8c7299', crest:'Reed', caption:'Acolhua kingdom on the eastern lake shore'},
      P: {name:'Tlacopan', area:'Tepanec west shore', color:'#93824c', crest:'Flower', caption:'The western partner in the Triple Alliance'},
    },
    layout: ['cpw.wcp','pcw.hpf','ph.c.hf','ph.h.hc','wtcwhmp','cpttpcc'],
    areaLayout: ['PPP.TTT','PPP.TTT','PP.M.TT','PP.M.TL','MMMMTLL','MMMMLLL'],
    names: [
      'West Ridge|Maize Plain|North Reeds|Acolhua Marsh|Acolman|East Fields',
      'Tepanec Road|Tlacopan|Reed Wharf|Texcoco Quay|Texcoco|Eastern Pinewood',
      'Western Farms|West Causeway|Tenochtitlan|Eastern Landing|Tlaloc Foothills',
      'Southern Market|Chapultepec|Island Gardens|Coatlinchan|Highland Watch',
      'Western Marsh|Chinampa Fields|Coyoacan|Iztapalapa|Southern Landing|Mountain Gap|Tlaxcalan Fields',
      'Xochimilco|Canal Market|Southern Terraces|Chalco Road|Highland Track|Ocotelulco|Tizatlan',
    ],
    seats: [['d4','d3','d5'], ['g5','f5','g4'], ['f2','e2','g2'], ['b2','a2','c2']],
    barriers: [['f3','g3','ridge'],['f4','g4','ridge'],['f5','f6','ridge'],['e5','e6','ridge'],['b1','b2','river']],
    crossings: [
      ['b3','d3',5,'causeway'],['d3','f3',8,'canoe'],['d3','e2',7,'canoe'],['d4','b4',6,'causeway'],
      ['d4','d5',5,'causeway'],['e2','c2',9,'canoe'],['f5','g5',7,'pass'],['e6','f6',6,'pass'],
    ],
  },
];

const WIDTH = 1000;
const HEIGHT = 650;
const COLUMNS = 7;
const ROWS = 6;
const VIEW_BOX = Object.freeze([0, 0, WIDTH, HEIGHT]);
const TERRAIN = {
  c: "town",
  d: "desert",
  f: "forest",
  g: "grassland",
  h: "port",
  m: "ridge",
  p: "plain",
  r: "riverbank",
  t: "terrace",
  w: "marsh",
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

function buildTerritories(definition, geography) {
  const {vertices, horizontal, vertical} = geography;
  const territories = [];
  for (let row = 0; row < ROWS; row++) {
    const names = definition.names[row].split('|');
    let nameIndex = 0;
    for (let col = 0; col < COLUMNS; col++) {
      const terrain = TERRAIN[definition.layout[row][col]];
      if (!terrain) continue;
      const nation = definition.nations[definition.areaLayout[row][col]];
      if (!nation || !names[nameIndex]) throw new Error('Incomplete region in ' + definition.id + ' at ' + territoryId(col, row));
      const polygon = [
        vertices[row][col], horizontal[row][col], vertices[row][col + 1], vertical[row][col + 1],
        vertices[row + 1][col + 1], horizontal[row + 1][col], vertices[row + 1][col], vertical[row][col],
      ];
      const [x, y] = polygon.reduce(([x, y], [px, py]) => [x + px / polygon.length, y + py / polygon.length], [0, 0]);
      territories.push({
        id: territoryId(col, row), name: names[nameIndex++], terrain, area: nation.area, topic: nation.topic || definition.topic,
        nation: nation.name, nationColor: nation.color, row, column: col, x: Math.round(x), y: Math.round(y), polygon,
      });
    }
    if (nameIndex !== names.length) throw new Error('Extra region names in ' + definition.id + ' row ' + row);
  }
  return territories;
}

function roadBetween(a, b) {
  const terrains = [a.terrain, b.terrain];
  if (terrains.includes('ridge')) return [9, 'pass'];
  if (terrains.includes('desert')) return [8, 'caravan'];
  if (terrains.includes('marsh')) return [8, 'trail'];
  if (terrains.includes('forest')) return [7, 'trail'];
  return terrains.every(t => t === 'grassland') ? [4, 'trail'] : [6, 'road'];
}

function edgeKey(a, b) {
  return a < b ? a + ':' + b : b + ':' + a;
}

function buildConnections(definition, territories) {
  const byId = new Map(territories.map(t => [t.id, t]));
  const routes = new Map();
  const barriers = definition.barriers.map(([from, to, kind]) => {
    const a = byId.get(from);
    const b = byId.get(to);
    const shared = a.polygon.filter(p => b.polygon.includes(p));
    if (shared.length !== 3) throw new Error('Barrier must follow a shared edge in ' + definition.id + ': ' + from + '-' + to);
    // A corner can wrap around index zero of a polygon. Use the border midpoint to order the three vertices.
    const midpoint = shared.find(p => a.polygon.indexOf(p) % 2);
    const ends = shared.filter(p => p !== midpoint);
    return {from, to, kind, points:[ends[0], midpoint, ends[1]]};
  });
  const closed = new Set(barriers.map(b => edgeKey(b.from, b.to)));
  function connect(from, to, seconds, kind) {
    const key = edgeKey(from, to);
    if (!byId.has(from) || !byId.has(to) || closed.has(key)) {
      throw new Error('Invalid crossing in ' + definition.id + ': ' + from + ' to ' + to);
    }
    routes.set(key, {from, to, seconds, kind});
  }
  for (const a of territories) {
    const neighbors = [territoryId(a.column + 1, a.row), territoryId(a.column, a.row + 1)];
    for (const id of neighbors) {
      const b = byId.get(id);
      if (b && !closed.has(edgeKey(a.id, id))) connect(a.id, id, ...roadBetween(a, b));
    }
  }
  for (const route of definition.crossings) connect(...route);
  return {routes:[...routes.values()], barriers};
}

function artHref(name) {
  return new URL('./art/' + name, import.meta.url).href;
}

function createMap(definition) {
  const geography = boardGeometry(definition);
  const territories = buildTerritories(definition, geography);
  const {routes, barriers} = buildConnections(definition, territories);
  const nationEntries = Object.entries(definition.nations);
  const factions = nationEntries.map(([key, nation]) => ({
    id: nation.portrait ?? definition.id + '-' + key.toLowerCase(),
    name: nation.name, caption: nation.caption, crest: nation.crest, colors:[nation.color, definition.palette.light],
    portraitUrl: nation.portrait ? artHref('faction-' + nation.portrait + '.jpg') : null,
  }));
  const seats = definition.seats.map(([capital, ...holdings]) => ({capital, holdings}));
  const chapter = {
    id: definition.chapterId, name: definition.chapterName, era: definition.era, questionTopic: definition.topic,
    summary: definition.summary, sourceUrl: definition.sourceUrl, factions,
  };
  const thumbnailUrl = artHref('board-' + definition.id + '.jpg');
  return {
    id: definition.id, name: definition.name, isWarCampaign: warBoards.includes(definition), theme: definition.theme, era: definition.era, description: definition.description,
    viewBox: VIEW_BOX, artUrl: thumbnailUrl, thumbnailUrl, palette: definition.palette, territories, routes, barriers, geography,
    nations: factions.map(({name, colors}) => ({name, color: colors[0]})),
    chapters:[chapter], starts: {2: seats.slice(0, 2), 3: seats.slice(0, 3), 4: seats},
  };
}

DEFINITIONS.push(...warBoards);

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
