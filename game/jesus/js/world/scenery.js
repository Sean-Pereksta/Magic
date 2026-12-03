import { choose, clamp, overlaps, seededRandom } from "../common.js";

// Each grouping has a silhouette and smaller details from the same landscape.
// Freestanding art only. Hanging ivy and awnings need a wall attachment.
const GROUPS = {
  countryside: [["olive-tree","olive-shrub","wildflowers"],["cypress-tree","tall-grass","fence"],["hay-bale","amphorae","tall-grass"]],
  desert: [["date-palm","agave","water-amphorae"],["thorn-tree","thorn-scrub","dry-grass"],["camp-tent","fossil-rock","water-amphorae"]],
  city: [["market-stall","market-crates","amphorae"],["potted-cypress","flowerpots","potted-olive"],["arch","amphorae","flowerpots"]],
  mountains: [["wind-pine","alpine-shrub","blue-ferns"],["cedar","white-flowers","alpine-shrub"],["rope-anchor","mountain-urns","timber-crates"]],
  ruins: [["fig-tree","ferns","cave-mushrooms"],["ivy-column","ivy-bust","shattered-amphorae"],["altar","blue-crystals","ferns"]],
  storm: [["wind-pine","heather","wind-grass"],["split-tree","thorn-scrub","wet-moss"],["torn-shelter","fallen-timber","heather"]],
};
const EDGE = 18;
const stable = p => ["ground","platform"].includes(p.kind) && p.w >= 76 &&
  !p.dead && !p.open && !p.temporary && !p.switchId && !p.unlockIds && p.visualKind !== "bridge";
const bounds = e => ({x:e.x,y:e.y-e.h,w:e.w,h:e.h});

export function dressScenery(chunk, biome, prefix) {
  const random = seededRandom(chunk.seed ^ 0x7c4f829a);
  const decks = chunk.platforms.filter(stable);
  // Snap authored trees, fences and arches too. Leave gates, clues and the
  // chamber backdrop in their gameplay coordinates.
  chunk.props = chunk.props.filter(e => {
    if (!e.artFrame || e.switchId || e.topAligned) return true;
    const center = e.x + e.w / 2;
    const deck = decks.find(p => p.y === e.y && center >= p.x && center <= p.x+p.w);
    if (!deck) return false;
    // Borrowed crossings keep their route signs but use local artwork.
    if (biome !== "countryside") {
      if (e.artFrame === "cypress-tree") e.artFrame = GROUPS[biome][1][0];
      if (e.artFrame === "fence") e.artFrame = GROUPS[biome][0][1];
    }
    e.w = Math.min(e.w,deck.w-2*EDGE);
    e.x = clamp(center-e.w/2,deck.x+EDGE,deck.x+deck.w-EDGE-e.w);
    e.groundId = deck.id;
    return true;
  });
  const blocked = [
    ...chunk.platforms, ...chunk.switches, ...chunk.pickups,
    ...chunk.hazards.filter(h => !["wind","chase"].includes(h.type)),
    ...chunk.props.filter(e => e.artFrame || e.kind === "checkpoint").map(bounds),
  ];
  const groups = GROUPS[biome], theme = choose(groups,random);
  chunk.scenery = [];
  for (const p of decks) {
    const group = random() < .52 ? theme : choose(groups,random);
    const sections = Math.ceil(p.w/350), span = p.w/sections;
    for (let i=0; i<sections; i++) {
      const left = p.x+i*span+EDGE, right = left+span-2*EDGE;
      const reverse = random()<.5;
      // Alternate open stretches, small tufts and grouped landmarks.
      if (random() < .16) continue;
      const large = span >= 155 && random() < .68;
      const count = span >= 220 ? 2+Math.floor(random()*2) : 1;
      for (let j=0; j<count; j++) {
        const hero = large && !j;
        const artFrame = group[hero ? 0 : 1+(j%2)];
        const w = Math.min(right-left,hero ? 92+random()*74 : 32+random()*34);
        const h = hero ? Math.min(206,w*1.72) : w*1.15;
        for (const t of [j ? 1 : .14, .5, j ? 0 : 1]) {
          const x = left+(reverse ? 1-t : t)*(right-left-w);
          const box = {x:x-5,y:p.y-h-6,w:w+10,h:h+5};
          if (blocked.some(b=>overlaps(box,b))) continue;
          const e = {id:prefix+":scenery:"+chunk.scenery.length,chunkIndex:chunk.index,
            groundId:p.id,x,y:p.y,w,h,artFrame,kind:artFrame,flip:random()<.5,
            phase:random()*Math.PI*2,opacity:hero?.78:.91};
          chunk.scenery.push(e);
          blocked.push(bounds(e));
          break;
        }
      }
    }
  }
}
