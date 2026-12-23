// Bounds in native pixels relative to each cell. Only recolor matching cloth
// inside them, preserving gold stitching, carved shop signs and painted roofs.
export const localBanners = {
  wards: [
    [[95,14,53,29,'gold','flag'],[78,101,26,25,'gold','shield']], // wall
    [[132,35,26,44,'gold','shield']], // market
    [[45,34,37,32,'blue','flag'],[122,22,39,31,'blue','flag'],
      [31,120,10,24,'blue','shield'],[98,124,11,23,'blue','shield']], // envoy office
    [[63,101,22,36,'blue','shield']], // chancery
    [], // workshop
    [[33,82,13,22,'blue','shield']], // shipyard
    [[70,103,17,31,'purple','shield']], // intelligence office
    [], [], [], // storehouse, merchant guild, harbor
    [[23,107,14,29,'red','shield'],[67,102,25,32,'red','shield'],
      [122,108,14,28,'red','shield']], // barracks
    [[87,22,32,18,'red','flag'],[72,67,27,44,'red','shield']], // archery range
    [], // stable
    [[30,69,27,50,'red','shield']], // siege works
    [], // armory
    [[83,98,24,38,'red','shield']], // great granary
    [], [], [], // arsenal, great stable, foundry
    [[33,37,22,12,'red','flag'],[72,15,27,15,'red','flag'],
      [130,31,29,15,'red','flag'],[61,70,23,36,'red','shield']] // palace
  ],
  // No baked-in heraldry on the terrain or regional starting keeps.
  atlas: Array.from({length:16},()=>[]),
  biomes: Array.from({length:4},()=>[]),
  emberkeep: [
    [[327,11,61,31,'gold','flag'],[169,114,56,31,'gold','flag'],
      [405,451,49,55,'gold','shield']]
  ]
};
