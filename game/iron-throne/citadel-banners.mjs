// Cell-local cloth bounds in the 448px keep sheets. Keep the original alpha,
// shading and stitching inside each rectangle; crowns and trim are contrasting.
// [x, y, width, height, cloth hue, kind]. Each row runs from level II to IV.
export const citadelBanners = {
  citadels: [
    // Lowland
    [
      [232,64,44,21,'gold','flag'],
      [133,125,31,19,'gold','flag'],
      [208,320,37,34,'gold','shield']
    ],
    [
      [239,39,41,18,'gold','flag'],
      [106,101,34,18,'gold','flag'],
      [350,131,25,15,'gold','flag'],
      [208,325,37,32,'gold','shield']
    ],
    [
      [239,14,21,14,'gold','flag'],
      [151,58,31,16,'gold','flag'],
      [109,96,20,13,'gold','flag'],
      [372,108,19,14,'gold','flag'],
      [207,316,36,34,'gold','shield']
    ],
    // Highland
    [
      [254,58,28,16,'blue','flag'],
      [120,93,27,17,'blue','flag'],
      [208,301,33,31,'blue','shield']
    ],
    [
      [270,37,31,15,'blue','flag'],
      [123,89,25,15,'blue','flag'],
      [209,309,33,30,'blue','shield']
    ],
    [
      [250,16,34,17,'blue','flag'],
      [119,56,25,15,'blue','flag'],
      [344,76,24,14,'blue','flag'],
      [66,107,22,14,'blue','flag'],
      [386,135,28,15,'blue','flag'],
      [209,305,32,30,'blue','shield'],
      [100,263,11,32,'blue','shield'],
      [155,299,14,36,'blue','shield'],
      [279,299,13,36,'blue','shield'],
      [331,267,11,33,'blue','shield']
    ],
    // Woodland
    [
      [208,307,32,29,'green','shield']
    ],
    [
      [209,313,30,28,'green','shield']
    ],
    [
      [209,308,33,29,'green','shield'],
      [70,247,11,39,'green','shield'],
      [163,314,14,46,'green','shield'],
      [275,314,15,44,'green','shield'],
      [367,263,11,34,'green','shield'],
      [383,255,12,36,'green','shield']
    ]
  ],
  // Harbor and sandstone paintings have bare domes and unmarked gates.
  'southern-keeps': [[], [], [], [], [], []]
};
