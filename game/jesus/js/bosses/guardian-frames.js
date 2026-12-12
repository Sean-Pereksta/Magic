// Trim bounds in the original painted sheets (left, top, right, footline).
// All poses face left and use one scale per actor, including crouches.
// The two middle Jordan poses interlock. Their facing edges are slightly
// inset to prevent a pale fringe on the hand and wave at mobile scale.
export const GUARDIAN_FRAMES = {
  countryside: { sheet:"guardians-1", poses:[
    [8,6,305,250], [349,3,599,248], [615,39,946,250], [970,55,1250,250],
  ]},
  sea: { sheet:"guardians-1", poses:[
    [23,284,303,565], [324,277,606,564], [612,309,942,570], [986,314,1260,567],
  ]},
  desert: { sheet:"guardians-1", poses:[
    [7,572,290,865], [329,572,587,863], [589,602,944,863], [974,615,1258,865],
  ]},
  jordan: { sheet:"guardians-1", poses:[
    [10,880,296,1218], [310,877,574,1219], [586,896,947,1218], [964,926,1256,1217],
  ]},
  city: { sheet:"guardians-2", poses:[
    [43,2,297,286], [351,1,631,286], [645,39,963,286], [1019,55,1286,287],
  ]},
  catacombs: { sheet:"guardians-2", poses:[
    [28,300,294,587], [352,301,621,585], [632,334,965,585], [1005,373,1289,586],
  ]},
  mountains: { sheet:"guardians-2", poses:[
    [16,595,296,888], [337,594,620,887], [630,623,968,885], [1003,641,1292,886],
  ]},
  cedar: { sheet:"guardians-2", poses:[
    [16,895,294,1196], [334,896,600,1197], [613,915,965,1193], [993,936,1288,1192],
  ]},
  ruins: { sheet:"guardians-3", poses:[
    [26,21,307,282], [339,12,610,280], [614,49,947,282], [963,67,1256,283],
  ]},
  garden: { sheet:"guardians-3", poses:[
    [21,311,304,598], [349,307,601,599], [611,339,945,595], [983,359,1244,598],
  ]},
  storm: { sheet:"guardians-3", poses:[
    [27,615,292,884], [317,613,613,880], [616,625,955,879], [977,650,1251,882],
  ]},
  gates: { sheet:"guardians-3", poses:[
    [24,894,295,1217], [303,892,586,1215], [589,928,955,1213], [958,953,1251,1211],
  ]},
};

// All strike images use this sheet. The bolt and flood can span the arena.
export const STRIKE_FRAMES = {
  thorn: [10,0,352,356], root:[364,0,718,356], fire:[737,0,1065,356], rock:[1092,10,1440,350],
  wave:[7,366,357,693], water:[383,398,703,670], bolt:[758,364,1043,705], iron:[1098,365,1437,697],
  seal:[0,707,361,1074], shadow:[368,705,713,1079], beacon:[786,708,1010,1061], wind:[1101,707,1424,1067],
};

export function guardianPose(boss) {
  switch (boss.state) {
    case "TELL": return 1;
    case "ATTACK": return 2;
    case "DEFEATED": case "VULNERABLE": return 3;
    case "RECOVER": return boss.stateTime > .5 ? 3 : 0;
    default: return 0;
  }
}
