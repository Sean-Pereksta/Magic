// Sculpt in local rig space. Fixed details share the indexed surface and
// vertex paint of the joint they move with. No texture fetches or extra lights.
const { PI, sin, cos } = Math;
const sides = [-1, 1];

class Surface {
  constructor() {
    this.positions = [];
    this.colors = [];
    this.faces = [];
  }

  point(x, y, z, color, light = 1) {
    this.positions.push(x, y, z);
    this.colors.push(color.r * light, color.g * light, color.b * light);
  }

  // The seam is shared, so highlights flow continuously around each ring.
  rings(count, steps, emit, closed = false) {
    const base = this.positions.length / 3;
    for (let row = 0; row <= steps; row++) {
      for (let i = 0; i < count; i++) {
        const a = i * 2 * PI / count;
        emit(row, sin(a), cos(a));
        if (row === 0) continue;
        const first = base + (row - 1) * count;
        const p = first + i, q = first + (i + 1) % count;
        // Closed forms end in a pole. Skip zero-area cap triangles.
        if (!closed || row !== 1) this.faces.push(p, p + count, q);
        if (!closed || row !== steps) this.faces.push(q, p + count, q + count);
      }
    }
  }

  oval(color, x, y, z, w, h, d, count = 10, steps = 6, tilt = 0) {
    const c = cos(tilt), s = sin(tilt);
    this.rings(count, steps, (row, u, v) => {
      const phi = PI * row / steps;
      const dx = u * w * sin(phi), dy = v * h * sin(phi);
      this.point(x + dx * c - dy * s, y + dy * c + dx * s, z - d * cos(phi), color, 0.94 + v * 0.06 * sin(phi));
    }, true);
  }

  // Slices along Y, specified bottom to top. Bulge the haunch and
  // taper through the wrist without spending a capsule on every bone.
  upright(rows, count = 10) {
    this.rings(count, rows.length - 1, (row, u, v) => {
      const [y, z, width, depth, color] = rows[row];
      this.point(u * width, y, z - v * depth, color, 0.92 + 0.08 * v);
    });
  }

  whiskers(cream, cat) {
    const rootX = cat ? 0.064 : 0.016, reach = cat ? 0.235 : 0.06;
    for (const side of sides) for (let i = -1; i <= 1; i++) {
      this.rings(3, 4, (row, u, v) => {
        const t = row / 4;
        const r = (cat ? 0.0024 : 0.00062) * (1 - t * 0.86);
        this.point(side * (rootX + (reach - 0.18 * reach * i * i) * t),
          (cat ? -0.06 : -0.009) + reach * ((0.046 + t * 0.12) * i + 0.055 * sin(PI * t) - t * 0.11) + v * r,
          (cat ? -0.188 : -0.059) + reach * (-0.18 * t + t * t * 0.44) - side * u * r, cream, 1 - t * 0.5);
      });
    }
  }
}

// Derive the constructors from the bundled Three.js so browser, offline
// and headless builds run exactly the same code.
function sculptor(sample) {
  const Geometry = Object.getPrototypeOf(sample.geometry.constructor.prototype).constructor;
  const Attribute = sample.geometry.attributes.position.constructor;
  const color = hex => new sample.material.color.constructor(hex);
  const finish = (surface, colorSize = 3) => {
    const geometry = new Geometry();
    geometry.setAttribute("position", new Attribute(new Float32Array(surface.positions), 3));
    geometry.setAttribute("color", new Attribute(new Float32Array(surface.colors), colorSize));
    geometry.setIndex(surface.faces);
    geometry.computeVertexNormals();
    geometry.computeBoundingSphere();
    return geometry;
  };
  const material = (roughness = 0.86) => new sample.material.constructor({ vertexColors: true, roughness });
  const fur = material();
  function dress(node, surface, paint = fur) {
    node.geometry = surface instanceof Surface ? finish(surface) : surface;
    node.material = paint;
    node.position.set(0, 0, 0);
    node.rotation.set(0, 0, 0);
    node.scale.setScalar(1);
    return node;
  }
  return { color, finish, material, dress };
}

function coat(rig, kit, cat, pepper) {
  const { color, dress } = kit;
  const base = pepper ? color(0xd8d1c3) : rig.body.material.color.clone().lerp(color(cat ? 0xc37f50 : 0xe1ac77), cat ? 0.24 : 0.15);
  const stripe = pepper ? color(0x655a5c) : base.clone().multiplyScalar(cat ? 0.36 : 0.66);
  const cream = color(pepper ? 0xfff5d8 : 0xffe1bd);
  const blush = color(cat ? 0xda8278 : 0xe39b8f);
  const shadow = base.clone().lerp(cream, 0.43);
  const shape = new Surface();
  // The belly follows the same silhouette as the spine and never floats
  // when a mouse squeezes into cover or a cat coils up to jump.
  const steps = cat ? 22 : 12;
  shape.rings(cat ? 20 : 14, steps, (row, u, v) => {
    const p = PI * row / steps, r = sin(p), z = -cos(p);
    const y = v * r;
    const tabby = cat && v > -0.1 && Math.abs(sin(8.5 * z + v * 1.7)) < 0.49 && z > -0.63;
    const pigment = y < -0.43 ? cream : y < -0.25 ? shadow : tabby ? stripe : base;
    shape.point(u * r * (cat ? 1 - 0.1 * r : 1 + z * 0.17), y + 0.07 * z, z, pigment, 0.87 + 0.19 * y);
  }, true);
  // Keep the original body transform, which also drives tunnel squeezing.
  const body = rig.body;
  const p = body.position.clone(), scale = body.scale.clone();
  dress(body, shape);
  body.position.copy(p);
  body.scale.copy(scale);
  if (cat) {
    const chest = new Surface();
    chest.rings(18, 12, (row, u, v) => {
      const a = row / 12 * PI, r = sin(a), z = -cos(a);
      const bib = z < -0.45 && v < 0.6 && Math.abs(u * r) < 0.63;
      chest.point(0.168 * u * r, 0.166 * v * r - 0.027 * z, 0.203 * z,
        bib || v * r < -0.53 ? cream : base, 0.87 + v * r * 0.11);
    }, true);
    dress(rig.chest, chest).position.set(0, 0.29, -0.221);
    const rump = new Surface();
    rump.rings(18, 14, (row, u, v) => {
      const a = PI * row / 14, r = sin(a), z = -cos(a);
      const tabby = cos(z * 10 + 2.3 * v) < -0.45 && v > -0.32;
      rump.point(0.191 * u * r, 0.163 * v * r, 0.221 * z, tabby ? stripe : base, 0.88 + v * r * 0.15);
    }, true);
    dress(rig.root.getObjectByName("cat-rump"), rump).position.set(0, 0.29, 0.245);
    for (const part of [...rig.root.children]) {
      if (part.name === "cat-back-stripe" || part.name === "cat-bib") part.removeFromParent();
    }
  } else rig.root.getObjectByName("mouse-belly")?.removeFromParent();
  return { base, stripe, cream, blush, shadow };
}

function headShape(rig, kit, coat, cat) {
  const { base, stripe, cream, shadow } = coat;
  const { color, dress } = kit;
  const face = new Surface();
  const head = rig.headPivot;
  const skull = head.getObjectByName(cat ? "cat-head" : "mouse-head");
  // A single continuous bridge from brow to snout. The dark brow bars and
  // pale blaze are painted at the vertices, not separate floating patches.
  const count = cat ? 32 : 18, steps = cat ? 17 : 11;
  face.rings(count, steps, (row, u, v) => {
    const phi = row * PI / steps;
    const r = sin(phi), z = -cos(phi), x = u * r, y = v * r;
    const jaw = Math.max(0, -z);
    const stripeMask = cat && ((y > 0.5 && z < 0.5 && (Math.abs(u) < 0.09 || Math.abs(Math.abs(u) - 0.39) < 0.07))
      || (Math.abs(x) > 0.65 && z < 0.24 && (Math.abs(v) < 0.001 || Math.abs(v + 0.19) < 0.07 || Math.abs(v - 0.19) < 0.07)));
    const blaze = z < -0.4 && Math.abs(x) < (cat ? 0.08 : 0.18) + Math.max(0, 0.32 - y) * 0.6;
    const pigment = blaze || y < -0.49 ? cream : stripeMask ? stripe : y < -0.34 ? shadow : base;
    if (cat) face.point(x * (0.173 - y * 0.014), y * 0.15 - 0.009 * jaw, z * 0.157, pigment, 0.95 + y * 0.12);
    else face.point(x * 0.044 * (1 - 0.24 * jaw), y * 0.041 - jaw * 0.008, z * 0.049, pigment, 0.94 + y * 0.13);
  }, true);
  for (const part of [...head.children]) {
    if (part.isLine || part.name === "cat-cheek" || part.name === "eye-glint" || part.name === "mouse-muzzle") part.removeFromParent();
  }
  if (rig.whiskers) rig.whiskers.length = 0;
  if (cat) {
    // The jaw hinge references this unit sphere, including on pounce.
    const muzzle = head.getObjectByName("cat-muzzle");
    muzzle.position.set(0, -0.068, -0.143);
    muzzle.scale.set(0.075, 0.046, 0.061);
    muzzle.material = muzzle.material.clone();
    muzzle.material.color.copy(cream);
    for (const side of sides) {
      face.oval(cream, side * 0.052, -0.058, -0.143, 0.066, 0.049, 0.06, 14, 8, side * 0.14);
      face.oval(stripe, side * 0.069, 0.076, -0.111, 0.038, 0.009, 0.019, 10, 4, side * 0.16);
      for (const [x,y,z] of [[0.049,-0.049,-0.203],[0.069,-0.061,-0.201],[0.052,-0.073,-0.201]]) {
        face.oval(color(0x945945), side*x, y, z, 0.004, 0.003, 0.003, 5, 3);
      }
    }
  } else {
    face.oval(cream, 0, -0.01, -0.041, 0.025, 0.018, 0.032, 12);
  }
  face.whiskers(color(0xffedcd), cat);
  dress(skull, face);
  const nose = cat ? rig.nose : head.getObjectByName("mouse-nose");
  const snout = new Surface();
  const ink = color(cat ? 0x723536 : 0x522936);
  snout.upright([
    [-1, 0, 0, 0, ink], [-0.72, -0.15, 0.45, 0.56, ink],
    [0.02, -0.06, 1, 0.96, coat.blush], [0.6, 0, 0.91, 0.78, coat.blush],
    [0.89, 0, 0, 0, color(0xffc8b6)]
  ], 12);
  dress(nose, snout, kit.material(0.36));
  if (cat) {
    nose.position.set(0, -0.033, -0.208);
    nose.scale.set(0.033, 0.021, 0.016);
  } else {
    nose.position.set(0, -0.005, -0.071);
    nose.scale.set(0.009, 0.007, 0.008);
  }
  return nose;
}

function ears(rig, kit, coat, cat) {
  const { base, stripe, blush, shadow } = coat;
  for (const [index, pivot] of rig.ears.entries()) {
    const shape = new Surface();
    const side = index ? 1 : -1;
    if (cat) {
      // Rounded triangle with curled dark tips and a recessed pink concha.
      shape.rings(14, 8, (row, u, v) => {
        const t = row / 8;
        const r = (1 - t) ** 0.75;
        const inner = v > 0.52 && row > 0 && row < 7;
        shape.point(side * (0.037 * t - 0.016) + u * 0.089 * r,
          -0.032 + 0.184 * t, (inner ? 0.006 : 0) - v * 0.059 * r + t * 0.018,
          inner ? blush : t >= 0.75 ? stripe : v > 0.15 ? shadow : base, inner ? 0.56 + t * 0.48 : 1);
      });
    } else {
      const colors = [blush, blush, blush, shadow, base, base, stripe, stripe];
      const radii = [0, 0.51, 0.73, 0.85, 1, 0.98, 0.71, 0];
      const depth = [-0.002,-0.004,-0.008,-0.009,-0.006,0,0.006,0.009];
      shape.rings(14, 7, (row, u, v) => {
        shape.point(0.026 * u * radii[row], 0.03 * v * radii[row], depth[row], colors[row], 0.92 + 0.15 * v * radii[row]);
      }, true);
    }
    if (cat) {
      // Close the ear base so the underside is solid from mouse height.
      shape.oval(base, -side * 0.016, -0.032, 0, 0.09, 0.01, 0.06, 12, 4);
    }
    kit.dress(pivot.children[0], shape).name = cat ? "cat-ear" : "mouse-ear";
    pivot.remove(pivot.children[1]);
  }
}

function eyes(rig, kit, cat) {
  const eyeNodes = cat ? rig.eyes : rig.headPivot.children.filter(part => part.name === "mouse-eye");
  const { color, dress } = kit;
  const ink = color(0x1b1220), white = color(0xffffff);
  const iris = kit.material(0.28);
  const lens = kit.material(0.14);
  if (cat) iris.emissive.copy(eyeNodes[0].material.color).multiplyScalar(0.5);
  const pupils = [];
  for (const [index, eye] of eyeNodes.entries()) {
    const side = index ? 1 : -1;
    const shape = new Surface();
    if (cat) {
      const gold = eye.material.color.clone().lerp(color(0xffc15c), 0.37);
      const bright = gold.clone().lerp(color(0xffe395), 0.47);
      const radii = [0, 0.35, 0.74, 0.88, 0.94, 1, 0.96, 0];
      const depth = [-0.017,-0.016,-0.013,-0.009,-0.006,-0.002,0.004,0.012];
      shape.rings(20, 7, (row,u,v) => {
        shape.point(0.045 * u * radii[row], 0.042 * v * radii[row], depth[row],
          row > 3 ? ink : v < 0 ? bright : gold, 1 - 0.34 * v * radii[row]);
      }, true);
      const pupil = eye.children[0];
      eye.remove(eye.children[1]);
      const glass = new Surface();
      glass.oval(ink, 0, 0, -0.016, 0.014, 0.035, 0.006, 12, 6);
      glass.oval(white, 0.009, 0.014, -0.023, 0.008, 0.008, 0.003, 8, 5);
      glass.oval(white, -0.008, -0.007, -0.022, 0.003, 0.003, 0.002, 6, 4);
      dress(pupil, glass, lens);
      pupils.push(pupil);
      dress(eye, shape, iris);
      eye.position.set(side * 0.075, 0.028, -0.144);
      eye.rotation.y = -side * 0.41;
    } else {
      shape.oval(ink, 0, 0, 0, 0.0096, 0.0106, 0.008, 10, 6);
      shape.oval(white, 0.0025, 0.0032, -0.007, 0.0027, 0.0027, 0.0017, 6, 4);
      shape.oval(white, -0.0027, -0.002, -0.0074, 0.001, 0.001, 0.0007, 5, 3);
      dress(eye, shape, lens);
      eye.position.set(side * 0.0285, 0.009, -0.029);
      eye.rotation.y = -side * 0.66;
    }
    eye.castShadow = eye.userData.__hearthmouseOriginalCastShadow = false;
  }
  return { eyes: eyeNodes, pupils };
}

function legs(rig, kit, coat, cat) {
  const { cream, base, shadow, stripe, blush } = coat;
  if (cat) {
    const paws = new Surface();
    paws.upright([
      [-0.218,0,0.032,0.034,cream], [-0.18,0,0.042,0.045,cream],
      [-0.145,0.009,0.043,0.047,cream], [-0.139,0.009,0.042,0.047,shadow],
      [-0.121,0.008,0.045,0.048,base], [-0.077,0,0.047,0.049,base],[-0.055,0,0,0,base],
    ]);
    paws.oval(cream, 0,-0.214,-0.015,0.064,0.035,0.076,12,6);
    for (let toe = -1; toe <= 1; toe++) paws.oval(cream, toe*0.036, -0.228, -0.067 + Math.abs(toe)*0.01, 0.023, 0.022, 0.036, 7, 4);
    const feet = kit.finish(paws);
    const upper = [false, true].map(back => {
      const shape = new Surface();
      shape.upright([
        [-0.14,0,0,0,stripe],[-0.11,0,0.047,0.048,base],
        [-0.078,0,0.05,0.055,stripe],[-0.059,0,0.055,0.058,base],
        [-0.018,back ? -0.03 : 0,back ? 0.076 : 0.061,back ? 0.096 : 0.071,base],
        [0.044,0,back ? 0.08 : 0.064,back ? 0.098 : 0.07,base],
        [0.089,0,0.05,0.063,base],[0.115,0,0,0,base]
      ],12);
      return kit.finish(shape);
    });
    for (const [i, leg] of rig.legs.entries()) {
      kit.dress(leg.children[0], upper[+(i >= 2)]).name = "cat-thigh";
      kit.dress(leg.children[1], feet).name = "cat-paw";
      leg.remove(leg.children[2]);
    }
  } else {
    const foot = new Surface();
    foot.oval(shadow, 0,-0.004,0,0.012,0.021,0.014,8,5);
    foot.oval(blush, 0,-0.019,-0.007,0.013,0.007,0.021,8,4);
    for (let toe = -1; toe <= 1; toe++) foot.oval(blush, toe*0.008, -0.022, -0.022, 0.0049, 0.005, 0.011, 5, 3);
    const feet = kit.finish(foot);
    for (const paw of rig.paws) kit.dress(paw.children[0], feet);
  }
}

function tail(rig, kit, coat, cat) {
  // Two joints per painted section. Preserve every original pivot so the
  // tail still follows the turn, but halve its draw calls.
  const length = cat ? 0.105 : 0.025;
  const { base, stripe, blush, cream } = coat;
  for (let i = 0; i < rig.tail.length; i += 2) {
    const shape = new Surface();
    const tip = i + 2 === rig.tail.length;
    shape.rings(cat ? 10 : 7, 5, (row, u, v) => {
      const t = (i + row * 0.4) / rig.tail.length;
      const r = (cat ? 0.049 - 0.018 * t : 0.007 - 0.0045 * t) * (row === 5 && tip ? 0 : 1);
      const paint = cat ? tip && row > 2 ? cream : row < 2 ? stripe : base : blush;
      shape.point(r * u, r * v, length * (-0.1 + row * 0.445), paint, 0.9 + v * 0.12);
    });
    kit.dress(rig.tail[i].children[0], shape).name = cat ? "cat-tail" : "mouse-tail";
    rig.tail[i + 1].children[0].removeFromParent();
  }
}

// Across a room, a scout's face is only a few pixels high. Collapse the
// distant silhouette into one mesh and keep the food and its pivot separate.
function distantMouse(rig, kit, coat, state) {
  const { base, blush, cream } = coat;
  const shape = new Surface();
  shape.oval(base, 0,0.046,0.014, 0.052,0.037,0.077, 8,5);
  shape.oval(base, 0,0.067,-0.059, 0.043,0.041,0.048, 8,5);
  shape.oval(cream, 0,0.057,-0.099, 0.026,0.019,0.033, 6,4);
  for (const side of sides) {
    shape.oval(blush, side*0.032,0.098,-0.061, 0.026,0.029,0.008, 7,3);
    shape.oval(kit.color(0x1b1220), side*0.028,0.076,-0.088, 0.01,0.011,0.009, 5,3);
    for (const z of [-0.046,0.045]) shape.oval(blush, side*0.036,0.012,z, 0.012,0.012,0.02, 5,3);
  }
  shape.rings(5, 5, (row, u, v) => {
    const t = row / 5;
    const r = 0.007 - t * 0.004;
    shape.point(u * r + 0.018 * sin(t * 5), v * r + 0.038 - t * 0.028, 0.08 + t * 0.25, blush);
  });
  const mesh = new rig.body.constructor(kit.finish(shape), rig.body.material);
  mesh.name = "mouse-distance";
  mesh.visible = false;
  rig.root.add(mesh);
  const close = [rig.body, rig.headPivot.getObjectByName("mouse-head"), state.nose,
    ...state.eyes, ...rig.ears, ...rig.paws, rig.tail[0]];
  return { mesh, close };
}

export function useDistantMouse(actor, state, player, moving) {
  const distance = state.sculpt?.distance;
  if (!distance) return false;
  const { mesh, close } = distance;
  const x = state.x - player?.x, z = state.z - player?.z;
  // Hysteresis prevents flutter when crossing the detail threshold.
  const far = x*x + z*z > (mesh.visible ? 8 : 12) && !actor.__tunnelSqueeze;
  if (mesh.visible !== far) {
    mesh.visible = far;
    for (const piece of close) piece.visible = !far;
  }
  if (far) {
    state.sculpt.contact.visible = false;
    mesh.position.y = 0.004 * Math.abs(sin(state.stride)) * moving;
    mesh.rotation.z = 0.036 * sin(state.stride) * moving;
  }
  return far;
}

// A feathered patch under the feet grounds near actors even with shadow
// maps disabled. Alpha is baked into one tiny disc, independent of lighting.
function contact(rig, kit, cat) {
  const patch = new Surface();
  const ink = kit.color(0x1b0d0b);
  const radii = [0, 0.45, 0.72, 1], opacity = [0.48, 0.38, 0.17, 0];
  patch.rings(14, 3, (row, u, v) => {
    const r = radii[row];
    patch.point(u * r * (cat ? 0.37 : 0.084), 0, v * r * (cat ? 0.62 : 0.145), ink);
    patch.colors.push(opacity[row]);
  });
  const material = kit.material();
  material.transparent = true;
  material.depthWrite = false;
  const mesh = new rig.body.constructor(kit.finish(patch, 4), material);
  mesh.name = cat ? "cat-contact" : "mouse-contact";
  rig.root.add(mesh);
  return mesh;
}

export function groundCharacter(actor, state, engine) {
  const art = state.sculpt;
  if (!art) return;
  const root = actor.rig.root;
  const floor = engine.world?.surfaceAt?.(state.x, state.z) === "carpet" ? 0.012 : 0;
  // The navigation anchor is 25 mm above the floor. Lower only the model,
  // keeping pathfinding, food coordinates and collision at their old height.
  const raised = root.position.y > 0.03 || actor.pouncePhase === "flight" || actor.__tunnelTransit;
  const offset = raised ? 0 : (floor - root.position.y) / root.scale.y;
  if (art.footing) art.footing.position.y = offset;
  art.contact.position.y = offset + 0.001 / root.scale.y;
  art.contact.visible = !raised;
}

// Only release resources which stopped being referenced inside this rig.
// Some original parts are clones and share their geometry and material.
function retireReplaced(root, build) {
  const previous = new Set();
  root.traverse(node => {
    if (node.geometry) previous.add(node.geometry);
    if (node.material) previous.add(node.material);
  });
  build();
  root.traverse(node => {
    previous.delete(node.geometry);
    previous.delete(node.material);
  });
  for (const resource of previous) resource.dispose();
}

export function sculptCharacter(actor) {
  const { rig } = actor;
  const cat = rig.root.name === "cat-rig";
  if (!cat && rig.root.name !== "mouse-rig") return null;
  const kit = sculptor(rig.body);
  const state = { coneConstructor: cat ? rig.ears[0].children[0].geometry.constructor : null };
  retireReplaced(rig.root, () => {
    const paint = coat(rig, kit, cat, actor.id === "pepper");
    state.coatHex = paint.base.getHex();
    state.nose = headShape(rig, kit, paint, cat);
    ears(rig, kit, paint, cat);
    Object.assign(state, eyes(rig, kit, cat));
    legs(rig, kit, paint, cat);
    tail(rig, kit, paint, cat);
    if (!cat) {
      state.distance = distantMouse(rig, kit, paint, state);
      state.footing = new rig.root.constructor();
      state.footing.name = "mouse-footing";
      state.footing.add(rig.body, rig.headPivot, ...rig.paws, rig.tail[0], state.distance.mesh);
      rig.root.add(state.footing);
    }
    state.contact = contact(rig, kit, cat);
  });
  return state;
}

export function sculptPlayerPaws(view) {
  const paws = view.children.filter(node => node.name === "player-paw");
  if (paws.length !== 2 || !paws[0].geometry) return;
  const kit = sculptor(paws[0]);
  const paw = new Surface();
  const fur = kit.color(0xae7958), cream = kit.color(0xffdfbf), blush = kit.color(0xe99e8e);
  paw.oval(fur, 0, -0.005, 0.012, 0.011, 0.009, 0.022, 14, 8);
  paw.oval(cream, 0, -0.001, -0.004, 0.0095, 0.006, 0.012, 12, 7);
  for (let i = -1; i <= 1; i++) {
    const d = 0.0017 * Math.abs(i);
    paw.oval(blush, 0.0056 * i, 0.0008, -0.013 + d, 0.0032, 0.0039, 0.0085, 9, 5);
    paw.oval(cream, 0.0056 * i, 0.0004, -0.02 + d, 0.0016, 0.0019, 0.0033, 6, 4);
  }
  const geometry = kit.finish(paw);
  const snout = view.getObjectByName("player-snout");
  retireReplaced(view, () => {
    if (snout) {
      const cheeks = new Surface();
      cheeks.oval(fur, 0, -0.076, -0.076, 0.0114, 0.0067, 0.017, 14, 8);
      for (const side of sides) for (let i = -1; i <= 1; i++) {
        cheeks.rings(3, 5, (row, u, v) => {
          const t = row / 5;
          const r = 0.00024 * (1 - 0.75 * t);
          cheeks.point(side * (0.006 + 0.044 * t), -0.073 + 0.005 * i * (0.44 + t) + 0.004 * sin(t * PI) + v * r,
            -0.086 - 0.02 * t + 0.006 * t * t - side * r * u, cream, 0.74);
        });
      }
      for (const line of [...view.children]) if (line.isLine) line.removeFromParent();
      kit.dress(snout, cheeks);
    }
    for (const part of paws) {
      const position = part.position.clone(), roll = part.rotation.z;
      kit.dress(part, geometry);
      part.position.copy(position);
      part.rotation.z = roll;
    }
  });
}
