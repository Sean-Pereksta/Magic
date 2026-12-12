// One-shots only. The base engine owns the AudioContext, master gain, music,
// footfalls and ground pounce warning. New cues never feed the AI noise model.
import { registerFrameVisualStage } from "./hearthmouse-performance-manager.mjs";

const RATE = 16000;
// delay, seconds, start/end Hz, amplitude, decay, filtered noise mix
const SOUNDS = {
  fabric: [[0, .11, 1850, 470, .84, 2, 1], [.041, .06, 270, 120, .23, 4, .4]],
  rung: [[0, .07, 390, 175, .64, 5, .24], [.025, .086, 635, 274, .38, 5, .12]],
  grip: [[0, .12, 2410, 765, .68, 2, .95], [.056, .17, 315, 198, .45, 4, .23]],
  chink: [[0, .16, 1482, 1450, .42, 7, .1], [.012, .18, 2140, 2120, .21, 6, 0]],
  thump: [[0, .15, 141, 46, .85, 6, .12], [.012, .12, 1150, 160, .6, 5, 1]],
  // A rising scrape at the launch point and two staggered paws on arrival.
  crouch: [[0, .165, 102, 72, .53, 2, .24], [.018, .14, 525, 1860, .79, 1, 1]],
  rush: [[0, .2, 1460, 98, .89, 2, 1], [.016, .18, 148, 43, .46, 4, .3]],
  paws: [[0, .26, 103, 32, .85, 6, .1], [.047, .2, 124, 47, .68, 5, .12], [.05, .19, 984, 168, .65, 5, 1]],
  creak: [[0, .56, 219, 153, .38, 3, .32], [.09, .37, 415, 285, .25, 3, .52], [.44, .16, 128, 78, .5, 5, .4]],
  dew: [[0, .21, 650, 1850, .41, 8, .08], [.19, .36, 870, 1690, .32, 9, .14]],
  cricket: [[0, .045, 3210, 3510, .36, 2, 0], [.07, .046, 3210, 3460, .38, 2, 0], [.142, .06, 3230, 3440, .31, 3, 0]],
  breeze: [[0, .95, 350, 1370, 1, .6, 1], [.26, .73, 1680, 270, .69, .8, 1]],
  clock: [[0, .11, 820, 630, .43, 7, .5], [.48, .13, 560, 440, .51, 7, .44]],
};

function renderSample(context, layers) {
  let duration = 0;
  for (const [delay, seconds] of layers) duration = Math.max(duration, delay + seconds);
  const buffer = context.createBuffer(1, Math.ceil(duration * RATE), RATE);
  const data = buffer.getChannelData(0);
  let seed = 72361;
  for (const [delay, seconds, low, high, gain, decay, mix] of layers) {
    const start = Math.round(delay * RATE), size = Math.round(seconds * RATE);
    let phase = 0, noise = 0;
    for (let i = 0; i < size; i++) {
      const u = i / size;
      const hz = low + (high - low) * u;
      phase += 2 * Math.PI * hz / RATE;
      seed = (Math.imul(1664525, seed) + 1013904223) >>> 0;
      noise += (seed / 2147483648 - 1 - noise) * Math.min(1, 5 * hz / RATE);
      const envelope = Math.min(1, u * (decay < 2 ? 3 : 24), (1 - u) * 8) * Math.exp(-decay * u);
      data[start + i] += gain * envelope * ((1 - mix) * Math.sin(phase) + mix * noise);
    }
  }
  return buffer;
}

const mixers = new WeakMap();
function mixerFor(audio) {
  let mix = mixers.get(audio);
  if (!mix || mix.context !== audio.context || mix.master !== audio.master) {
    mix = {
      context: audio.context, master: audio.master, samples: new Map(), voices: [],
      motion: "", nextGrip: 0, side: 1, area: "", nextDetail: 0, cats: new WeakMap(),
    };
    mixers.set(audio, mix);
  }
  return mix;
}

// Leave one lane for the room and one for the mouse. Even all three cats
// landing together cannot displace those sounds or grow the output graph.
function play(mix, lane, name, gain, pan, speed = 1) {
  const context = mix.context;
  let voice = mix.voices[lane];
  if (!voice) {
    const volume = context.createGain();
    const stereo = context.createStereoPanner?.();
    if (stereo) volume.connect(stereo).connect(mix.master);
    else volume.connect(mix.master);
    voice = mix.voices[lane] = { volume, stereo, busyUntil: 0 };
  }
  const now = context.currentTime;
  if (voice.busyUntil > now) return;
  let buffer = mix.samples.get(name);
  if (!buffer) {
    buffer = renderSample(context, SOUNDS[name]);
    mix.samples.set(name, buffer);
  }
  // BufferSource is single-use by design. All samples and bus nodes are reused.
  const source = context.createBufferSource();
  source.buffer = buffer;
  source.playbackRate.value = speed;
  voice.volume.gain.value = gain;
  if (voice.stereo) voice.stereo.pan.value = pan;
  source.connect(voice.volume);
  source.start();
  voice.busyUntil = now + buffer.duration / speed;
}

// Positive local X is the camera's right; height affects attenuation, not azimuth.
export function cameraPan(dx, dz, yaw) {
  return .9 * (Math.cos(yaw) * dx - Math.sin(yaw) * dz) / Math.max(.25, Math.hypot(dx, dz));
}

function predatorSounds(engine, mix) {
  for (let i = 0; i < Math.min(3, engine.cats.length); i++) {
    const cat = engine.cats[i], pursuit = cat.__giantPursuit;
    const elevated = pursuit?.phase && pursuit.phase !== "none";
    const phase = elevated ? pursuit.phase : cat.pouncePhase;
    if (mix.cats.get(cat) === phase) continue;
    mix.cats.set(cat, phase);
    if (engine.__livingHouse?.playerTunnelTransit || !cat.rig || (phase !== "windup" && phase !== "flight" && phase !== "recover")) continue;
    if (!elevated && phase === "windup") continue; // already signalled by the base chase
    const p = cat.rig.root.position;
    const dx = p.x - engine.playerPosition.x, dz = p.z - engine.playerPosition.z;
    const dy = (elevated ? pursuit.height ?? p.y : p.y) - (engine.playerElevation ?? 0);
    const distance = Math.hypot(dx, dy, dz);
    if (distance > 6.5) continue;
    const level = .32 * (1 - distance / 6.5) / (1 + .75 * Math.abs(dy));
    const sound = phase === "windup" ? "crouch" : phase === "flight" ? "rush" : "paws";
    const rate = cat.id === "biscuit" ? 1.18 : cat.id === "pepper" ? 1.04 : .9;
    play(mix, i + 2, sound, level, cameraPan(dx, dz, engine.yaw), rate);
  }
}

function mouseSounds(engine, mix) {
  const t = engine.__survival?.traversal;
  if (!t) return;
  const changed = t.motion !== mix.motion;
  mix.motion = t.motion;
  if (changed && t.motion === "hang") {
    play(mix, 1, "grip", .22, 0);
  } else if (changed && t.motion === "land") {
    const sound = t.surface === "metal" || t.surface === "tile" ? "chink" : t.surface === "paper" ? "fabric" : "thump";
    play(mix, 1, sound, t.surface === "carpet" ? .09 : .2, 0, engine.carriedFood ? .86 : 1);
  } else if ((t.motion === "climb" || t.motion === "scramble") && engine.time >= mix.nextGrip) {
    const kind = t.climb?.route?.kind;
    const rigid = kind === "wood" || kind === "ladder";
    mix.nextGrip = engine.time + (rigid ? .23 : .17);
    mix.side *= -1;
    play(mix, 1, rigid ? "rung" : "fabric", .14, mix.side * .25, 1 + mix.side * .09);
  }
}

export function roomDetail(x, z, elevation, season, event, room) {
  if (elevation >= 3.08) return x < 0 ? "creak" : event === "storm-night" ? "breeze" : "dew";
  if (x < 0 && z > 6.4) return season === "Winter" || event === "storm-night" ? "breeze" : "cricket";
  if (event === "open-window") return "breeze";
  if (room === "basement" || room === "bathroom") return "dew";
  if (room === "study" || room === "hallway") return "clock";
  return "";
}

export function updateGiantAudio(engine) {
  const audio = engine.audio;
  if (engine.disposed || engine.paused || engine.snapshot?.phase !== "foraging" ||
      audio?.context?.state !== "running" || audio.muted || !audio.master || audio.master.gain.value === 0) return;
  const mix = mixerFor(audio);
  predatorSounds(engine, mix);
  if (engine.__livingHouse?.playerTunnelTransit) return;
  mouseSounds(engine, mix);
  const p = engine.playerPosition;
  const area = roomDetail(p.x, p.z, engine.playerElevation, engine.__giantCampaign?.season,
    engine.__expansion?.currentPlan?.event?.id, engine.__expansion?.performanceManager?.playerRoom);
  if (area !== mix.area) {
    mix.area = area;
    mix.nextDetail = engine.time + .48;
  }
  if (!area || engine.time < mix.nextDetail || engine.snapshot.danger > .45 || engine.__survival?.event?.mask) return;
  const level = area === "cricket" ? .038 : area === "breeze" ? .14 : .08;
  // A local soundscape without consuming randomness used by the simulation.
  const variation = Math.sin(engine.time * 1.91);
  play(mix, 0, area, level, variation * .65, 1 + variation * .115);
  mix.nextDetail = engine.time + (area === "clock" ? 1 : 5.2 + variation * 2.5);
}

registerFrameVisualStage("house-of-giants-sound", updateGiantAudio, 1 / 30);
