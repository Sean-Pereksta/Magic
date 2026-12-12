import assert from "node:assert/strict";
import { JourneyAudio } from "../js/audio.js";

// Keep the synthesis scheduler deterministic in CI without an audio device.
class Parameter {
  setValueAtTime(v, t) { assert.ok(Number.isFinite(v) && Number.isFinite(t)); this.value = v; }
  linearRampToValueAtTime(v, t) { this.setValueAtTime(v, t); }
  exponentialRampToValueAtTime(v, t) { assert.ok(v > 0); this.setValueAtTime(v, t); }
  setTargetAtTime(v, t) { this.setValueAtTime(v, t); }
}
class Node {
  constructor() {
    this.frequency = new Parameter();
    this.gain = new Parameter();
    this.delayTime = new Parameter();
    this.Q = new Parameter();
  }
  setPeriodicWave() {}
  connect(next) { return next; }
  disconnect() {}
  start(t) { this.startTime = t; }
  stop(t) { assert.ok(t > this.startTime); this.endTime = t; }
}
class Device {
  constructor() {
    this.state = "suspended";
    this.destination = new Node();
    this.sampleRate = 44100;
    this.currentTime = 0;
  }
  createGain() { return new Node(); }
  createDelay() { return new Node(); }
  createOscillator() { return new Node(); }
  createBiquadFilter() { return new Node(); }
  createBufferSource() { return new Node(); }
  createPeriodicWave() { return {}; }
  createBuffer(channels, length) { return {getChannelData: () => new Float32Array(length)}; }
  async resume() { this.state = "running"; }
}

const game = {
  screen: "playing", world: {chapter:"countryside", hazards:[], enemies:[]},
  player: {x: 100, y: 100}, settings: {music: .45, effects: .8},
};
const audio = new JourneyAudio();
audio.update(game, .016);
audio.cue("pickup");
assert.equal(audio.ctx, undefined, "no device use before gesture");
globalThis.AudioContext = class { constructor() { throw new Error("device blocked"); } };
const blocked = new JourneyAudio();
blocked.unlock();
blocked.update(game, .016);
blocked.cue("jump");
assert.ok(blocked.failed);

globalThis.AudioContext = Device;
audio.unlock();
const device = audio.ctx;
device.state = "suspended";
audio.unlock();
assert.equal(audio.ctx, device);
assert.equal(device.state, "running");

function tick(dt = 1 / 60) {
  device.currentTime += dt;
  for (const voice of audio.voices) if (voice.endTime <= device.currentTime) voice.onended();
  audio.update(game, dt);
  assert.ok(audio.voices.size <= 32);
}
const tracks = new Set();
for (const chapter of ["countryside","sea","desert","jordan","city","catacombs","mountains","cedar","ruins","garden","storm","gates"]) {
  game.world.chapter = chapter;
  for (let i = 0; i < 2400; i++) tick();
  assert.ok(audio.step > 80);
  tracks.add(audio.track);
}
assert.equal(tracks.size, 12);
assert.ok(audio.voices.size > 0);
game.player.jumpStateTimer = .19;
game.world.hazards.push({x: 130, y: 125, w: 35, warning: true});
tick();
assert.ok(audio.lastCue.has("warning") && audio.lastCue.has("jump"));
Object.assign(game.player, {waterContact:true, dashTimer:.2, sliding:true, pillarTimer:.42});
tick();
for (const cue of ["splash", "slide", "pillar"]) assert.ok(audio.lastCue.has(cue));
Object.assign(game.player, {waterContact:false, dashTimer:0, sliding:false, onGround:true, state:"run", vx:430});
for (let i = 0; i < 20; i++) tick();
assert.ok(audio.lastCue.has("step"));
game.bossController = {boss:{state:"TELL"}};
for (let i = 0; i < 90; i++) tick();
assert.ok(audio.intensity > .95 && audio.lastCue.has("guardian"));
game.bossController.boss.state = "VULNERABLE";
tick();
assert.ok(audio.lastCue.has("opening"));
game.screen = "paused";
tick(12);
assert.equal(audio.voices.size, 0);
assert.equal(audio.music.gain.value, 0);
game.screen = "playing";
const step = audio.step;
tick();
assert.equal(audio.step, step + 1, "no backlog on resume");
game.settings.effects = 0;
tick(12);
const count = audio.voices.size;
audio.cue("pickup");
assert.equal(audio.voices.size, count);
assert.equal(audio.effects.gain.value, 0);
assert.equal(audio.music.gain.value, .45);
game.settings.music = 0;
game.settings.effects = .7;
tick(12);
assert.equal(audio.music.gain.value, 0);
const before = audio.voices.size;
audio.cue("miracle");
assert.ok(audio.voices.size > before);
for (let i = 0; i < 180; i++) {
  for (const cue of ["choice","jump","dash","land","ability","secret","checkpoint","gate","hurt","victory","death"]) audio.cue(cue);
  tick();
}
game.screen = "loading";
tick(12);
assert.equal(audio.voices.size, 0);
game.screen = "playing";
game.settings.music = game.settings.effects = 0;
tick();
assert.equal(audio.voices.size, 0, "no synthesis work when both channels are muted");
delete globalThis.AudioContext;
console.log("Regional music, ambience, audio scheduling, cue limits and volume controls passed.");
