import test from "node:test";
import assert from "node:assert/strict";
import { cameraPan, roomDetail, updateGiantAudio } from "./hearthmouse-giant-audio.mjs";

function fixture() {
  const outputs = [], buffers = [], starts = [];
  const context = {
    state: "running", currentTime: 0,
    createBuffer(channels, length, rate) {
      const samples = new Float32Array(length);
      buffers.push(samples);
      return { getChannelData: () => samples, duration: length / rate };
    },
    createGain() {
      const output = { gain: {}, connect(node) { this.sink = node; return node; } };
      outputs.push(output);
      return output;
    },
    createStereoPanner() { return { pan: {}, connect(node) { this.sink = node; } }; },
    createBufferSource() {
      return {
        playbackRate: {}, connect(node) { this.output = node; },
        start() {
          starts.push({ volume: this.output.gain.value, pan: this.output.sink.pan?.value, buffer: this.buffer });
        },
      };
    },
  };
  const playerPosition = { x: -3, y: .025, z: 4 };
  const traversal = { motion: "scurry", surface: "wood" };
  const engine = {
    time: 0, playerPosition, yaw: 0, playerElevation: 0, cats: [],
    snapshot: { phase: "foraging", danger: 0 }, __survival: { traversal },
    audio: { context, master: { gain: { value: .42 } } },
  };
  function tick(step = .05) {
    engine.time += step;
    context.currentTime += step;
    updateGiantAudio(engine);
  }
  return { engine, context, outputs, buffers, starts, traversal, tick };
}

test("new area ambience follows height and outdoor weather without changing rooms below", () => {
  assert.equal(roomDetail(-1, 2, 3.08), "creak");
  assert.equal(roomDetail(-1, 2, .5), "");
  assert.equal(roomDetail(2, 1, 3.1), "dew");
  assert.equal(roomDetail(2, 1, 3.1, "Autumn", "storm-night"), "breeze");
  assert.equal(roomDetail(-3, 8, .5, "Winter"), "breeze");
  assert.equal(roomDetail(-3, 8, .5, "Summer"), "cricket");
  const { engine, tick, starts } = fixture();
  engine.playerElevation = 3.08;
  tick();
  engine.snapshot.danger = .6;
  tick(1);
  assert.equal(starts.length, 0);
  engine.snapshot.danger = .2;
  tick();
  tick(.9);
  assert.equal(starts.length, 1);
});

test("climbing alternates grip, reuses its bus and respects audio lifecycle", () => {
  const { engine, context, tick, starts, buffers, outputs, traversal } = fixture();
  traversal.motion = "climb";
  traversal.climb = { route: { kind: "cord" } };
  context.state = "suspended"; tick();
  context.state = "running"; engine.audio.muted = true; tick();
  engine.audio.muted = false; engine.audio.master.gain.value = 0; tick();
  engine.audio.master.gain.value = .42; engine.paused = true; tick();
  engine.paused = false; engine.snapshot.phase = "summary"; tick();
  assert.equal(buffers.length, 0);
  engine.snapshot.phase = "foraging";
  tick(); tick(); tick(.15);
  assert.equal(starts.length, 2);
  assert.equal(starts[0].pan, -starts[1].pan);
  assert.equal(buffers.length, 1);
  assert.equal(outputs[0].sink.sink, engine.audio.master);
  traversal.motion = "hang"; tick(.3); tick(.35);
  traversal.motion = "land"; tick(.1); tick(.3);
  assert.equal(starts.length, 4);
  assert.equal(outputs.length, 1);
  for (const samples of buffers) {
    assert.ok(samples.every(s => Number.isFinite(s) && Math.abs(s) <= 1));
    assert.ok(samples.some(s => Math.abs(s) > .04));
    assert.ok(Math.abs(samples.at(-1)) < .005);
  }
});

test("spatial cat warnings, launches, and landings use camera space and fire once per phase", () => {
  const { engine, tick, starts } = fixture();
  assert.ok(cameraPan(0, -2, -Math.PI / 2) < 0);
  assert.ok(cameraPan(0, 2, -Math.PI / 2) > 0);
  const pursuit = { phase: "windup", height: .5, kind: "leap" };
  const position = { x: -5, y: .5, z: 4 };
  engine.cats.push({ id: "mabel", rig: { root: { position } }, __giantPursuit: pursuit });
  tick(); tick(.09);
  engine.yaw = Math.PI;
  pursuit.phase = "flight"; tick(.13);
  pursuit.phase = "recover"; tick(.27); tick(.4);
  assert.equal(starts.length, 3);
  assert.ok(starts[0].pan < 0 && starts[1].pan > 0);
  pursuit.phase = "windup"; pursuit.height = 3.1; tick(.4);
  assert.ok(starts[3].volume < starts[0].volume);
  position.x = 12; pursuit.phase = "flight"; tick(.13);
  assert.equal(starts.length, 4);
  engine.__livingHouse = { playerTunnelTransit: {} };
  position.x = -4; pursuit.phase = "recover"; tick(.4);
  engine.__livingHouse.playerTunnelTransit = null; tick(.2);
  assert.equal(starts.length, 4);
});

test("mono fallback still uses master and effects never trigger AI noise", () => {
  const { engine, context, tick, starts, outputs, traversal } = fixture();
  delete context.createStereoPanner;
  engine.emitNoise = () => assert.fail("cue should not duplicate in-world sound simulation");
  traversal.motion = "land"; traversal.surface = "metal";
  tick(); tick(.3);
  assert.equal(starts.length, 1);
  assert.equal(outputs[0].sink, engine.audio.master);
});

test("owl wings continue around shelter, with separate spatial windup and dive sounds",()=>{
  const {engine,tick,starts,outputs,buffers}=fixture();
  const h={species:"owl",x:-5,y:1.91,z:4,phase:"circle",speed:2,perched:0,locked:false};
  engine.__regionalHunters={active:h};
  tick(); tick(.45);
  assert.equal(starts.length,1);
  h.x=-1; tick(.5);
  assert.equal(starts.length,2);
  assert.equal(starts[0].buffer,starts[1].buffer);
  assert.ok(starts[0].pan<0 && starts[1].pan>0);
  h.phase="windup"; tick();
  h.phase="strike"; tick();
  h.locked=true; tick();
  tick(.4);
  assert.equal(starts.length,4);
  assert.equal(outputs.length,3);
  assert.equal(buffers.length,3);
  assert.notEqual(starts[2].buffer,starts[3].buffer);
  for (const samples of buffers) {
    assert.ok(samples.every(s=>Number.isFinite(s)&&Math.abs(s)<=1));
    assert.ok(samples.some(s=>Math.abs(s)>.04));
  }
});

test("a stalking spider is quiet until it spools silk or prepares to strike",()=>{
  const {engine,tick,starts,buffers}=fixture();
  const h={species:"spider",x:-3,y:0,z:5,phase:"alert",sneaking:true,locked:false};
  engine.__regionalHunters={active:h};
  tick(.4);
  assert.equal(starts.length,0);
  h.spool=.35; tick(); tick(.2);
  h.spool=0; h.phase="windup"; tick(.2);
  h.locked=true; tick(); tick(.3);
  assert.equal(starts.length,3);
  assert.equal(buffers.length,3);
  h.phase="alert"; h.sneaking=false;
  engine.__giantCampaign={mode:"exploration"}; tick(2);
  engine.__giantCampaign=null; engine.__livingHouse={playerTunnelTransit:{}}; tick(.4);
  assert.equal(starts.length,3);
});

test("running paw swipes have distinct lift and rake cues, even between footsteps",()=>{
  const {engine,tick,starts,buffers}=fixture();
  const cat={id:"pepper",targetId:"player",state:"chase",pouncePhase:"none",
    rig:{root:{position:{x:-2,y:0,z:4}},__livingProcedural:{speed:2}}};
  engine.cats.push(cat);
  tick();tick();
  cat.__pawSweep={phase:"windup"}; tick();
  cat.__pawSweep.phase="flight"; tick(.18); tick(.04);
  assert.equal(starts.length,3);
  assert.equal(buffers.length,2);
  assert.equal(starts[0].buffer,starts[1].buffer);
  assert.notEqual(starts[1].buffer,starts[2].buffer);
});
