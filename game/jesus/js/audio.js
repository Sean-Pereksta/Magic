import { clamp, seededRandom } from "./common.js";

// A two-bar melody in scale degrees, a bass progression, and the local soundscape.
// Each character lasts an eighth note. The changing meters are intentional.
const major = [0, 2, 4, 5, 7, 9, 11], minor = [0, 2, 3, 5, 7, 8, 10];
const dorian = [0, 2, 3, 5, 7, 9, 10], lydian = [0, 2, 4, 6, 7, 9, 11];
const eastern = [0, 1, 4, 5, 7, 8, 10];
const score = {
  countryside: [62,  92, major,   "flute", "0..24.52.4.2.1..", [0,5,3,4], "birds", 1250],
  sea:         [60,  83, dorian,  "lyre",  "0.472.5..42.",     [0,3,6,0], "surf",   670],
  desert:      [57, 104, eastern, "reed",  "4.3.120..1..4.5.4..2", [0,1,3,0], "wind", 410],
  jordan:      [65,  97, major,   "harp",  "024.57.54.20",     [0,3,5,4], "river", 1800],
  city:        [60, 115, dorian,  "lyre",  "04.52..4.30.2.1.", [0,6,3,4], "birds",  820],
  catacombs:   [55,  69, minor,   "bell",  "0...4..1....",     [0,5,1,4], "drip",   290],
  mountains:   [62,  93, dorian,  "reed",  "07..5.4.2.3.4..1", [0,6,3,0], "wind",   760],
  cedar:       [59,  87, minor,   "flute", "2.045..74.52",     [0,2,6,3], "birds", 2450],
  ruins:       [60, 102, eastern, "lyre",  "0..12.4.5.4..3.120..", [0,3,1,0], "drip", 360],
  garden:      [57,  72, dorian,  "harp",  "7.4..5..2..40...", [0,3,6,0], "night", 2780],
  storm:       [53, 122, minor,   "reed",  "0.40.73.62.1",     [0,5,6,4], "rain",  2150],
  gates:       [65,  88, lydian,  "bell",  "024.7..654.2.40.", [0,1,3,0], "chime",  940],
};
const partials = {
  flute: [1, .19, .08, .03],
  reed:  [1, .21, .31, .04, .11, .02, .04],
  lyre:  [1, .56, .17, .13, .11, .04],
  harp:  [1, .38, .24, .1, .02],
  bell:  [1, .05, .39, .02, .013, .11],
  choir: [1, .16, .14, .05, .02, .01],
};
const hz = note => 440 * 2 ** ((note - 69) / 12);
const notes = {
  choice: [72, 79], pickup: [79, 84], secret: [76, 83, 88], miracle: [67, 74, 79, 83, 86],
  ability: [64, 71, 76], checkpoint: [62, 69, 74, 78], gate: [50, 57, 62],
  victory: [60, 67, 72, 76, 79, 84], death: [64, 59, 57, 45],
  shield: [83, 76], opening: [69, 81], defeat: [52, 64],
};
const volume = (value, fallback) => Number.isFinite(value) ? clamp(value, 0, 1) : fallback;
const MAX_VOICES = 32;

export class JourneyAudio {
  constructor() {
    this.random = seededRandom(48211);
    this.voices = new Set();
    this.lastCue = new Map();
    this.intensity = 0;
    this.musicLevel = .55;
    this.effectsLevel = .8;
    this.step = 0;
  }

  // Only call from user gestures. Interrupted mobile contexts can be resumed
  // by the next gesture. A blocked audio device never blocks gameplay.
  unlock() {
    const Context = globalThis.AudioContext || globalThis.webkitAudioContext;
    if (!Context || this.failed) return;
    try {
      if (!this.ctx) this.setup(new Context());
      if (this.ctx.state !== "running") this.ctx.resume().catch(() => {});
    } catch {
      this.failed = true;
      this.ctx?.close?.().catch(() => {});
    }
  }

  setup(ctx) {
    this.ctx = ctx;
    this.music = ctx.createGain();
    this.effects = ctx.createGain();
    this.ambience = ctx.createGain();
    this.music.gain.value = this.musicLevel;
    this.effects.gain.value = this.effectsLevel;
    this.ambience.gain.value = 0;
    this.ambience.connect(this.effects);
    this.music.connect(ctx.destination);
    this.effects.connect(ctx.destination);
    // A single quiet early reflection on the music leaves warning cues dry.
    const delay = ctx.createDelay(), echo = ctx.createGain();
    delay.delayTime.value = .213;
    echo.gain.value = .14;
    this.music.connect(delay).connect(echo).connect(ctx.destination);
    this.waves = {};
    for (const [name, harmonics] of Object.entries(partials)) {
      const imaginary = Float32Array.of(0, ...harmonics);
      this.waves[name] = ctx.createPeriodicWave(new Float32Array(imaginary.length), imaginary);
    }
    this.noise = ctx.createBuffer(1, ctx.sampleRate * 2, ctx.sampleRate);
    const data = this.noise.getChannelData(0);
    for (let i = 0; i < data.length; i++) data[i] = this.random() * 2 - 1;
  }

  // One short-lived source per sound. Noise, melodic voices and pitch sweeps
  // share a click-free envelope and a strict polyphony budget.
  voice(bus, at, type, startHz, length, gain, attack = .008, endHz = startHz) {
    if (this.voices.size >= MAX_VOICES - (bus === this.effects ? 0 : 8)) return;
    const ctx = this.ctx, env = ctx.createGain();
    let source, pitch;
    if (type === "noise") {
      source = ctx.createBufferSource();
      source.buffer = this.noise;
      source.loop = true;
      const filter = ctx.createBiquadFilter();
      filter.type = "bandpass";
      filter.Q.value = .75;
      pitch = filter.frequency;
      source.connect(filter).connect(env);
    } else {
      source = ctx.createOscillator();
      if (this.waves[type]) source.setPeriodicWave(this.waves[type]);
      else source.type = type;
      pitch = source.frequency;
      source.connect(env);
    }
    pitch.setValueAtTime(startHz, at);
    if (startHz !== endHz) pitch.exponentialRampToValueAtTime(endHz, at + length);
    env.gain.setValueAtTime(0, at);
    env.gain.linearRampToValueAtTime(gain, at + attack);
    env.gain.exponentialRampToValueAtTime(.0001, at + length);
    env.connect(bus);
    this.voices.add(source);
    source.onended = () => {
      this.voices.delete(source);
      source.disconnect();
      env.disconnect();
    };
    source.start(at);
    source.stop(at + length + .015);
  }

  cue(name) {
    if (this.failed || !this.effectsLevel || this.ctx?.state !== "running") return;
    const t = this.ctx.currentTime, bus = this.effects;
    if (t - (this.lastCue.get(name) ?? -1) < (name === "warning" ? .42 : .07)) return;
    this.lastCue.set(name, t);
    const sweep = (type, from, to, duration, gain, delay = 0) =>
      this.voice(bus, t + delay, type, from, duration, gain, .007, to);
    switch (name) {
      case "jump": sweep("flute", 290, 610, .19, .065); break;
      case "dash": sweep("noise", 3300, 420, .28, .16); break;
      case "slide": sweep("noise", 1650, 140, .42, .15); break;
      case "splash": sweep("noise", 610, 3450, .5, .16); sweep("sine", 180, 360, .16, .04); break;
      case "step": sweep("noise", 870 + this.random() * 460, 205, .12, .044); break;
      case "vine": sweep("lyre", 230, 154, .25, .055); break;
      case "pillar": sweep("bell", 290, 1270, .55, .086); break;
      case "land": sweep("noise", 560, 140, .16, .12); break;
      case "hurt": sweep("reed", 185, 71, .38, .15); break;
      case "warning":
        sweep("reed", 395, 425, .16, .10);
        sweep("reed", 505, 535, .15, .09, .13);
        break;
      case "guardian":
        sweep("reed", 98, 73, 1.55, .17);
        sweep("noise", 780, 95, 1.25, .2);
        break;
      case "impact": sweep("sine", 154, 40, .4, .19); sweep("noise", 910, 90, .32, .16); break;
      default: {
        const phrase = notes[name];
        if (!phrase) return;
        const slow = name === "victory" || name === "death";
        const short = name === "choice" || name === "pickup";
        phrase.forEach((note, i) => this.voice(bus, t + i * (slow ? .17 : .065),
          slow ? "choir" : "bell", hz(note), short ? .32 : slow ? 1.65 : .84, short ? .07 : .105, slow ? .04 : .006));
      }
    }
  }

  soundscape(at, kind, freq) {
    const bus = this.ambience;
    const wind = kind === "wind" || kind === "surf" || kind === "rain";
    this.voice(bus, at, "noise", freq, 5.3, wind ? .12 : .055, 1.8, freq * (.6 + this.random()));
    if (this.random() < .4) return;
    const chirp = (delay, start, end, length, gain) =>
      this.voice(bus, at + delay, "sine", start, length, gain, .026, end);
    if (kind === "birds") {
      const f = 1650 + this.random() * 600;
      chirp(.3, f, f * 1.55, .21, .017);
      chirp(.52, f * 1.3, f, .24, .013);
    } else if (kind === "river" || kind === "drip") {
      chirp(.5, 600, 1240, .17, .024);
      chirp(.74, 600, 1240, .23, .008);
    } else if (kind === "night") {
      for (let i = 0; i < 3; i++) chirp(.23 * i, 3300, 3500, .14, .007);
    } else if (kind === "chime") {
      this.voice(bus, at, "bell", hz(84), 2.4, .022, .095);
    } else if (kind === "rain") {
      this.voice(bus, at + .4, "noise", 210, 2.75, .21, .1, 48);
    }
  }

  // The same motif bends toward a new chord each bar. Percussion, counterpoint
  // and the tempo follow nearby threats without cutting or restarting the tune.
  playStep(at, track) {
    const [root, bpm, scale, lead, motif, chords] = track;
    const n = this.step++, meter = motif.length / 2;
    const bar = Math.floor(n / meter) % 8, beat = n % meter;
    const chord = chords[bar % chords.length], energy = this.intensity;
    const pitch = degree => hz(root + scale[degree % 7] + 12 * Math.floor(degree / 7));
    const eighth = 30 / (bpm + 19 * energy);
    const bus = this.music;
    if (beat === 0) {
      this.voice(bus, at, "choir", pitch(chord) / 4, eighth * meter * 1.5, .134, .09);
      this.voice(bus, at, "choir", pitch(chord + 4) / 2, eighth * meter * 1.35, .064, .23);
    }
    const symbol = motif[n % motif.length];
    if (symbol !== "." && (bar !== 7 || beat < 2)) {
      const degree = Number(symbol) + (bar === 7 ? 0 : chord);
      const soft = lead === "flute" || lead === "reed";
      const duration = soft ? eighth * 2.45 : 1.2;
      const f = pitch(degree) / (degree > 9 ? 2 : 1);
      this.voice(bus, at, lead, f, duration, .092, soft ? .056 : .01);
    }
    if ((bar >= 4 || energy > .4) && beat % 2) {
      this.voice(bus, at, "harp", pitch(chord + (beat % 4 === 1 ? 2 : 4)) / 2, .62, .05);
    }
    if (energy > .18 && (beat === 0 || beat === Math.floor(meter / 2))) {
      this.voice(bus, at, "sine", 135, .33, .145 * energy, .006, 51);
      this.voice(bus, at, "noise", 810, .15, .08 * energy, .006, 280);
    }
    if (energy > .63 && beat % 2) this.voice(bus, at, "noise", 5300, .13, .052 * energy);
    return eighth;
  }

  action(game, elapsed) {
    const p = game.player, w = game.world, boss = game.bossController?.boss;
    if (p.jumpStateTimer > this.jump) this.cue("jump");
    if (p.dashTimer > this.dash) this.cue(p.sliding ? "slide" : "dash");
    if (p.waterContact && !this.water) this.cue("splash");
    else if (p.landTimer > this.land) this.cue("land");
    if (p.pillarTimer > this.pillar) this.cue("pillar");
    if (p.vine && !this.vine) this.cue("vine");
    if (p.onGround && p.state === "run" && !p.waterContact) {
      // Distance-based cadence follows the runner through speed boosts.
      this.stride += Math.abs(p.vx) * elapsed;
      if (this.stride >= 102) { this.stride %= 102; this.cue("step"); }
    } else this.stride = 0;
    if (p.hurtTimer > this.hurt) this.cue("hurt");
    if (p.shieldTimer > this.shield) this.cue("shield");
    this.jump = p.jumpStateTimer || 0;
    this.dash = p.dashTimer || 0;
    this.land = p.landTimer || 0;
    this.pillar = p.pillarTimer || 0;
    this.water = p.waterContact;
    this.vine = Boolean(p.vine);
    this.hurt = p.hurtTimer || 0;
    this.shield = p.shieldTimer || 0;
    if (boss !== this.boss && boss) this.cue("guardian");
    this.boss = boss;
    if (boss?.state !== this.phase) {
      if (boss?.state === "TELL") this.cue("warning");
      if (boss?.state === "ATTACK") this.cue("impact");
      if (boss?.state === "VULNERABLE") this.cue("opening");
      this.phase = boss?.state;
    }
    let warning = false, near = false;
    for (const e of w.enemies || []) {
      if (Math.abs(e.x - p.x) > 470 || Math.abs(e.y - p.y) > 300) continue;
      if (e.dead) {
        if (e.fade > 0 && !this.defeats.has(e)) {
          this.cue("defeat");
          this.defeats.add(e);
        }
        continue;
      }
      near = true;
      if (e.aiState === "tell") warning = true;
    }
    for (const h of w.hazards || []) {
      if (h.warning && !h.dead && h.x <= p.x + 240 && h.x + h.w >= p.x - 240 && Math.abs(h.y - p.y) < 420) warning = true;
    }
    if (warning && !this.warning) this.cue("warning");
    this.warning = warning;
    const target = boss ? 1 : warning ? .96 : near ? .65 : .06;
    this.intensity += (target - this.intensity) * Math.min(1, elapsed * (target > this.intensity ? 4 : .9));
  }

  update(game, elapsed = 1 / 60) {
    this.musicLevel = volume(game.settings?.music, .55);
    this.effectsLevel = volume(game.settings?.effects, .8);
    const ctx = this.ctx;
    if (this.failed || ctx?.state !== "running") return;
    const now = ctx.currentTime, playing = game.screen === "playing";
    const menu = game.screen === "menu" || game.screen === "worlds";
    const chapter = menu ? "countryside" : game.world?.chapter || game.world?.biome;
    const track = score[chapter] || score.countryside;
    const level = this.musicLevel * (playing ? 1 : menu ? .65 : 0);
    const ambient = playing && this.effectsLevel ? 1 : 0;
    if (this.level !== level) this.music.gain.setTargetAtTime(this.level = level, now, .05);
    if (this.ambient !== ambient) this.ambience.gain.setTargetAtTime(this.ambient = ambient, now, .07);
    if (this.effectGain !== this.effectsLevel) this.effects.gain.setTargetAtTime(this.effectGain = this.effectsLevel, now, .02);
    if ((!playing && !menu) || (!level && !ambient)) return;
    if (this.track !== track || this.world !== game.world) {
      this.track = track;
      this.world = game.world;
      this.defeats = new WeakSet();
      this.warning = false;
      this.boss = this.phase = null;
      this.jump = this.dash = this.land = this.pillar = this.hurt = this.shield = this.stride = 0;
      this.water = this.vine = false;
      this.intensity = this.step = 0;
      this.nextStep = this.nextAmbient = now;
    }
    if (playing) this.action(game, elapsed);
    // Use the hardware clock rather than simulation time, including during
    // slow motion. Never catch up missed notes after pausing or app switching.
    if (level && this.nextStep < now + .115) {
      const at = Math.max(now, this.nextStep);
      this.nextStep = at + this.playStep(at, track);
    }
    if (ambient && this.nextAmbient <= now) {
      this.soundscape(now, track[6], track[7]);
      this.nextAmbient = now + 2.6 + this.random() * 1.4;
    }
  }
}
