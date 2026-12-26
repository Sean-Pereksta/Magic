// Small original score and foley, generated locally for offline games too.
// No hidden entity positions or game RNG are read by the audio engine.
const clamp = x => Math.max(-1, Math.min(1, x));
const hz = note => 440 * 2 ** ((note - 69) / 12);
const motifs = {
  'grand-mill': [0, 7, 12, 14, 15, 10, 7, 3],
  pantry: [12, 15, 10, 12, 7, 5, 7, 10],
  manor: [15, 14, 7, 12, 3, 2, 7, 0],
  underground: [0, 3, 2, 7, 0, 3, 2, -5],
  winter: [19, 17, 10, 12, 19, 14, 10, 7],
};

export function createSoundscape(ctx) {
  const master = ctx.createGain();
  master.gain.value = 0;
  master.connect(ctx.destination);
  const voices = new Set();
  const cooldowns = new Map();
  const noise = ctx.createBuffer(1, ctx.sampleRate * 2, ctx.sampleRate);
  const data = noise.getChannelData(0);
  for (let i = 0; i < data.length; i++) data[i] = Math.random() * 2 - 1;
  let disposed = false, volume = 0, time = 0, beat = 0, nextBeat = 0, dangerUntil = 0;
  let ending = false, match;

  function ready(key, seconds) {
    if (cooldowns.get(key) > time) return false;
    cooldowns.set(key, time + seconds);
    return true;
  }
  function voice(type, from, to, duration, level, pan, delay = 0, attack = .008) {
    if (voices.size >= 32 || level < .0002) return;
    const start = time + delay, end = start + duration;
    const gain = ctx.createGain();
    const stereo = ctx.createStereoPanner?.();
    if (stereo) {
      stereo.pan.value = clamp(pan);
      gain.connect(stereo).connect(master);
    } else gain.connect(master);
    const hiss = type === 'air';
    const source = hiss ? ctx.createBufferSource() : ctx.createOscillator();
    const filter = hiss ? ctx.createBiquadFilter() : null;
    if (hiss) {
      source.buffer = noise;
      source.loop = true;
      filter.type = 'bandpass';
      filter.Q.value = .8;
      source.connect(filter).connect(gain);
    } else {
      source.type = type;
      source.connect(gain);
    }
    const pitch = (filter ?? source).frequency;
    pitch.setValueAtTime(from, start);
    pitch.exponentialRampToValueAtTime(to, end);
    gain.gain.setValueAtTime(.0001, start);
    gain.gain.linearRampToValueAtTime(level, start + Math.min(attack, duration * .4));
    gain.gain.exponentialRampToValueAtTime(.0001, end);
    voices.add(source);
    source.onended = () => {
      source.disconnect();
      filter?.disconnect();
      gain.disconnect();
      stereo?.disconnect();
      voices.delete(source);
    };
    if (hiss) source.start(start, Math.random());
    else source.start(start);
    source.stop(end);
  }
  function chime(note, level, pan, delay = 0) {
    const f = hz(note);
    voice('sine', f, f * .998, .82, level, pan, delay);
    voice('sine', f * 2.013, f * 2, .25, level * .34, pan, delay);
  }
  function growl(level, pan) {
    voice('triangle', 142, 42, .98, level * .7, pan, 0, .12);
    voice('triangle', 149, 51, .98, level * .6, pan, 0, .12);
    voice('air', 1190, 172, .82, level * 2.8, pan, 0, .14);
  }

  // Schedule only the next fraction of a second, even after a missed snapshot.
  function score(theme, level, settled) {
    const eighth = [.42, .36, .29, .25, .215][level];
    if (nextBeat < time) nextBeat = time;
    while (nextBeat < time + .21) {
      const delay = nextBeat - time;
      const step = beat % 16;
      const bar = Math.floor(beat / 16) % 8;
      const root = 38 + [0, -2, -4, -5, 0, 3, -4, -5][bar];
      nextBeat += eighth;
      beat = (beat + 1) % 128;
      // The rests are intentional. Distant footsteps should carry through them.
      if (voices.size > 18 || (bar === 7 && level < 2)) continue;
      if (step === 0 || step === 8) {
        const f = hz(root);
        voice('triangle', f, f, 3.4, .048, -.14, delay, .26);
        voice('sine', f * 1.5, f * 1.504, 3.2, .031, .16, delay, .34);
      }
      if (level === 0 && step % (settled ? 4 : 8) === 2) {
        const note = motifs[theme][(bar + Math.floor(step / 4)) % 8];
        chime(50 + note + (theme === 'winter' ? 12 : 0), .024, step < 8 ? -.32 : .32, delay);
      }
      if (level && step % (level >= 3 ? 2 : 4) === 0) {
        voice('sine', 116, 43, .3, .082, 0, delay);
        const f = hz(root + [12, 19, 15, 13][Math.floor(step / 4)]);
        voice('triangle', f * 1.015, f, .35, .042, .15, delay);
      }
      if (level >= 3 && step % 4 === 2) voice('air', 2700, 280, .16, .064, -.22, delay);
      if (level === 4 && step % 4 === 3) chime(root + 31, .034, -.33, delay);
    }
  }

  function eventsAt(events, player) {
    for (const e of events) {
      const dx = e.x - player.x, dy = e.y - player.y;
      const dist = Math.hypot(dx, dy);
      const pan = clamp((dx - dy) / 12 || 0);
      const far = dist > 19;
      const level = .13 / (1 + dist * .14);
      if (e.type === 'alarm' && ready('bell', 1.4)) {
        chime(77, .101, pan); chime(77, .083, pan, .22);
      } else if (e.type === 'wave' && ready('wave', 2)) {
        voice('triangle', 196, 191, 1, .07, 0, 0, .11);
        voice('triangle', 147, 142, 1, .055, 0, .29, .16);
      } else if (e.type === 'enraged' && ready('rage', 3)) growl(.17, 0);
      else if (e.type === 'collect' && e.entityId === player.id && ready('coin', .12)) {
        chime(78, .075, 0); chime(85, .06, 0, .093);
      } else if (e.type === 'damage' && e.entityId === player.id && ready('hurt', .27)) {
        voice('triangle', 690, 164, .23, .12, 0);
        voice('sine', 182, 55, .32, .17, 0);
      } else if (far || !Number.isFinite(level)) continue;
      else if (e.type === 'creak' && ready('creak', .4)) {
        voice('triangle', 390, 145, .32, level, pan);
        voice('air', 1100, 2400, .23, level, pan, .03);
      } else if (e.type === 'squeak' && ready('call', .45)) {
        voice('sine', 1550, 2820, .14, level*1.25, pan);
        voice('sine', 2560, 930, .22, level, pan, .13);
      } else if ((e.type === 'signal' || e.type === 'report') && ready(e.type, .66)) {
        voice('sine', 1210, 2110, .16, level, pan);
        voice('sine', 1580, e.type === 'report' ? 660 : 2300, .21, level, pan, .12);
      } else if (e.type === 'windup' && ['cat-charge','pounce','tail-sweep','roar'].includes(e.kind)
        && ready('claw', .6)) growl(level * 1.6, pan);
      else if (e.type === 'attack' && ['roar','pounce','claw'].includes(e.kind) && ready('slam', .38)) {
        voice('air', 2200, 198, .43, level * 2.6, pan);
        voice('sine', 185, 42, .48, level * 1.7, pan);
      } else if ((e.type === 'build' || e.type === 'upgrade') && ready('build', .24)) {
        voice('triangle', 312, 140, .13, level, pan);
        voice('air', 4500, 500, .19, level * 2, pan, .09);
        if (e.type === 'upgrade') chime(81, level, pan, .14);
      } else if (e.type === 'destroy' && ready('collapse', .32)) {
        voice('air', 2080, 260, .73, level * 3, pan);
        voice('triangle', 175, 41, .61, level, pan, .1);
      } else if (e.type === 'impact' && ready('impact', .125) && voices.size < 21) {
        voice('air', 3600, 240, .146, level * 1.8, pan);
        voice('triangle', 380, 85, .109, level * .65, pan);
      }
    }
  }

  function update(next, events, player, settings) {
    if (disposed) return;
    time = ctx.currentTime;
    const v = Math.max(0, clamp(Number(settings.volume) || 0));
    if (volume !== v) {
      volume = v;
      master.gain.setTargetAtTime(v, time, .012);
    }
    if (!v || !next || !player || ctx.state !== 'running') return;
    if (match !== next.matchId) {
      match = next.matchId;
      ending = false;
      nextBeat = time; beat = dangerUntil = 0;
      cooldowns.clear();
    }
    if (next.status === 'won' || next.status === 'lost') {
      if (!ending) {
        ending = true;
        const melody = next.status === 'won' ? [62,66,69,74] : [55,51,50,38];
        melody.forEach((note,i) => chime(note, .093, 0, i * .21));
      }
      return;
    }
    eventsAt(events || [], player);
    for (const nest of next.nests || []) {
      const dx=nest.x-player.x, dy=nest.y-player.y;
      if (!['stirring','active','releasing'].includes(nest.phase) || Math.hypot(dx,dy)>13 || !ready('scratch',.66)) continue;
      for(let i=0;i<3;i++) voice('air', 3150, 660, .16, .1, (dx-dy)/10, .14*i);
    }
    const theme = next.mapId.replace(/-\d+$/, '');
    if (!Object.hasOwn(motifs, theme)) return;
    const visibleCat = next.enemies.find(enemy => enemy.type === 'cat');
    let cat, rat;
    const listener = next.players?.findIndex(p => p.id === player.id);
    for (const sound of next.sounds ?? next.ears?.[listener] ?? []) {
      if (sound.type === 'cat') cat = sound;
      if (sound.type === 'rat' && (!rat || rat.distance > sound.distance)) rat = sound;
    }
    if (cat && ready('paw', visibleCat?.intent === 'stalking' ? .93 : player.detection === 'chased' ? .31 : .59)) {
      const pan = cat.direction, a = .15 * (1 - cat.distance / 30);
      voice('sine', 130, 48, .25, a, pan);
      voice('air', 2320, 280, .24, a * 1.4, pan, .033);
      if (ready('breath', 2.8)) voice('air', 615, 1500, .69, a * .97, pan, .19, .18);
    }
    if (rat && ready('scuttle', .48 + Math.random() * .86)) {
      const pan = rat.direction, a = .09 * (1 - rat.distance / 30);
      for (let i = 0; i < 3; i++) voice('air', 5300, 1650, .089, a, pan, i * .085);
      if (ready('squeak', 2.33)) voice('sine', 1670, 2160, .14, a * .38, pan, .19, .04);
    }
    let settled = false;
    for (const b of next.structures) {
      if (Math.abs(b.x-player.x) > 10 || Math.abs(b.y-player.y) > 10) continue;
      settled = true;
      if (next.time - b.lastHitAt < 1200) dangerUntil = time + 2;
      if (b.type === 'generator' && ready('gear', 1.34)) {
        const pan = (b.x - player.x - b.y + player.y) / 14;
        voice('air', 1300, 540, .56, .046, pan, 0, .09);
        voice('triangle', 240, 165, .13, .024, pan, .29);
      }
    }
    const lastStand = next.catHp && next.catHp.hp <= .2 * next.catHp.maxHp;
    const level = lastStand ? 4 : player.detection === 'chased' || dangerUntil > time ? 3
      : player.detection === 'tracked' || visibleCat ? 2 : player.detection === 'suspected' || cat ? 1 : 0;
    if (level >= 2 && ready('pulse', level > 2 ? .63 : .87)) {
      voice('sine', 91, 54, .145, .097, 0);
      voice('sine', 95, 64, .16, .063, 0, .139);
    }
    if (level < 2 && ready('room', 2.6 + Math.random() * 2.1)) {
      const pan = Math.random() * 1.5 - .75;
      if (theme === 'underground') voice('sine', 500, 1060, .147, .045, pan);
      else if (theme === 'manor') voice('triangle', 242, 311, .49, .016, pan, 0, .14);
      else voice('air', theme === 'winter' ? 460 : 280, 880, 2.93, .056, pan, 0, .86);
    }
    score(theme, level, settled);
  }
  function dispose() {
    disposed = true;
    master.disconnect();
    for (const source of voices) source.stop();
    voices.clear();
    cooldowns.clear();
  }
  return { update, dispose };
}
