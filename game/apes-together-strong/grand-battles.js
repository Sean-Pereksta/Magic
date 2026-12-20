/* Keep remote companies on the same routes and rosters as nearby troops.
   Only the frequency of peaceful marching and standing orders changes. */
(() => {
  'use strict';
  const game = ATSGame.prototype;
  const fields = new WeakMap();
  const cell = 384;
  const alive = actor => actor.hp > 0;
  const cellKey = (x, y) => Math.floor(x / cell) + ',' + Math.floor(y / cell);

  function field(g) {
    let state = fields.get(g);
    if (!state) {
      state = { refresh: 0, fronts: new Set(), quiet: new Set(), answers: [], nextCall: 0 };
      fields.set(g, state);
    }
    return state;
  }

  function survey(g, state) {
    g._armySites?.clear();
    state.refresh = g.time + .25;
    state.fronts.clear();
    state.quiet.clear();
    const examined = new Map();
    const divisions = Object.values(g._champions?.divisions || {});
    if (g.fieldArmies?.forces.length) {
      window.ATSFieldArmies.prune(g);
      for (const force of g.fieldArmies.forces) divisions.push(force);
    }
    for (const division of divisions) {
      if (division.suspended) continue;
      let safe = !division.target && !division.fallingBack;
      for (const id of division.memberIds) {
        const a = g.apesById.get(id);
        if (!a || a.hp <= 0 || (a.x - g.king.x) ** 2 + (a.y - g.king.y) ** 2 < 900 ** 2) continue;
        const key = cellKey(a.x, a.y);
        // One readiness check per occupied cell, even for an entire column.
        if (a._fieldArmyId && (a.nearestOrder || a._navCrossing || a.siegeTransition)) safe = false;
        if (!examined.has(key)) {
          const x = Math.floor(a.x / cell), y = Math.floor(a.y / cell);
          // Wake existing opponents across the entire formation, including stragglers.
          for (let i = x - 2; i <= x + 2; i++) {
            for (let j = y - 2; j <= y + 2; j++) state.fronts.add(i + ',' + j);
          }
          const cx = (x + .5) * cell, cy = (y + .5) * cell;
          window.ATSHumanFronts?.visitCell?.(g,cx,cy);
          examined.set(key, g.humanGrid.any(cx, cy, 1024, alive) ||
            g.vehicleGrid.any(cx, cy, 1024, alive) || g.focusGrid.any(cx, cy, 800));
        }
        if (examined.get(key)) safe = false;
      }
      if (safe) state.quiet.add(division.id);
    }
  }

  const tier = game.actorTier;
  game.actorTier = function (a) {
    const original = tier.call(this, a);
    if (original !== 2) return original;
    if (a.species) return a._fieldArmyId ? 1 : original;
    const fronts = fields.get(this)?.fronts;
    return fronts?.size && fronts.has(cellKey(a.x, a.y)) ? 1 : original;
  };

  game.companyInterval = function (a) {
    const division = this._champions?.divisions[a.divisionId];
    if ((!division && !a._fieldArmyId) || division?.suspended || division?.target || division?.fallingBack ||
        !fields.get(this)?.quiet.has(division?.id || a._fieldArmyId) || a.attackTimer > 0 || a.hitTimer > 0 ||
        a.wallClimb || a.palisadeClimb || a.siegeTransition || a.onWallId || a.throwWindup ||
        a.rallyCast || a.blastReaction || this.time - (a.lastHit ?? -10) < 2) return 1 / 15;
    return a.moving ? .125 : .25;
  };

  // Replies follow actual groups on either side of the isometric screen.
  // They are presentation cues only and never recursively issue noise or orders.
  const sound = game.sound;
  game.sound = function (name, ...args) {
    const result = sound.call(this, name, ...args);
    if (!['call', 'charge', 'recall', 'hold', 'command'].includes(name)) return result;
    const state = field(this);
    if (this.time < state.nextCall || this.apes.length < 20) return result;
    const sides = [{ count: 0 }, { count: 0 }];
    for (const a of this.apes) {
      if (a.hp <= 0 || a.settlementId || !['follow', 'hold', 'charge'].includes(a.state)) continue;
      const dx = a.x - this.king.x, dy = a.y - this.king.y;
      const distance = Math.hypot(dx, dy);
      if (distance < 100 || distance > 1800) continue;
      const side = sides[dx > dy ? 1 : 0];
      side.count++;
      if (!side.actor || distance < side.distance) Object.assign(side, { actor: a, distance });
    }
    state.answers = sides.filter(side => side.count >= 5).sort((a, b) => a.distance - b.distance);
    state.answers.forEach((answer, i) => { answer.at = this.time + .48 + answer.distance / 2000 + i * .42; });
    state.nextCall = this.time + 3;
    return result;
  };

  const relevance = game.buildRelevance;
  game.buildRelevance = function () {
    const result = relevance.call(this);
    const state = field(this);
    if (this.time >= state.refresh) survey(this, state);
    while (state.answers.length && state.answers[0].at <= this.time) {
      const {actor} = state.answers.shift();
      if (actor.hp <= 0 || actor.settlementId || !this.apesById.has(actor.id)) continue;
      const dx = actor.x - this.king.x, dy = actor.y - this.king.y;
      const distance = Math.hypot(dx, dy);
      if (distance > 1800) continue;
      const pan = Math.max(-.9, Math.min(.9, (dx - dy) / Math.max(240, distance)));
      this.hooks.sound?.('companyAnswer', .27 / (1 + distance / 700), pan);
    }
    return result;
  };

  if (window.ATSAudio) {
    const play = ATSAudio.prototype.play;
    ATSAudio.prototype.play = function (name, strength, pan) {
      if (name !== 'companyAnswer') return play.call(this, name, strength, pan);
      if (!this._ready() || !this.volume || window.document?.hidden ||
          this.sources.size + 3 > this.maxVoices - 8) return;
      this._roar(pan < 0 ? 108 : 134, strength, pan, .48);
    };
  }

  if (!window.ATSRenderer) return;
  // Share the embroidered champion cloth. Keep the pole rigid and ripple the
  // fly in strips. One full standard leads, with smaller colors down the column.
  function standard(renderer, actor, color, captain) {
    if (!actor || actor.hp <= 0 || actor.champion?.prisonChampion) return;
    // The bearer stows the pole to climb. On a parapet the same flag
    // follows the body instead of being planted through the masonry.
    if (actor.siegeTransition || actor.wallClimb || actor.palisadeClimb) return;
    const z = renderer.camera.zoom;
    const point = renderer.renderPoint(actor, actor.elevation || 0);
    const scale = Math.min(1.22, z) * (captain ? .63 : .44);
    if (!renderer.visible(point, 140 * scale)) return;
    const image = window.ATSChampionArt?.standardImage(color);
    if (!image) return;
    const c = renderer.ctx;
    c.save();
    c.translate(point.x - 18 * z, point.y - 32 * z - 99 * scale);
    c.scale(scale, scale);
    if(window.ATSStandards){
      window.ATSStandards.standard(renderer,c,image,actor,color);
    } else if (renderer.reducedMotion || renderer.detailLevel >= 3) {
      c.drawImage(image, 0, 0, 70, 105);
    } else {
      c.drawImage(image, 0, 0, 20, 210, 0, 0, 10, 105);
      for (let i = 0; i < 6; i++) {
        const x = 10 + i * 10;
        const ripple = Math.sin(renderer.time * 5 - i * .6 + (actor.phase || 0)) * i * .55;
        c.drawImage(image, x * 2, 0, 20, 210, x, ripple, 10.1, 105);
      }
    }
    c.restore();
  }

  const atmosphere = ATSRenderer.prototype.drawAtmosphere;
  ATSRenderer.prototype.drawAtmosphere = function (c, king, view, g) {
    for (const template of window.ATSDivisions || []) {
      const division = g._champions?.divisions[template.id];
      if (!division || division.suspended) continue;
      const leader = g.apesById.get(division.commanderId);
      const bearers = [];
      const show = (actor, captain) => {
        if (!actor || actor.hp <= 0 || Math.hypot(actor.x - king.x, actor.y - king.y) > view + 95) return;
        const p = this.project(actor.x, actor.y);
        if (bearers.some(b => Math.hypot(b.x - p.x, b.y - p.y) < 65 * this.camera.zoom)) return;
        bearers.push(p);
        standard(this, actor, template.color, captain);
      };
      show(leader, true);
      for (let i = 24; i < division.memberIds.length && bearers.length < 4; i += 24) {
        show(g.apesById.get(division.memberIds[i]), false);
      }
    }
    // One color-matched flag per independent field force, bounded in crowds.
    let flags = 0;
    for (const f of g.fieldArmies?.forces || []) {
      const lead = g.apesById.get(f.memberIds[0]);
      if (!lead || lead._fieldArmyId !== f.id || Math.hypot(lead.x - king.x, lead.y - king.y) > view + 95) continue;
      standard(this, lead, f.color, true);
      if (++flags >= 12) break;
    }
    return atmosphere.call(this, c, king, view, g);
  };
})();
