/* A feeding migration uses the same terrain, schools and predator AI as free swimming. */
(() => {
  'use strict';

  const grounds = {
    reef: {
      name: 'Coral Gardens', species: 'Gilded Chromis', short: 'chromis',
      colors: ['#ffaf44', '#f5e9a4'], size: .38, cruise: 7, strategy: 'reefThread',
      hint: 'Graze between hunts. A chain of fish grows your body faster.',
      trait: 'Endurance fins', stat: 'sprintRegen', bonus: 2
    },
    kelp: {
      name: 'Giant Kelp Forest', species: 'Emerald Pipefish', short: 'pipefish',
      colors: ['#55975c', '#e9dea5'], size: .64, cruise: 8, strategy: 'grazer',
      hint: 'Cruise low in the kelp to hide your outline from hunters.',
      trait: 'Kelp camouflage', stat: 'stealth', bonus: .08
    },
    wreck: {
      name: 'Sable Wrecks', species: 'Copper Sweeper', short: 'sweepers',
      colors: ['#b75834', '#f0d2a3'], size: .79, cruise: 9, strategy: 'shortHop',
      hint: 'A crosscurrent runs along the wreck. Approach from upstream.',
      trait: 'Rudder fins', stat: 'turn', bonus: .35
    },
    cathedral: {
      name: 'Glass Sponge Cathedral', species: 'Pearl Glassfish', short: 'glassfish',
      colors: ['#88b3d4', '#f7dcf4'], size: .85, cruise: 8, strategy: 'slowSchool', glow: true,
      hint: 'Cruise among the sponges to feed on suspended plankton.',
      trait: 'Long-range senses', stat: 'preySense', bonus: 12
    },
    vents: {
      name: 'Black Smoker Field', species: 'Ember Eelpout', short: 'eelpout',
      colors: ['#994f6e', '#ffad62'], size: 1.06, cruise: 9, strategy: 'bubbleDrift', eel: true,
      hint: 'Hunt along the edge of the chimney. Its hot plume rises in pulses.',
      trait: 'Efficient muscles', stat: 'sprintDrain', bonus: 4
    },
    trench: {
      name: 'Lantern Trench', species: 'Ghost Lanternfish', short: 'lanternfish',
      colors: ['#58699c', '#75fff0'], size: 1.22, cruise: 9.5, strategy: 'school', glow: true,
      hint: 'Follow the lights at cruising speed. Sprinting alerts nearby predators.',
      trait: 'Abyssal jaws', stat: 'bitePower', bonus: .035
    },
    brine: {
      name: 'Brine Hollows', species: 'Violet Brinefin', short: 'brinefin',
      colors: ['#9672b6', '#ffdbb0'], size: .72, cruise: 8, strategy: 'bubbleDrift', glow: true,
      hint: 'Hunt just above the brine. The dense water pulls swimmers toward the bed.'
    },
    ossuary: {
      name: 'Leviathan Ossuary', species: 'Ivory Rattlefish', short: 'rattlefish',
      colors: ['#b8c2ab', '#fff3c9'], size: .86, cruise: 9, strategy: 'reefThread',
      hint: 'Cruise among the fossil ribs to break a hunter’s line of sight.'
    },
    rift: {
      name: 'Basalt Rift', species: 'Ruby Cinderfish', short: 'cinderfish',
      colors: ['#9c4454', '#ffb76d'], size: .94, cruise: 9.5, strategy: 'shortHop', glow: true,
      hint: 'Rising currents lift feeding schools from the basalt floor.'
    }
  };

  const species = {};
  for (const [id, ground] of Object.entries(grounds)) {
    species[id] = {
      name: ground.species, color: ground.colors[0], color2: ground.colors[1],
      min: 0, max: 1, size: ground.size, sizeMin: ground.size * .75, sizeMax: ground.size * 1.16,
      speed: ground.cruise, cruiseSpeed: ground.cruise, turn: 2.7, turnSpeed: 2.7,
      detect: 26, aggro: 0, danger: .03, strategy: ground.strategy,
      easyPrey: true, glow: !!ground.glow, eel: !!ground.eel
    };
  }

  const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));
  const distance = (a, b) => Math.hypot(a.x - b.x, a.y - b.y, a.z - b.z);
  function mix(seed, index) {
    let n = Math.imul(seed ^ (index + 1), 0x45d9f3b);
    n = Math.imul(n ^ (n >>> 16), 0x45d9f3b);
    return ((n ^ (n >>> 16)) >>> 0) / 4294967296;
  }

  function create({seed, floorHeight, biomeAt, landmark, frontier, offshoreSite, maxFish, spawnShoal, die}) {
    const sites = {};
    for (const id of ['reef','kelp','wreck','cathedral','vents','trench']) sites[id] = landmark(id);
    const inner = mix(seed, 1) < .5 ? ['kelp', 'wreck'] : ['wreck', 'kelp'];
    const outer = distance(sites[inner[1]], sites.vents) < distance(sites[inner[1]], sites.cathedral)
      ? ['vents', 'cathedral'] : ['cathedral', 'vents'];
    const route = ['reef', ...inner, ...outer, 'trench'];
    const charted = new Set();
    let completed = 0, caught = 0, reserve = 100, elapsed = 0, nextSpawn = 0;
    let notice = '', noticeUntil = 0, warning = '', detection = 1, starved = false;
    let zoneId = 'reef', clearance = 24, sampleIn = 0;
    let offshore = null, currentRegion = {tier:0}, highestTier = 0, offshoreHunts = 0;
    let coreCaught = 0, schoolNumber = 0, nextDriftSchool = 0;
    let groundId, patch, tag, goal;

    function prepareGround() {
      offshore = null;
      groundId = route[charted.size];
      const center = sites[groundId];
      const angle = 2 * Math.PI * mix(seed, charted.size + 41);
      let radius = groundId === 'vents' ? 72 : groundId === 'wreck' ? 78 : 44;
      let x = center.x, z = center.z;
      // Keep the whole school in its habitat when a seed bends a boundary towards the landmark.
      // Try both sides before shortening the offset, preserving space around the wreck and vent.
      for (; radius >= 1; radius *= .5) {
        let fits = false;
        for (const side of [1, -1]) {
          x = center.x + Math.sin(angle) * radius * side;
          z = center.z + Math.cos(angle) * radius * side;
          fits = biomeAt(x, z).id === groundId && [-12, 12].every(dx =>
            [-12, 12].every(dz => biomeAt(x + dx, z + dz).id === groundId));
          if (fits) break;
        }
        if (fits) break;
      }
      if (radius < 1) { x = center.x; z = center.z; }
      let y = floorHeight(x, z) + (groundId === 'wreck' ? 46 : 34);
      if (groundId === 'vents' && radius < 42) y = Math.max(y, center.y + 112);
      if (groundId === 'wreck' && radius < 42) y = Math.max(y, center.y + 32);
      y = Math.min(-12, y);
      patch = {x, y, z, name: grounds[groundId].name};
      tag = groundId + '-' + charted.size;
      goal = 3 + Math.floor(charted.size / 4);
      caught = coreCaught;
      nextSpawn = elapsed;
    }
    prepareGround();

    function prepareOffshore(tier, bearing, p) {
      const site = offshoreSite(tier, bearing);
      groundId = site.biomeId;
      offshore = {tier, bearing, region:site.name};
      // The first offshore school meets the swimmer in the water column. Subsequent
      // migrations descend gradually, with the same seafloor clearance as ambient fish.
      const descent = Math.min(165, 35 + 16 * tier);
      const clearanceY = floorHeight(site.x, site.z) + Math.max(36, Math.min(100, p.size));
      const y = Math.min(-12, Math.max(clearanceY, p.pos.y - descent));
      patch = {x:site.x, y, z:site.z, name:site.name};
      tag = 'offshore-' + (++schoolNumber);
      goal = Math.min(6, 3 + Math.floor(tier / 3));
      caught = 0;
      nextSpawn = elapsed;
    }

    function locate(state) {
      const p = state.player, {x,z} = p.pos;
      currentRegion = frontier(x, z);
      const tier = currentRegion.tier;
      highestTier = Math.max(highestTier, tier);
      if (!tier) {
        if (offshore && charted.size < route.length) prepareGround();
        return;
      }
      const bearing = Math.atan2(x,z);
      if (!offshore) {
        coreCaught = caught;
        prepareOffshore(tier, bearing, p);
        return;
      }
      // A player can strike out on any bearing or skip a migration entirely.
      // Keep the target nearby when they deliberately cross sectors or tiers.
      const turn = bearing - offshore.bearing;
      const sideTravel = Math.abs(Math.atan2(Math.sin(turn),Math.cos(turn))) * Math.hypot(x,z);
      if (tier > offshore.tier || tier < offshore.tier - 1) {
        prepareOffshore(tier, bearing, p);
      } else if (sideTravel > 1100) {
        prepareOffshore(offshore.tier, bearing, p);
      }
    }

    function ventPhase() { return (elapsed + (seed >>> 0) % 12) % 12; }
    function ventIntensity() {
      const phase = ventPhase();
      return clamp(Math.min((phase - 7) / .28, (10 - phase) / .48), 0, 1);
    }

    function nearestSchool(state) {
      let nearest = null, best = 230;
      for (const fish of state.fish) {
        if (fish.habitatSchool !== tag || fish.removed) continue;
        const range = distance(fish.pos, state.player.pos);
        if (range < best) { best = range; nearest = fish; }
      }
      return nearest;
    }

    function inviteSchool(state, pos, type, schoolTag, emergency = false) {
      // Accommodate the school by retiring distant ambient fish. During a packed
      // close encounter the existing fish remain available to finish the hunt.
      const slots = Math.min(7, maxFish);
      for (let i = state.fish.length - 1; i >= 0 && maxFish - state.fish.length < slots; i--) {
        const fish = state.fish[i];
        if (fish.type?.giant || fish.giant || fish.habitatSchool === tag) continue;
        if (distance(fish.pos, state.player.pos) < (emergency ? 82 : 170)) continue;
        fish.removed = true;
        state.fish.splice(i, 1);
      }
      if (state.fish.length < maxFish) spawnShoal({pos: {...pos}, type, tag:schoolTag});
    }

    function feedingSchool(p) {
      const base = species[groundId];
      if (!offshore) return base;
      // Migrations concentrate larger adult fish as pressure increases. Young
      // explorers still find juveniles small enough for their natural bite.
      const adultSize = base.size * (1.3 + .70 * Math.pow(offshore.tier, .62));
      const size = Math.min(p.size * .72, adultSize);
      return {...base, modelType:base, size, sizeMin:size * .72, sizeMax:Math.min(size * 1.12, p.size * .84)};
    }

    function replenishOpenWater(state) {
      if (!currentRegion.tier || elapsed < nextDriftSchool) return;
      nextDriftSchool = elapsed + 8;
      const p = state.player;
      const foodNearby = state.fish.some(f => !f.removed && f.size <= p.size * .9 && distance(p.pos,f.pos) < 105);
      if (foodNearby) return;
      const reach = 56 + Math.min(26,p.size), yaw = p.yaw || 0;
      const x = p.pos.x + Math.sin(yaw) * reach, z = p.pos.z + Math.cos(yaw) * reach;
      const y = Math.min(-10,Math.max(floorHeight(x,z) + 16,p.pos.y));
      const base = species[zoneId] || species.trench;
      const size = Math.min(p.size * .44, .55 + Math.sqrt(currentRegion.tier) * .4);
      const fry = {...base, modelType:base, size, sizeMin:size * .72, sizeMax:size * 1.10};
      inviteSchool(state, {x,y,z}, fry, 'drifting-fry', true);
    }

    function update(state, dt) {
      if (state.mode !== 'play' || dt <= 0 || starved) return;
      elapsed += dt;
      sampleIn -= dt;
      const p = state.player;
      if (sampleIn <= 0) {
        locate(state);
        const zone = biomeAt(p.pos.x, p.pos.z);
        zoneId = zone.id;
        clearance = p.pos.y - floorHeight(p.pos.x, p.pos.z);
        sampleIn = .18;
      }
      detection = 1;
      warning = '';
      // At cruising speed a full stomach supports over three minutes of travel.
      let drain = .49 + (p.sprinting ? .60 : 0) + Math.min(.16, Math.abs(p.pos.y) * .00010);
      if (zoneId === 'kelp' && clearance < 66 && !p.sprinting) {
        detection = .60;
      } else if (zoneId === 'ossuary' && clearance < 70 && !p.sprinting) {
        detection = .62;
      } else if (zoneId === 'brine' && clearance < 36) {
        p.vel.y -= 6.5 * dt;
      } else if (zoneId === 'rift' && clearance < 85 && Math.sin(p.pos.x*.018 + p.pos.z*.009) > .6) {
        p.vel.y += 8 * dt;
      } else if (zoneId === 'trench' && p.pos.y < -650 && p.sprinting) {
        detection = 1.24;
        warning = 'Sprint noise carries in the trench';
      } else if (zoneId === 'cathedral' && clearance < 55 && !p.sprinting && distance(p.pos, sites.cathedral) < 98) {
        drain -= 1.5;
      } else if (zoneId === 'wreck' && clearance < 90 && distance(p.pos, sites.wreck) < 143) {
        const heading = mix(seed, 6) * Math.PI * 2;
        const surge = Math.sin(elapsed * .30 + seed % 17) * 8 * dt;
        p.vel.x += Math.sin(heading) * surge;
        p.vel.z += Math.cos(heading) * surge;
      } else if (zoneId === 'vents') {
        const vent = sites.vents;
        const height = p.pos.y - vent.y;
        const reach = Math.hypot(p.pos.x - vent.x, p.pos.z - vent.z);
        if (height >= -5 && height < 100 && reach < 42) {
          const phase = ventPhase();
          if (phase > 4 && phase < 7) warning = 'Chimney rumbling · clear the plume';
          if (phase >= 7 && phase < 10) {
            warning = 'Hot plume · swim away from the chimney';
            if (reach < 31) {
              const strength = ventIntensity();
              drain += 4 * strength;
              p.vel.y += 20 * strength * dt;
            }
          }
        }
      }
      reserve = clamp(reserve - drain * dt, 0, 100);
      if (reserve <= 0) {
        starved = true;
        die('You ran out of food.', 'Catch small fish or graze on sea plants to replenish your reserve.');
        return;
      }
      if ((offshore || charted.size > 0) && elapsed >= nextSpawn && distance(p.pos, patch) < 178) {
        nextSpawn = elapsed + 5;
        if (!nearestSchool(state)) inviteSchool(state, patch, feedingSchool(p), tag);
      }
      replenishOpenWater(state);
    }

    function eat(state, fish) {
      if (state.mode !== 'play' || starved) return;
      const p = state.player;
      locate(state);
      const featured = fish.habitatSchool === tag;
      reserve = Math.min(100, reserve + 9 + 8 * Math.min(2, fish.size / Math.max(1, p.size)) + (featured ? 5 : 0));
      const atGround = !offshore && !charted.size ? biomeAt(fish.pos.x, fish.pos.z).id === 'reef' : distance(fish.pos, patch) < 105;
      if (!atGround && !featured) return;
      if (++caught < goal) return;
      const ground = grounds[groundId];
      completed++;
      reserve = Math.min(100, reserve + 28);
      if (offshore) {
        const {tier, bearing} = offshore;
        offshoreHunts++;
        const growth = .9 + .85 * tier / (tier + 7);
        p.mass += 2 * p.size * growth + growth * growth;
        notice = 'Tier ' + tier + ' feeding complete · biomass gained';
        prepareOffshore(tier + 1, bearing, p);
      } else {
        charted.add(groundId);
        coreCaught = 0;
        p.mass += Math.max(.65, p.size * .78);
        p.mods[ground.stat] = (p.mods[ground.stat] || 0) + ground.bonus;
        notice = ground.trait + ' evolved';
        if (charted.size === route.length) {
          notice = 'Six habitats charted · offshore migration discovered';
          prepareOffshore(1, Math.atan2(p.pos.x,p.pos.z), p);
        } else {
          prepareGround();
        }
      }
      noticeUntil = elapsed + 6;
    }

    function graze(state) {
      if (state.mode === 'play' && !starved) reserve = Math.min(100, reserve + 5);
    }

    function waypoint(state) {
      if (!offshore && !charted.size && biomeAt(state.player.pos.x, state.player.pos.z).id === 'reef') return null;
      const fish = nearestSchool(state);
      return fish ? {...fish.pos, name: grounds[groundId].species} : patch;
    }

    function hud(state) {
      const p = state.player, ground = grounds[groundId];
      const stage = p.size < 1.55 ? 'Hatchling' : p.size < 2.5 ? 'Forager' : p.size < 4.3 ? 'Hunter' : p.size < 7 ? 'Predator' :
        p.size < 16 ? 'Apex' : p.size < 35 ? 'Colossus' : p.size < 70 ? 'Leviathan' : 'Ocean Titan';
      const nursery = !offshore && !charted.size;
      const local = (nursery && zoneId === 'reef') || distance(p.pos, patch) < 178 || !!nearestSchool(state);
      const destination = offshore ? offshore.region : ground.name;
      const objective = nursery ? 'Feed in the reef' : (local ? 'Feed at ' : 'Reach ') + destination;
      const giant = state.giantEncounter;
      const imminentAttack = giant?.phase === 'warning' || giant?.phase === 'surge';
      const alert = imminentAttack ? giant.warning : '';
      return {
        reserve, stage, surveyed: charted.size, completed,
        frontier: !!offshore, tier:currentRegion.tier, region:currentRegion.name || grounds[zoneId]?.name,
        targetTier:offshore?.tier || 0, highestTier, offshoreHunts, sighting:giant?.name || '',
        objective: objective + (local ? ' · ' + caught + '/' + goal : ''),
        detail: local ? (nursery ? 'Swim into smaller fish to eat.' : 'Hunt the ' + ground.short + ' or nearby fish.') : ground.hint,
        warning: alert || (reserve < 24 ? 'Low food reserve · eat fish or graze' : warning || giant?.warning || ''),
        notice: elapsed < noticeUntil ? notice : ''
      };
    }
    return {update, eat, graze, hud, waypoint, ventPhase, ventIntensity, detectionScale: () => detection};
  }

  globalThis.DeepSeaSurvival = {create, preyFor: id => species[id]};
})();
