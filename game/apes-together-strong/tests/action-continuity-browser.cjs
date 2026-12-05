'use strict';
// Exercise the installed renderer, including its offscreen loadout composites.
// A resolver-only assertion misses late substitutions in hit and corpse paths.
const assert = require('node:assert/strict');
const path = require('node:path');
const {pathToFileURL} = require('node:url');
const {chromium} = require('playwright');

(async () => {
  const browser = await chromium.launch({headless:true, executablePath:process.env.CHROMIUM_PATH || undefined});
  try {
    const page = await browser.newPage(), errors = [];
    page.on('pageerror', e => errors.push(e.message));
    // The tribe selector paints on startup, before the main test can attach.
    await page.addInitScript(() => {
      window.tribeSources = {};
      const draw = CanvasRenderingContext2D.prototype.drawImage;
      CanvasRenderingContext2D.prototype.drawImage = function(image, ...args) {
        if (this.canvas.width === 140 && this.canvas.height === 130) {
          const tribe = this.canvas.closest('.tribe-choice')?.querySelector('input')?.value;
          if (tribe) {
            const id = Object.keys(window.ATSVisualAssets?.images || {}).find(k => ATSVisualAssets.images[k] === image);
            if (id?.startsWith('characters-')) (window.tribeSources[tribe] ||= []).push(id);
          }
        }
        return draw.call(this,image,...args);
      };
    });
    const file = process.argv[2] || path.resolve(__dirname, '../../apes-together-strong.html');
    await page.goto(pathToFileURL(path.resolve(file)).href);
    await page.waitForFunction(() => window.ATSCharacterArt && ATSVisualAssets.status !== 'loading', null, {timeout:60000});
    const report = await page.evaluate(async () => {
      const assets = ATSVisualAssets, names = new WeakMap(), provenance = new WeakMap();
      const remember = () => {
        for (const [id, image] of Object.entries(assets.images))
          if (id.startsWith('characters-')) names.set(image, id);
      };
      remember();
      const canvas = document.createElement('canvas');
      canvas.width = canvas.height = 384;
      const renderer = new ATSRenderer(canvas), ctx = renderer.ctx;
      Object.assign(renderer, {time:10, detailLevel:0, quality:'high', reducedMotion:false});
      renderer.camera.zoom = 1;
      renderer.project = () => ({x:0, y:0});
      renderer.visible = () => true;
      ctx.translate(192, 200);

      // Propagate the original sheet IDs through cached canvases and bitmaps.
      // Trace only draws reaching our destination, ignoring the running menu.
      let sources = new Set(), draws = 0;
      const trace = proto => {
        const draw = proto.drawImage;
        proto.drawImage = function(image, ...args) {
          let ids = names.has(image) ? [names.get(image)] : provenance.get(image);
          if (ids?.[0] === 'characters-march-compact') {
            const {cell, across, ids: sheets} = assets.manifest.march.compact;
            const col = Math.floor(args[0] / (34 * cell));
            const row = Math.floor(args[1] / (5 * cell));
            ids = [sheets[row * across + col]];
          }
          if (ids) {
            const dest = this.canvas === canvas ? sources : provenance.get(this.canvas) || new Set();
            for (const id of ids) dest.add(id);
            if (this.canvas !== canvas) provenance.set(this.canvas, dest);
          }
          return draw.call(this, image, ...args);
        };
      };
      trace(CanvasRenderingContext2D.prototype);
      if (window.OffscreenCanvasRenderingContext2D) {
        trace(OffscreenCanvasRenderingContext2D.prototype);
        const transfer = OffscreenCanvas.prototype.transferToImageBitmap;
        OffscreenCanvas.prototype.transferToImageBitmap = function() {
          const bitmap = transfer.call(this);
          if (provenance.has(this)) provenance.set(bitmap, provenance.get(this));
          provenance.delete(this);
          return bitmap;
        };
      }

      const looks = [];
      for (const species of ATSCharacterArt.species) {
        looks.push([species, {species}]);
        ['basicArmor','reinforcedArmor','heavyArmor'].forEach((body,i) =>
          looks.push(['armor-'+species+'-tier'+(i+1), {species, outfit:{body}}]));
        for (const regalia of ['ironwood','glacier','sovereign']) {
          looks.push(['armor-'+species+'-'+regalia, {species, regalia, outfit:{body:'heavyArmor'}}]);
        }
      }
      for (const tribeId of ['ironback','shadowhand','emberwood']) {
        const king = {id:'king', species:'gorilla', tribeId};
        looks.push([tribeId, king]);
        for (const name of ['age1','age2','command','power','shadow'])
          looks.push(['armor-'+tribeId+'-'+name, {...king, outfit:{royal:name+'Royal'}}]);
      }
      ['pistol','rifle','machine','sniper'].forEach((kind,i) =>
        looks.push(['human'+i, {id:'human-'+i, type:'human', kind}]));

      const actor = {id:'ape-test', type:'ape', hp:100, maxHp:100, age:240,
        dir:0, x:0, y:0, phase:0, state:'follow', moving:false};
      const animation = (kind, phase=.25) => ({animation:{kind, start:10-phase, duration:1}});
      function check(look, a, label, corpse=false) {
        sources = new Set();
        ctx.save();
        try {
          if (corpse) renderer.drawCorpses({corpses:[a]});
          else if (a.type === 'human') renderer.drawHuman(ctx, a);
          else renderer.drawApe(ctx, a, a.id === 'king', 0);
        } finally { ctx.restore(); }
        if (sources.size !== 1 || !sources.has('characters-march-'+look))
          throw Error(look+' '+label+' reduced='+renderer.reducedMotion+' drew '+([...sources].join(', ')||'no character'));
        draws++;
      }

      // Simulate a cold upgrade even if an earlier menu draw warmed the cache.
      const get = assets.get, cold = 'characters-march-armor-chimpanzee-tier2';
      const pending = {...actor, species:'chimpanzee', outfit:{body:'reinforcedArmor'}, hitTimer:.1};
      assets.get = id => id === cold ? null : get.call(assets,id);
      try { check('armor-chimpanzee-tier2', pending, 'upgrade pending'); }
      finally { assets.get = get; }
      await assets.preload([cold]); remember();
      check('armor-chimpanzee-tier2', pending, 'upgrade ready');

      for (const [look, appearance] of looks) {
        if (look.startsWith('armor-')) {
          assets.get = id => id === 'characters-march-'+look ? null : get.call(assets,id);
          try {
            check(look,{...actor,...appearance,hitTimer:.1},'cold impact');
            check(look,{...actor,...appearance,moving:true,equipment:{torch:true}},'cold equipped march');
          } finally { assets.get = get; }
        }
        await assets.preload(['characters-march-'+look]);
        remember();
        const human = appearance.type === 'human';
        const common = [['idle',{}], ['run',{moving:true}], ['hit',{hitTimer:.1}],
          ['knockback',{knockbackUntil:11}], ['recover',{blastReaction:{stage:'gettingUp'}}],
          ['climb',{climbingWallId:'wall',wallClimbUntil:11}], ['throw',animation('throw',.65)]];
        const specific = human
          ? [['aim',{aiming:true}], ['fire',{gunFlashUntil:11}], ['recoil',animation('recoil')], ['radio',{state:'radio'}]]
          : [...['hook','slam','tackle','backhand','uppercut','overhead','rally'].map(k=>[k,animation(k)]),
             ['victory',{celebrating:true}], ['carry',{carrying:'wood'}],
             ...['chopping','building','gathering','cooking','sawing'].map(activity=>[activity,{activity}])];
        for (const reduced of [false,true]) {
          renderer.reducedMotion = reduced;
          for (const dir of [0,Math.PI]) {
            const base = {...actor,...appearance,dir};
            for (const [label,delta] of [...common,...specific]) check(look,{...base,...delta},label);
            for (const age of [.02,.32,1.2]) {
              const dead = {...base,hp:0,age,deathAge:age,actorAge:240,life:8,fallDir:dir};
              check(look,dead,'death '+age,base.id!=='king');
            }
          }
        }
      }
      for (const tribe of ['ironback','shadowhand','emberwood']) {
        const ids = new Set(window.tribeSources[tribe]);
        if (ids.size !== 1 || !ids.has('characters-march-'+tribe))
          throw Error('Tribe selector '+tribe+' drew '+[...ids].join(', '));
      }
      return {looks:looks.length, draws, failures:assets.failures};
    });
    assert.equal(report.looks,64);
    assert.deepEqual(report.failures,[]);
    assert.deepEqual(errors,[]);
    console.log(report);
  } finally { await browser.close(); }
})().catch(error => {console.error(error); process.exitCode=1;});
