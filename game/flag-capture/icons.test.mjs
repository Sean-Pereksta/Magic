import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {FACTIONS} from './engine.mjs';
import {abilityIcon, ABILITY_ICON_KEYS} from './icons.mjs';

test('every command and faction spell has a distinct painted tile, with labels left to buttons', () => {
  const skills = Object.values(FACTIONS).flatMap(f =>
    Object.values(f.units).flatMap(u => u.abilities || [u.ability]));
  const commands = ['move', 'attack', 'guard', ...skills.map(s => s.kind)];
  assert.equal(skills.length, 42);
  assert.deepEqual(new Set(ABILITY_ICON_KEYS), new Set(commands));
  const cells = new Set();
  for (const kind of commands) {
    const icon = abilityIcon(kind);
    assert.match(icon, /^<svg[^>]+aria-hidden="true"/);
    if(['hatchery','beacon','bomb'].includes(kind)){
      assert.ok(icon.includes('/paint/'+kind+'.webp'));
      const data=readFileSync(new URL('./assets/paint/'+kind+'.webp',import.meta.url));
      assert.equal(data.toString('ascii',8,12),'WEBP');
      cells.add(kind);
      continue;
    }
    assert.match(icon, /<image href="\.\/flag-capture\/assets\/paint\/commands\.webp" width="6" height="7"/);
    const [, x, y] = icon.match(/viewBox="([0-5]) ([0-6]) 1 1"/);
    cells.add(x + ',' + y);
  }
  assert.equal(cells.size, commands.length);
  assert.equal(abilityIcon('unknown'), abilityIcon('guard'));
});

test('painted atlas is a 6 by 7 grid of 160px tiles', () => {
  const data = readFileSync(new URL('./assets/paint/commands.webp', import.meta.url));
  assert.equal(data.toString('ascii', 8, 16), 'WEBPVP8 ');
  assert.equal(data.readUInt16LE(26) & 0x3fff, 960);
  assert.equal(data.readUInt16LE(28) & 0x3fff, 1120);
});
