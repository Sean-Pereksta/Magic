const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const asset = ext => fs.readFileSync(path.join(__dirname, '../assets/trailers/apes-together-strong.' + ext));

// Run with the full lobby checkout. The shared card tests also run in game-only
// workflows which only fetch the lobby registry and its renderer.
test('the Apes lobby ships a one-minute, fast-start H.264 and AAC trailer', () => {
  const media = asset('mp4');
  assert.equal(media.toString('ascii',4,8),'ftyp');
  assert.ok(media.indexOf('moov')>0 && media.indexOf('moov')<media.indexOf('mdat'));
  assert.ok(media.includes('avc1') && media.includes('mp4a'));
  const header = media.indexOf('mvhd');
  assert.ok(header>0);
  const wide = media[header+4] === 1;
  const rate = media.readUInt32BE(header+(wide ? 24 : 16));
  const ticks = wide ? Number(media.readBigUInt64BE(header+28)) : media.readUInt32BE(header+20);
  assert.ok(Math.abs(ticks/rate-60) < 0.05);
});

test('the Apes lobby ships its poster and timed English captions', () => {
  const poster = asset('webp');
  assert.equal(poster.toString('ascii',0,4),'RIFF');
  assert.equal(poster.toString('ascii',8,12),'WEBP');
  const captions = asset('vtt').toString('utf8');
  assert.match(captions,/^WEBVTT/);
  assert.match(captions,/00:00:00\.000 --> /);
  assert.match(captions,/ --> 00:00:59\./);
});
