const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(__dirname+'/../triple-frontier.html','utf8').match(/<script>([\s\S]+?)<\/script>/)[1];
const jay = 'https://jayjohnson1372-dot.github.io/Triple-Frontier/';
const old = 'https://sean-pereksta.github.io/Truth/games/triple-frontier/';
const release = {game:'triple-frontier',multiplayer:2};
async function launch(search, manifest, storage=new Map()) {
  let destination;
  await vm.runInNewContext(source, {
    URLSearchParams, AbortController, setTimeout, clearTimeout,
    location:{search,replace:url=>{destination=url}},
    localStorage:{getItem:k=>storage.get(k),setItem:(k,v)=>storage.set(k,v)},
    fetch:async url=>{
      assert.equal(url,jay+'triple-frontier.json');
      if (manifest===null) throw new Error('not deployed');
      return {ok:!!manifest,json:async()=>manifest};
    }
  });
  return destination;
}
test('solo and ranked use Jay’s validated release, never an arbitrary redirect', async()=>{
  for (const mode of ['','?online=1','?solo=1']) {
    assert.equal(await launch(mode,release),jay+mode);
    assert.equal(await launch(mode,null),old+mode);
    assert.equal(await launch(mode,{}),old+mode);
  }
  assert.equal(await launch('?online=1&next=https://example.org',release),jay+'?online=1');
});
test('the first Pages release switches future launches without splitting profiles on timeout',async()=>{
  const storage=new Map();
  assert.equal(await launch('?solo=1',null,storage),old+'?solo=1');
  assert.equal(await launch('?solo=1',release,storage),jay+'?solo=1');
  assert.equal(await launch('?online=1',null,storage),jay+'?online=1');
});
