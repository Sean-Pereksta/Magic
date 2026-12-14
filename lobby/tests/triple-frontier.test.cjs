const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(__dirname+'/../triple-frontier.html','utf8').match(/<script>([\s\S]+?)<\/script>/)[1];
const jay = 'https://jayjohnson1372-dot.github.io/Triple-Frontier/';
function launch(search) {
  let destination;
  vm.runInNewContext(source, {
    URLSearchParams,
    location:{search,replace:url=>{destination=url}}
  });
  return destination;
}
test('solo and ranked launch Jay’s Pages release without a cross-origin probe or arbitrary redirect',()=>{
  for (const mode of ['','?online=1','?solo=1']) assert.equal(launch(mode),jay+mode);
  assert.equal(launch('?online=1&next=https://example.org'),jay+'?online=1');
  assert.equal(launch('?next=https://example.org'),jay);
});
