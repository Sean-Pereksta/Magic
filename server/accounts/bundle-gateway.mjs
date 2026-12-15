// Build a source-only service directory. Never deploy the root checkout,
// operator credentials, profile exports or emulator output.
import {copyFile, mkdir, mkdtemp, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {dirname, join} from 'node:path';

const files = [
  'game/trash-tactics/rank-tiers.mjs',
  'game/trash-tactics/rankings.mjs',
  'lobby/rating-modes.mjs',
  'server/accounts/gateway.mjs',
  'server/accounts/community.mjs',
  'server/accounts/settle.mjs'
];
const root = new URL('../../', import.meta.url);
const out = await mkdtemp(join(tmpdir(), 'catnmice-community-'));
for (const file of files) {
  const dest = join(out, file);
  await mkdir(dirname(dest), {recursive: true});
  await copyFile(new URL(file, root), dest);
}
await writeFile(join(out, 'package.json'), JSON.stringify({
  name: 'catnmice-community',
  version: '1.0.0',
  private: true,
  type: 'module',
  engines: {node: '>=22'},
  scripts: {start: 'node server/accounts/gateway.mjs'},
  dependencies: {'firebase-admin': '13.10.0'}
},null,2) + '\n');
console.log(out);
