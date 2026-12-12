// The layout workflow checks out only the lobby, its parent and one game.
// Serve the same tracked modules in sparse and complete checkouts. Resolve
// the fixed list once, never a path supplied by an HTTP request.
import {execFileSync} from 'node:child_process';
import {existsSync,readFileSync} from 'node:fs';
import path from 'node:path';

export function lobbyDependencies(root){
  const scripts=new Map();
  for(const file of ['game/trash-tactics/rank-tiers.mjs','shared/managed-servers.js']){
    const local=path.join(root,file);
    const source=existsSync(local)?readFileSync(local):execFileSync('git',['show','HEAD:'+file],{cwd:root});
    scripts.set('/'+file,source);
  }
  return scripts;
}
