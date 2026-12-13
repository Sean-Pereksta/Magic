// Runs against the two-game fixture in browser-smoke.mjs.
import assert from 'node:assert/strict';

export async function verifyPlayers(page){
 const root=page.locator('#gamePlayerStats');
 const choose=(label,value)=>root.locator('[aria-label="'+label+'"]').selectOption(value);
 const row=id=>root.locator('.playerRow').filter({has:page.locator('[data-player-id="'+id+'"]')});
 const open=()=>page.locator('#mainNav [data-go="players"]').click();
 const groups=()=>page.evaluate(()=>JSON.parse(localStorage.getItem('nfl-dial:player-groups')));
 await open();
 await page.locator('[data-players="players"]').click();
 await choose('Player layout','cards');
 await choose('Fantasy scoring','ppr');
 await row('p2').waitFor();
 await row('gibbs').locator('.followPlayer').click();
 await root.getByRole('button',{name:'+ Group',exact:true}).click();
 await root.locator('[aria-label="Group name"]').fill('Sunday starters');
 await root.getByRole('button',{name:'Create',exact:true}).click();
 await row('brown').locator('.followPlayer').click();
 await row('brown').locator('.voicePlayer').click();
 await row('p2').locator('.followPlayer').click();
 await page.locator('[data-players="fantasy"]').click();
 assert.equal(await root.locator('.playerRow').count(),2);
 assert.deepEqual((await groups()).individual,['brown']);
 await choose('Fantasy scoring','half');
 assert.equal(await root.locator('.playerSum strong').textContent(),'15.50');
 await root.locator('.groupMatch summary').click();
 await choose('Opponent group','watch');
 assert.deepEqual(await root.locator('.matchScore strong').allTextContents(),['15.50','14.50']);
 await choose('Fantasy scoring','custom');
 const receptions=root.locator('.scoreWeights [aria-label="Receptions"]');
 await receptions.fill('2');
 await receptions.press('Tab');
 assert.equal(await root.locator('.playerSum strong').textContent(),'23.00');
 await root.locator('.scoreRules summary').click();
 await choose('Player layout','table');
 await root.locator('.playerTable th button').first().click();
 assert.equal(await root.locator('.playerTable tbody tr').count(),2);
 for(const width of [320,390,768,1280]){
  await page.setViewportSize({width,height:844});
  for(const layout of ['cards','table','compact']){
   await choose('Player layout',layout);
   assert.ok(await root.evaluate(n=>n.scrollWidth<=n.clientWidth),layout+' player view overflows at '+width+'px');
  }
 }
 await page.reload();
 await open();
 await page.locator('[data-players="selected"]').click();
 await row('brown').waitFor();
 assert.equal(await root.locator('[aria-label="Player layout"]').inputValue(),'compact');
 assert.equal(await root.locator('[aria-label="Fantasy scoring"]').inputValue(),'custom');
 assert.equal(await root.locator('.playerSum strong').textContent(),'23.00');
 assert.equal(await row('brown').locator('.voicePlayer').getAttribute('aria-pressed'),'true');
 assert.equal(await root.locator('.groupMatch select').inputValue(),'watch');
}
