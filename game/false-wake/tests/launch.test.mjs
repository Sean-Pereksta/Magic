import { test } from 'node:test';
import assert from 'node:assert/strict';
import { launchOptions } from '../loader.mjs';

test('Local co-op goes directly to the split-screen contract briefing', () => {
  assert.deepEqual(launchOptions('?practice=coop'), {
    online: false, roomId: null, practice: 'coop', scenario: ['--', '--coop']
  });
});

test('Bounty opens the three-ship lineup unless a room owns the launch', () => {
  assert.deepEqual(launchOptions('?practice=bounty').scenario, ['--','--bounty']);
  assert.deepEqual(launchOptions('?practice=bounty&gameId=room-37').scenario, []);
});

test('Hunt and Destroy launches either seat or either local display layout, never overrides a room', () => {
  for(const practice of ['hunt','destroy','hunt-split','hunt-windows','coop-windows']){
    assert.deepEqual(launchOptions('?practice='+practice).scenario,['--','--'+practice]);
    assert.deepEqual(launchOptions('?gameId=case&practice='+practice).scenario,[]);
  }
});

test('An online room always overrides the local briefing', () => {
  for (const id of ['room-42', '']) {
    assert.deepEqual(launchOptions('?practice=coop&gameId=' + id), {
      online: true, roomId: id, practice: '', scenario: []
    });
  }
});

test('Only supported local starts reach the game as launch arguments', () => {
  for (const name of ['repairs','slingshot','asteroid','arcadia','plasma','signal'])
    assert.deepEqual(launchOptions('?practice=' + name).scenario, ['--', '--' + name]);
  for (const search of ['', '?practice=--demo', '?practice=coop%20--test', '?practice=guided'])
    assert.deepEqual(launchOptions(search).scenario, []);
});
