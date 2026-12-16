import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {runInNewContext} from 'node:vm';

test('only the activated preview gets a player, with its own provider and label', () => {
  const players = [];
  const buttons = ['', 'DgLLuyWBcQE'].map(post => ({
    dataset: {post},
    getAttribute: () => post || 'Nice',
    addEventListener(event, callback) { this[event] = callback; },
    replaceWith(player) { this.player = player; },
  }));
  const document = {
    querySelectorAll: () => buttons,
    createElement(tag) {
      assert.equal(tag, 'iframe');
      const player = {focus() {}};
      players.push(player);
      return player;
    },
  };
  const script = new URL('../static/js/gps-3d-organizer-videos.js', import.meta.url);
  runInNewContext(readFileSync(script, 'utf8'), {document});
  assert.equal(players.length, 0);
  buttons[1].click();
  assert.equal(players.length, 1);
  assert.equal(buttons[1].player.src, 'https://www.instagram.com/p/DgLLuyWBcQE/embed/');
  assert.equal(buttons[0].player, undefined);
  buttons[0].click();
  assert.equal(buttons[0].player.title, 'Nice');
  assert.equal(new URL(buttons[0].player.src).origin, 'https://www.youtube-nocookie.com');
});
