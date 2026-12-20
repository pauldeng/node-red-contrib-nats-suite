'use strict';
// Every shipped example (examples/*.json) imports, connects and redeploys with
// no [error] log line. Replaces the import/redeploy checks of the old
// promotion.test.js (T5d). The 1.0.1 payloads of each example are asserted by
// the per-node files and contracts.test.js; the nats.js 3.4.0 characterization
// cases moved to the per-node files (see the maps there).
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const packageDir = path.resolve(__dirname, '../..');
const examplesDir = path.join(packageDir, 'examples');

describe('shipped examples', () => {
  let nats, red;

  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir });
  });
  after(async () => {
    try {
      await red?.stop();
    } finally {
      await nats?.stop();
    }
  });

  for (const file of fs
    .readdirSync(examplesDir)
    .filter(f => /\.json$/.test(f))) {
    test(`${file}: every node turns green; redeploys in place without errors`, async () => {
      const flow = JSON.parse(
        fs.readFileSync(path.join(examplesDir, file), 'utf8')
      ).map(n =>
        n.type === 'nats-suite-server' ? { ...n, server: nats.url } : n
      );
      const nodes = flow.filter(n => /^nats-suite-/.test(n.type) && n.z);
      const after = red.lines.length;
      try {
        // Cold start, then two redeploys of the running flow with no empty
        // deploy between. A changed server timeout restarts every dependent node.
        for (let cycle = 0; cycle < 3; cycle++) {
          const next = flow.map(n =>
            n.type === 'nats-suite-server'
              ? { ...n, timeout: 10000 + cycle }
              : n
          );
          const up = nodes.map(n =>
            red.waitForStatus(
              n.id,
              s => s.fill === 'green' || s.text === 'ready'
            )
          );
          await Promise.all([...up, red.deploy(next)]);
        }
      } finally {
        await red.deploy([]);
      }
      assert.deepEqual(
        red.lines.slice(after).filter(l => /Waiting for missing types/.test(l)),
        []
      );
      assert.deepEqual(
        red.lines
          .slice(after)
          .filter(l => /\[error\]/.test(l))
          // 02: the consumer starts before the publisher created EVENTS.
          .filter(l => !/Stream not found: EVENTS/.test(l)),
        []
      );
    });
  }
});
