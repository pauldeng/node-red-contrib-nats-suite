'use strict';
// The 1.0.1 example flows that no per-node file replays: 02 (stream-publisher
// and stream-consumer in one flow) and 05 (service). The other three legacy
// rows moved to publish.test.js (01), kv.test.js (03) and object.test.js (04);
// settlement, destination subjects and R21 moved to the per-node files (T5d).
// Also the shipped example 06 (server pool), which has no 1.0.1 version.
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const packageDir = path.resolve(__dirname, '../..');

describe('example flows 02 and 05 (1.0.1, D4) and 06', () => {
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

  {
    // Frozen copies of the 1.0.1 examples (test/fixtures/legacy). Each row is
    // [inject id, debug node id, check of the stable payload fields]. The
    // expected values come from the 1.0.1 baseline run (T0, examples.md).
    const eq = expected => p => assert.deepEqual(p, expected);
    const first = fields => p => {
      assert.ok(Array.isArray(p) && p.length > 0, 'a non-empty array');
      assert.deepEqual(
        Object.fromEntries(Object.keys(fields).map(k => [k, p[0][k]])),
        fields
      );
    };
    const legacy = {
      '02-jetstream.json': {
        // C11: green alone comes before the stream exists; wait for its creation.
        green: ['stream-publisher'],
        ready: { 'stream-publisher': /stream created/ },
        steps: [
          // Known 1.0.1 failure, fixed in the example by T7: error 10058.
          [
            'inject-create-stream',
            'debug-stream-result',
            p => assert.ok(Number(p) > 0, 'the inject timestamp passes on'),
            /stream name already in use/,
          ],
          [
            'inject-publish-stream',
            'debug-stream-result',
            eq({ sensor: 'temp-01', value: 23.5 }),
          ],
          [
            'inject-create-consumer',
            'debug-consumer-result',
            eq({
              operation: 'create',
              consumer: 'event-processor',
              success: true,
            }),
          ],
          [
            'inject-consume',
            'debug-consumer-result',
            eq({ sensor: 'temp-01', value: 23.5 }),
          ],
        ],
      },
      '05-service.json': {
        green: ['service-echo', 'service-health'],
        steps: [
          [
            'inject-discover',
            'debug-discover',
            first({
              name: 'echo-service',
              version: '1.0.0',
              type: 'io.nats.micro.v1.info_response',
            }),
          ],
          [
            'inject-stats',
            'debug-stats',
            first({
              name: 'echo-service',
              type: 'io.nats.micro.v1.stats_response',
            }),
          ],
          [
            'inject-ping',
            'debug-ping',
            first({
              name: 'echo-service',
              type: 'io.nats.micro.v1.ping_response',
            }),
          ],
          [
            'inject-health',
            'debug-health',
            p => assert.equal(p.status, 'healthy'),
          ],
          [
            'inject-nats-stats',
            'debug-nats-stats',
            p => assert.equal(p.type, 'all'),
          ],
        ],
      },
    };
    for (const [file, { green: ids, steps, ready = {} }] of Object.entries(
      legacy
    )) {
      test(`${file}: starts, runs its injects, and matches the 1.0.1 results`, async () => {
        const flow = JSON.parse(
          fs.readFileSync(
            path.join(packageDir, 'test/fixtures/legacy', file),
            'utf8'
          )
        ).map(n =>
          n.type === 'nats-suite-server' ? { ...n, server: nats.url } : n
        );
        const after = red.lines.length;
        const up = ids.map(id =>
          red.waitForStatus(
            id,
            s => s.fill === 'green' && (ready[id]?.test(s.text) ?? true)
          )
        );
        await Promise.all([...up, red.deploy(flow)]);
        assert.deepEqual(
          red.lines
            .slice(after)
            .filter(l => /\[error\]/.test(l))
            // 02: the consumer starts before the publisher created EVENTS.
            .filter(l => !/Stream not found: EVENTS/.test(l)),
          []
        );
        for (const [injectId, debugId, check, log] of steps) {
          const [out] = await Promise.all([
            red.waitForDebug(d => d.id === debugId),
            log && red.waitForLog(log, { after: red.lines.length }),
            red.inject(injectId),
          ]);
          check(out.msg);
        }
      });
    }
  }

  test('06-server-pool.json: get returns the connected server, set replaces the pool', async () => {
    // Both the config node and the set inject name the server.
    const address = `127.0.0.1:${nats.port}`;
    const flow = JSON.parse(
      fs
        .readFileSync(
          path.join(packageDir, 'examples/06-server-pool.json'),
          'utf8'
        )
        .replaceAll('localhost:4222', address)
    );
    const up = ['pool-get', 'pool-set'].map(id =>
      red.waitForStatus(id, s => s.fill === 'green')
    );
    await Promise.all([...up, red.deploy(flow)]);
    for (const [injectId, debugId] of [
      ['inject-get-servers', 'debug-get-servers'],
      ['inject-set-servers', 'debug-set-servers'],
    ]) {
      const [out] = await Promise.all([
        red.waitForDebug(d => d.id === debugId),
        red.inject(injectId),
      ]);
      assert.deepEqual(out.msg, [address]);
    }
  });
});
