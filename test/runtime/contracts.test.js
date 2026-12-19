'use strict';
// T3b contracts through the real nodes in a real Node-RED child: JetStream
// settlement (D19), destination subjects (D20), a missing server config (R21),
// and the 1.0.1 example flows (D4). Plain data only; every waiter is registered
// before its action.
const { setTimeout: sleep } = require('node:timers/promises');
const { describe, test, before, after, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { connect } = require('@nats-io/transport-node');
const { jetstream, jetstreamManager } = require('@nats-io/jetstream');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const uid = () => randomBytes(4).toString('hex');
const packageDir = path.resolve(__dirname, '../..');

describe('T3b delivery, subject, and legacy-flow contracts', () => {
  let nats, red, nc, jsm, js;

  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir });
    nc = await connect({ servers: nats.url });
    jsm = await jetstreamManager(nc);
    js = jetstream(nc);
  });
  after(async () => {
    try {
      await nc?.close();
    } finally {
      try {
        await red?.stop();
      } finally {
        await nats?.stop();
      }
    }
  });
  afterEach(() => red.deploy([]));

  const server = {
    id: 'srv',
    type: 'nats-suite-server',
    authMethod: 'none',
    enableTLS: false,
    tlsRejectUnauthorized: true,
    reconnectTimeWait: 1000,
    timeout: 10000,
    pingInterval: 30000,
    maxPingOut: 3,
    debug: false,
  };
  const baseFlow = () => [
    { id: 'tab', type: 'tab', label: 'contracts' },
    { ...server, server: nats.url },
    {
      id: 'dbg',
      type: 'debug',
      z: 'tab',
      active: true,
      tosidebar: true,
      complete: 'true',
      wires: [],
    },
    {
      id: 'n-catch',
      type: 'catch',
      z: 'tab',
      scope: null,
      uncaught: false,
      wires: [['dbgc']],
    },
    {
      id: 'dbgc',
      type: 'debug',
      z: 'tab',
      active: true,
      tosidebar: true,
      complete: 'true',
      wires: [],
    },
    {
      id: 'dbgd',
      type: 'debug',
      z: 'tab',
      active: true,
      tosidebar: true,
      complete: 'true',
      wires: [],
    },
    {
      id: 'n-complete',
      type: 'complete',
      z: 'tab',
      scope: ['n-cons'],
      uncaught: false,
      wires: [['dbgd']],
    },
  ];
  const wire = to => [to.map(t => (t === 'dbg' ? t : `n-${t}`))];
  const inject = (id, to, props) => ({
    id: `i-${id}`,
    type: 'inject',
    z: 'tab',
    props: props.map(([p, v, vt]) => ({ p, v, vt })),
    once: false,
    wires: wire([].concat(to)),
  });
  const node = (id, type, config, to = ['dbg']) => ({
    id: `n-${id}`,
    type,
    z: 'tab',
    server: 'srv',
    debug: false,
    ...config,
    wires: wire(to),
  });
  const fn = (id, func, to = ['dbg']) => ({
    id: `n-${id}`,
    type: 'function',
    z: 'tab',
    func,
    outputs: 1,
    wires: wire(to),
  });
  const deploy = (flow, waits = []) =>
    Promise.all([...waits, red.deploy([...baseFlow(), ...flow])]);
  const green = id => red.waitForStatus(`n-${id}`, s => s.fill === 'green');
  // Inject and return the first msg on a debug node matching the predicate:
  // 'dbg' = node output, 'dbgc' = Catch, 'dbgd' = Complete.
  const fireOn = async (dbg, id, pred) =>
    (
      await Promise.all([
        red.waitForDebug(d => d.id === dbg && pred(d.msg)),
        red.inject(`i-${id}`),
      ])
    )[0].msg;
  const fire = (id, pred) => fireOn('dbg', id, pred);
  const caught = (id, pred) => fireOn('dbgc', id, pred);
  // Bounded read of a broker subscription; always unsubscribes.
  const collect = async (sub, count, ms = 10_000) => {
    const seen = [];
    const ac = new AbortController();
    try {
      await Promise.race([
        (async () => {
          for await (const m of sub) {
            seen.push(m);
            if (seen.length >= count) break;
          }
        })(),
        (async () => {
          await sleep(ms, undefined, { signal: ac.signal });
          throw new Error(`timed out; seen ${seen.map(m => m.subject)}`);
        })(),
      ]);
    } finally {
      ac.abort();
      sub.unsubscribe();
    }
    return seen;
  };
  // True when the waiter ran into its own deadline; any other failure rethrows.
  const timedOut = async promise => {
    try {
      await promise;
      return false;
    } catch (err) {
      assert.match(err.message, /^timed out waiting for/);
      return true;
    }
  };
  // Retry `fn` until it stops throwing, bounded by a deadline.
  const until = async (fn, ms = 15_000) => {
    const end = Date.now() + ms;
    for (;;) {
      try {
        return await fn();
      } catch (err) {
        if (Date.now() > end) throw err;
        await sleep(100); // allow-timer: retry pacing until the deadline, no broker event for an ack floor
      }
    }
  };
  const ackState = async (stream, name) => {
    const { ack_floor, num_ack_pending } = await jsm.consumers.info(
      stream,
      name
    );
    return {
      floor: ack_floor.consumer_seq,
      pending: num_ack_pending,
    };
  };

  describe('settlement (D19)', () => {
    // A consumer node whose messages are held in global context, and a
    // function node that settles a held message on demand. A throw in the
    // settle node reaches Catch with the settle msg (call, idx).
    const setup = async (opts = {}) => {
      // `ackPolicy: undefined` in opts omits the property, like a 1.0.1 flow.
      const cfg = { ackPolicy: 'explicit', ...opts };
      const id = uid();
      const stream = `S${id}`;
      const key = `held${id}`;
      await jsm.streams.add({ name: stream, subjects: [`cs.${id}.>`] });
      const consumerFlow = [
        node(
          'cons',
          'nats-suite-stream-consumer',
          {
            streamName: stream,
            consumerName: `c${id}`,
            ackWait: '30s',
            maxDeliver: 5,
            deliverPolicy: 'all',
            batchSize: 3,
            maxWait: 1000,
            dataformat: 'auto',
            ...cfg,
          },
          ['hold']
        ),
        fn(
          'hold',
          `const h = global.get('${key}') || [];
h.push(msg);
global.set('${key}', h);
return { payload: msg.payload, held: h.length - 1, redelivered: msg.redelivered, rc: msg.redelivery_count };`
        ),
        fn(
          'settle',
          `const m = global.get('${key}')[msg.idx];
m[msg.call](msg.arg);
return { payload: 'settled', call: msg.call, idx: msg.idx };`
        ),
        inject('go', 'cons', [['payload', 'go', 'str']]),
        inject('go2', 'cons', [
          ['payload', 'go2', 'str'],
          ['options', '{"expires":5000}', 'json'],
        ]),
        inject('go3', 'cons', [
          ['payload', 'go3', 'str'],
          ['options', '{"expires":2500}', 'json'],
        ]),
      ];
      const publish = async (...payloads) => {
        for (const p of payloads) await js.publish(`cs.${id}.x`, p);
      };
      const run = async (calls, waits = []) => {
        const settleInjects = calls.map(([call, idx]) =>
          inject(`${call}-${idx}`, 'settle', [
            ['call', call, 'str'],
            ['idx', String(idx), 'num'],
          ])
        );
        await deploy(
          [...consumerFlow, ...settleInjects],
          [green('cons'), ...waits]
        );
      };
      // Settle a held message; resolves with the Catch msg or the settle result.
      const settle = (call, idx, failing = false) =>
        (failing ? caught : fire)(
          `${call}-${idx}`,
          m => m?.call === call && m.idx === idx
        );
      return {
        id,
        stream,
        name: `c${id}`,
        publish,
        run,
        settle,
        key,
        consumerFlow,
      };
    };
    // A pull that must finish without a delivery and without an error: wait
    // for its Complete, and look at everything seen before it.
    const pullsNothing = async () => {
      const seen = [];
      const completed = red.waitForDebug(d => d.id === 'dbgd');
      // allow-timer: records until its own deadline; the pull ends first.
      const watch = red.waitForDebug(d => {
        seen.push(d);
        return false;
      }, 6000);
      await Promise.all([completed, red.inject('i-go3')]);
      assert.deepEqual(
        seen.filter(d => d.msg?.held !== undefined || d.id === 'dbgc'),
        []
      );
      assert.ok(await timedOut(watch));
    };
    const held = (payload, pred = () => true) =>
      red.waitForDebug(
        d =>
          d.msg?.payload === payload && d.msg.held !== undefined && pred(d.msg)
      );

    test('out-of-order settlement across branches, and a double settlement reaches Catch', async () => {
      const t = await setup();
      await t.publish('m0', 'm1', 'm2');
      await t.run([
        ['inProgress', 1],
        ['ack', 2],
        ['ack', 0],
        ['term', 1],
        ['nak', 0],
      ]);
      const holds = ['m0', 'm1', 'm2'].map(p => held(p));
      await Promise.all([red.inject('i-go'), ...holds]);
      assert.deepEqual(
        (await Promise.all(holds)).map(d => d.msg.held),
        [0, 1, 2]
      );
      // inProgress can repeat; terminal calls arrive out of order.
      assert.equal((await t.settle('inProgress', 1)).payload, 'settled');
      assert.equal((await t.settle('inProgress', 1)).payload, 'settled');
      assert.equal((await t.settle('ack', 2)).payload, 'settled');
      assert.equal((await t.settle('ack', 0)).payload, 'settled');
      assert.equal((await t.settle('term', 1)).payload, 'settled');
      await until(async () =>
        assert.deepEqual(await ackState(t.stream, t.name), {
          floor: 3,
          pending: 0,
        })
      );
      // A second terminal call: a stable code reaches Catch with the msg kept.
      const failed = await t.settle('nak', 0, true);
      assert.deepEqual(
        [failed.error.code, failed.call, failed.idx],
        ['ALREADY_SETTLED', 'nak', 0]
      );
    });

    test('a settlement after a redeploy fails with CONSUMER_CLOSED', async () => {
      const t = await setup();
      await t.publish('m0');
      const calls = [['ack', 0]];
      await t.run(calls);
      const first = held('m0');
      await Promise.all([red.inject('i-go'), first]);
      // Same flow again: the old node closed, the held message belongs to it.
      await t.run(calls);
      const failed = await t.settle('ack', 0, true);
      assert.deepEqual(
        [failed.error.code, failed.call, failed.idx],
        ['CONSUMER_CLOSED', 'ack', 0]
      );
    });

    test('redelivery after AckWait on a later fetch; redelivery_count counts deliveries', async () => {
      const t = await setup({ ackWait: '1s', maxDeliver: 2, batchSize: 1 });
      await t.publish('r0');
      await t.run([['ack', 0]]);
      const first = held('r0', m => m.held === 0);
      await Promise.all([red.inject('i-go'), first]);
      const firstMsg = (await first).msg;
      assert.deepEqual(
        [firstMsg.redelivered, firstMsg.rc],
        [false, 0],
        'first delivery'
      );
      // Nothing settled it. The server redelivers to a later, explicit fetch.
      const second = held('r0', m => m.held === 1);
      await Promise.all([red.inject('i-go2'), second]);
      const secondMsg = (await second).msg;
      assert.deepEqual(
        [secondMsg.redelivered, secondMsg.rc],
        [true, 1],
        'second delivery'
      );
      // Recorded: an ack from the first delivery after the redelivery. The node
      // has no state for it (separate message object); the server counts it.
      assert.equal((await t.settle('ack', 0)).payload, 'settled');
      await until(async () =>
        assert.deepEqual(await ackState(t.stream, t.name), {
          floor: 2,
          pending: 0,
        })
      );
    });

    test('redelivery stops at maxDeliver', async () => {
      const t = await setup({ ackWait: '1s', maxDeliver: 2, batchSize: 1 });
      await t.publish('r0');
      await t.run([]);
      await Promise.all([red.inject('i-go'), held('r0', m => m.held === 0)]);
      await Promise.all([red.inject('i-go2'), held('r0', m => m.held === 1)]);
      await pullsNothing();
      assert.equal(
        (await jsm.consumers.info(t.stream, t.name)).delivered.consumer_seq,
        2
      );
    });

    test('auto mode: no redelivery after the server confirmed the ack', async () => {
      const t = await setup({
        ackPolicy: 'all',
        ackWait: '1s',
        batchSize: 2,
      });
      await t.publish('a0', 'a1');
      await t.run([]);
      const holds = ['a0', 'a1'].map(p => held(p));
      await Promise.all([red.inject('i-go'), ...holds]);
      await until(async () =>
        assert.deepEqual(await ackState(t.stream, t.name), {
          floor: 2,
          pending: 0,
        })
      );
      // The pull outlasts the 1 s AckWait, so a missing ack would show here.
      await pullsNothing();
      assert.equal(
        (await jsm.consumers.info(t.stream, t.name)).delivered.consumer_seq,
        2
      );
    });

    test('a durable consumer with another ack policy is rejected', async () => {
      const t = await setup();
      await jsm.consumers.add(t.stream, {
        durable_name: t.name,
        ack_policy: 'all',
      });
      const rejected = red.waitForStatus(
        'n-cons',
        s => s.fill === 'red' && s.text === 'ack policy mismatch'
      );
      await t.run([], [rejected]);
      // Every status after the first rejection keeps the mismatch text.
      const statuses = [];
      const watch = red.waitForStatus(
        'n-cons',
        s => {
          statuses.push(s.text);
          return false;
        },
        3000 // allow-timer: records until its own deadline
      );
      const failed = await caught('go', m => m?.error?.code !== undefined);
      assert.equal(failed.error.code, 'ACK_POLICY_MISMATCH');
      assert.ok(await timedOut(watch));
      assert.deepEqual([...new Set(statuses)], ['ack policy mismatch']);
    });

    test('an unset Ack Policy means explicit: manual settlement reaches the broker', async () => {
      const t = await setup({ ackPolicy: undefined });
      await t.publish('u0');
      await t.run([['ack', 0]]);
      await Promise.all([red.inject('i-go'), held('u0')]);
      assert.equal((await t.settle('ack', 0)).payload, 'settled');
      await until(async () =>
        assert.deepEqual(await ackState(t.stream, t.name), {
          floor: 1,
          pending: 0,
        })
      );
      assert.equal(
        (await jsm.consumers.info(t.stream, t.name)).config.ack_policy,
        'explicit'
      );
    });
  });

  describe('destination subjects (D20)', () => {
    const forms = {
      empty: '',
      'whitespace only': ' ',
      'inner space': 'a b',
      tab: 'a\tb',
      newline: 'a\nb',
      star: 'a.*',
      'full wildcard': 'a.>',
      'leading dot': '.a',
      'trailing dot': 'a.',
      'empty token': 'a..b',
    };
    const names = Object.keys(forms);
    const INVALID = 'INVALID_SUBJECT';

    test('publish, request, and request-many reject each invalid form; reply and config are validated', async () => {
      const id = uid();
      const sub = nc.subscribe(`ok.${id}`, { max: 1 });
      const pubNode = (name, mode, extra = {}) =>
        node(name, 'nats-suite-publish', {
          mode,
          dataformat: 'string',
          datapointid: '',
          enableTopicOverride: true,
          ...extra,
        });
      const flow = [
        pubNode('pub', 'publish'),
        pubNode('req', 'request', { requestTimeout: 1000 }),
        pubNode('many', 'requestMany', { requestManyMaxWait: 1000 }),
        pubNode('rep', 'reply'),
        pubNode('cfg', 'publish', {
          datapointid: 'a..b',
          enableTopicOverride: false,
        }),
        inject('ok', 'pub', [
          ['payload', 'fine', 'str'],
          ['topic', `ok.${id}`, 'str'],
        ]),
        inject('cfg', 'cfg', [['payload', 'cfg', 'str']]),
        // reply mode: nothing set, or an empty / invalid msg._reply
        inject('rep', 'rep', [['payload', 'rep', 'str']]),
        inject('rep-bad', 'rep', [
          ['payload', 'rep-bad', 'str'],
          ['_reply', 'a..b', 'str'],
        ]),
      ];
      names.forEach((name, i) => {
        for (const n of ['pub', 'req', 'many']) {
          flow.push(
            inject(`${n}-${i}`, n, [
              ['payload', `${n}-${i}`, 'str'],
              ['topic', forms[name], 'str'],
            ])
          );
        }
      });
      await deploy(flow, ['pub', 'req', 'many', 'rep', 'cfg'].map(green));
      // Catch and output are counted independently: Catch for every
      // operation, an output msg with the error for request modes only.
      const expectInvalid = async (tag, id, withOutput) => {
        const [c, out] = await Promise.all([
          red.waitForDebug(d => d.id === 'dbgc' && d.msg?.payload === tag),
          withOutput
            ? red.waitForDebug(d => d.id === 'dbg' && d.msg?.payload === tag)
            : undefined,
          red.inject(`i-${id}`),
        ]);
        assert.deepEqual(
          [c.msg.error.code, c.msg.error.source.id],
          [INVALID, `n-${tag.split('-')[0]}`],
          tag
        );
        if (withOutput) assert.equal(out.msg.error.code, INVALID, tag);
      };
      for (const i of names.keys()) {
        for (const n of ['pub', 'req', 'many']) {
          await expectInvalid(`${n}-${i}`, `${n}-${i}`, n !== 'pub');
        }
      }
      await expectInvalid('rep', 'rep', false);
      await expectInvalid('rep-bad', 'rep-bad', false);
      await expectInvalid('cfg', 'cfg', false);
      // Nothing invalid was sent; a valid subject still is.
      const [seen] = await Promise.all([collect(sub, 1), red.inject('i-ok')]);
      assert.equal(seen[0].string(), 'fine');
    });

    test('publish reply mode: msg._reply wins over msg._unsreply', async () => {
      const id = uid();
      const flow = [
        node('rep', 'nats-suite-publish', {
          mode: 'reply',
          dataformat: 'string',
        }),
        inject('both', 'rep', [
          ['payload', 'p-both', 'str'],
          ['_reply', `rp.${id}.reply`, 'str'],
          ['_unsreply', `rp.${id}.uns`, 'str'],
        ]),
        inject('uns', 'rep', [
          ['payload', 'p-uns', 'str'],
          ['_unsreply', `rp.${id}.uns`, 'str'],
        ]),
      ];
      await deploy(flow, [green('rep')]);
      const sub = nc.subscribe(`rp.${id}.>`, { max: 2 });
      await nc.flush();
      const got = collect(sub, 2);
      await red.inject('i-both');
      await red.inject('i-uns');
      assert.deepEqual(
        Object.fromEntries((await got).map(m => [m.string(), m.subject])),
        { 'p-both': `rp.${id}.reply`, 'p-uns': `rp.${id}.uns` }
      );
    });

    test('stream-publisher: single publish and each batch item are validated before any send', async () => {
      const id = uid();
      const stream = `S${id}`;
      await jsm.streams.add({ name: stream, subjects: [`sv.${id}.>`] });
      const pub = (name, defaultSubject) =>
        node(name, 'nats-suite-stream-publisher', {
          streamName: stream,
          subjectPattern: `sv.${id}.>`,
          defaultSubject,
          operation: 'publish',
        });
      const flow = [
        pub('good', `sv.${id}.ok`),
        pub('baddef', 'sv..x'),
        pub('nodef', ''),
        inject('baddef', 'baddef', [['payload', 'p-baddef', 'str']]),
        inject('nodef', 'nodef', [['payload', 'p-nodef', 'str']]),
        inject('ok', 'good', [['payload', 'p-ok', 'str']]),
        // an item without any subject
        fn(
          'bmissing',
          `msg.operation = 'batch-publish';
msg.batch = [{ subject: 'sv.${id}.a' }, {}, { subject: 'sv.${id}.c' }];
return msg;`,
          ['good']
        ),
        inject('bmissing', 'bmissing', [['payload', 'bmissing', 'str']]),
      ];
      names.forEach((name, i) => {
        // a msg.subject of '' falls back to the valid default: not a failure
        if (forms[name] !== '') {
          flow.push(
            inject(`s${i}`, 'good', [
              ['payload', `s${i}`, 'str'],
              ['subject', forms[name], 'str'],
            ])
          );
        }
        flow.push(
          // first and last item are valid: only the middle item is invalid
          fn(
            `b${i}`,
            `msg.operation = 'batch-publish';
msg.batch = [
  { subject: 'sv.${id}.a', payload: '1' },
  { subject: ${JSON.stringify(forms[name])}, payload: '2' },
  { subject: 'sv.${id}.c', payload: '3' },
];
return msg;`,
            ['good']
          ),
          inject(`b${i}`, `b${i}`, [['payload', `b${i}`, 'str']])
        );
      });
      await deploy(flow, ['good', 'baddef', 'nodef'].map(green));
      const tags = [
        ...names.flatMap((name, i) =>
          forms[name] === '' ? [`b${i}`] : [`s${i}`, `b${i}`]
        ),
        'baddef',
        'nodef',
        'bmissing',
      ];
      for (const tag of tags) {
        const c = await caught(
          tag,
          m => m?.payload === tag || m?.payload === `p-${tag}`
        );
        assert.equal(c.error.code, INVALID, tag);
      }
      // No batch message and no invalid single message reached the stream.
      assert.equal((await jsm.streams.info(stream)).state.messages, 0);
      // A valid subject still publishes.
      await fire('ok', m => m?.stream === stream);
      assert.equal((await jsm.streams.info(stream)).state.messages, 1);
    });
  });

  describe('missing server config (R21)', () => {
    for (const [label, server] of [
      ['no server selected', ''],
      ['server node deleted', 'gone'],
    ]) {
      test(`${label}: input reaches Catch with NO_SERVER_CONFIG and keeps the msg`, async () => {
        await red.deploy([
          ...baseFlow(),
          node('p', 'nats-suite-publish', {
            mode: 'publish',
            dataformat: 'string',
            datapointid: 'x.y',
            server,
          }),
          inject('p', 'p', [
            ['payload', 'kept', 'str'],
            ['custom', 'also kept', 'str'],
          ]),
        ]);
        const caughtMsg = await caught('p', m => m?.error !== undefined);
        assert.deepEqual(
          [
            caughtMsg.error.code,
            caughtMsg.error.source.id,
            caughtMsg.payload,
            caughtMsg.custom,
          ],
          ['NO_SERVER_CONFIG', 'n-p', 'kept', 'also kept']
        );
      });
    }
  });

  describe('1.0.1 example flows (D4)', () => {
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
    const any = () => {};
    const legacy = {
      '01-publish-subscribe.json': {
        green: [
          'publish-basic',
          'publish-headers',
          'publish-buffered',
          'subscribe-auto',
          'subscribe-json',
        ],
        steps: [
          [
            'inject-basic-json',
            'debug-subscribe',
            eq({ temperature: 23.5, humidity: 45 }),
          ],
          [
            'inject-with-headers',
            'debug-subscribe',
            eq({ message: 'Test with headers' }),
          ],
          [
            'inject-buffering',
            'debug-subscribe',
            eq({ id: 1, data: 'buffered message' }),
          ],
        ],
      },
      '02-jetstream.json': {
        green: ['stream-publisher'],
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
      '03-kv-store.json': {
        green: ['kv-watch'],
        steps: [
          ['inject-kv-put', 'debug-put', eq({ value: 5000, unit: 'ms' })],
          ['inject-kv-delete', 'debug-delete', any],
          ['inject-kv-get', 'debug-get', any],
          ['inject-kv-keys', 'debug-keys', eq([])],
        ],
      },
      '04-object-store.json': {
        green: [],
        steps: [
          [
            'inject-put-object',
            'debug-put',
            eq({ app: 'MyApp', version: '1.0.0', settings: { theme: 'dark' } }),
          ],
          ['inject-delete-object', 'debug-delete', any],
          ['inject-get-object', 'debug-get', any],
          ['inject-list-objects', 'debug-list', eq([])],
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
    for (const [file, { green: ids, steps }] of Object.entries(legacy)) {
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
          red.waitForStatus(id, s => s.fill === 'green')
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
  });
});
