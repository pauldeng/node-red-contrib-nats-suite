'use strict';
// nats-suite-subscribe through a real Node-RED child and a real NATS broker.
//
// Requirement -> kept test (old cases: test/subscribe.test.js "sub:", test/runtime/upgrade.test.js
// "up:", test/runtime/contracts.test.js "ct:", test/runtime/reconnect.test.js "rc:"):
//   dataformat auto/json/string/buffer, empty payload, headers (single and multi value),
//   _reply, topic, JSON_PARSE_ERROR in Catch with msg.error.code
//                                   -> 'output per dataformat ...'
//                                      (sub: serializes inbound headers, up: error in the message callback)
//   static mode ignores input       -> 'static mode: input does not change the subscription'
//   missing server config (R21)     -> 'missing server config ...' (ct: R21, subscribe half is new)
//   dynamic mode: msg.topic, msg.subject, '' and empty msg reset to the base subject, msg.queueGroup;
//   queue groups deliver each message once, and both the static and the dynamic member take part
//                                   -> 'dynamic mode ...' (new; the only broker-side evidence that the old
//                                      subscription is gone is a 503 answer, not $SYS or /subsz)
//   redeploy: new generation receives once, a modified node moves its subscription, a removed node
//   leaves no subscription          -> 'redeploy and partial redeploy ...'
//                                      (up: redeploy, sub: stops forwarding after the flow is closed)
//   close against a dead port and a blackhole, with an input in flight
//                                   -> 'dead port and blackhole ...' (new: skill contract test)
//
// The 1.0.1 example 01 (publish and subscribe, including subscribe-auto and subscribe-json) is
// replaced by '1.0.1 example 01 ...' in test/runtime/publish.test.js.
//
// Dropped (duplicate of X):
//   sub: stops forwarding after the flow is closed   (duplicate of 'redeploy and partial redeploy': the broker
//                                                      answers 503 once the node is removed, a stronger check
//                                                      than "no debug message appears within 1 s")
//   up: subscribe error in the message callback      (duplicate of 'output per dataformat': same JSON_PARSE_ERROR path)
//   up: redeploy new generation                      (kept as step 1-2 of 'redeploy and partial redeploy')
//   rc: subscription survives broker stop/start      (test/runtime/reconnect.test.js owns it; not moved here)
// Not covered: a server-side subscription closure (permissions violation) needs an authorizing broker
// configuration the pinned helper does not offer; the node's `subscription.closed` branch stays unexercised.
const { setTimeout: sleep } = require('node:timers/promises');
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { once } = require('node:events');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { errors, headers: natsHeaders } = require('@nats-io/nats-core');
const { connect } = require('@nats-io/transport-node');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const uid = () => randomBytes(4).toString('hex');
const PROBE = '{"probe":1}';
const packageDir = path.resolve(__dirname, '../..');

describe('nats-suite-subscribe', () => {
  let nats, red, nc;

  before(async () => {
    nats = await startNats();
    red = await startNodeRed({ packageDir });
    nc = await connect({ servers: nats.url });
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

  const serverCfg = (id, url) => ({
    id,
    type: 'nats-suite-server',
    server: url,
    authMethod: 'none',
    enableTLS: false,
    tlsRejectUnauthorized: true,
    reconnectTimeWait: 1000,
    timeout: 10000,
    pingInterval: 30000,
    maxPingOut: 3,
    debug: false,
  });
  const DEBUGS = ['dbg', 'dbgc', 'dbgd', 'dbgqa', 'dbgqd', 'dbgqp'];
  const base = () => [
    { id: 'tab', type: 'tab', label: 'subscribe' },
    serverCfg('srv', nats.url),
    ...DEBUGS.map(id => ({
      id,
      type: 'debug',
      z: 'tab',
      active: true,
      tosidebar: true,
      complete: 'true',
      wires: [],
    })),
    {
      id: 'n-catch',
      type: 'catch',
      z: 'tab',
      scope: null,
      uncaught: false,
      wires: [['dbgc']],
    },
  ];
  // Ids are prefixed: a property value equal to a node id is a config-node dependency.
  const wire = to => [to.map(t => (DEBUGS.includes(t) ? t : `n-${t}`))];
  const inject = (id, to, props) => ({
    id: `i-${id}`,
    type: 'inject',
    z: 'tab',
    props: props.map(([p, v, vt]) => ({ p, v, vt })),
    once: false,
    wires: wire([].concat(to)),
  });
  const sub = (id, config, to = ['dbg']) => ({
    id: `n-${id}`,
    type: 'nats-suite-subscribe',
    z: 'tab',
    server: 'srv',
    debug: false,
    dataformat: 'auto',
    datapointid: '',
    subscriptionMode: 'static',
    queueGroup: '',
    ...config,
    wires: wire(to),
  });
  const pub = (id, config) => ({
    id: `n-${id}`,
    type: 'nats-suite-publish',
    z: 'tab',
    server: 'srv',
    debug: false,
    mode: 'publish',
    dataformat: 'string',
    datapointid: '',
    wires: [],
    ...config,
  });
  const green = id => red.waitForStatus(`n-${id}`, s => s.fill === 'green');
  const deploy = (flow, waits = [], type = 'full') =>
    Promise.all([...waits, red.deploy([...base(), ...flow], type)]);
  const debugOf = (dbg, pred) =>
    red.waitForDebug(d => d.id === dbg && pred(d.msg));
  // A readiness probe (see hasInterest), as each dataformat shows it.
  const isProbe = ({ payload: p }) =>
    p?.probe === 1 ||
    p === PROBE ||
    (Array.isArray(p?.data) && Buffer.from(p.data).toString() === PROBE);
  // Record the next `n` non-probe messages of a debug node (the waiter is registered at call time).
  const gather = async (n, dbg = 'dbg') => {
    const seen = [];
    await red.waitForDebug(
      d =>
        d.id === dbg && !isProbe(d.msg) && (seen.push(d.msg), seen.length >= n)
    );
    return seen;
  };
  // Retry `fn` until it stops throwing, bounded by a deadline.
  const until = async (fn, ms = 15_000) => {
    const end = Date.now() + ms;
    for (;;) {
      try {
        return await fn();
      } catch (err) {
        if (Date.now() > end) throw err;
        await sleep(100); // allow-timer: retry pacing until the deadline, the broker has no interest event
      }
    }
  };
  // A subscriber exists (a request times out or is answered). Probes have their own payload, which
  // the collectors above skip.
  const hasInterest = subject =>
    until(async () => {
      try {
        await nc.request(subject, PROBE, { timeout: 200 });
      } catch (err) {
        if (!(err instanceof errors.TimeoutError)) throw err;
      }
    });
  // Nobody listens on the subject: the broker answers 503 at once. Once the node is gone this is the
  // broker-side proof that its subscription was removed.
  const noInterest = subject =>
    until(async () => {
      try {
        await nc.request(subject, '', { timeout: 1000 });
      } catch (err) {
        if (err.cause instanceof errors.NoRespondersError) return;
        throw err;
      }
      throw new Error('a reply arrived');
    });
  const pick = ({ payload, headers, _reply }) =>
    Object.fromEntries(
      Object.entries({ payload, headers, _reply }).filter(
        ([, v]) => v !== undefined
      )
    );
  const byTopic = msgs => {
    const out = {};
    for (const m of msgs) (out[m.topic] ??= []).push(pick(m));
    return out;
  };
  // Publish after the waiters exist; flush so the next step sees the message on the broker.
  const publish = async (subject, data, opts) => {
    nc.publish(subject, data, opts);
    await nc.flush();
  };

  const id = uid();
  const S = name => `sub.${id}.${name}`;
  const group = `g${id}`;

  describe('one deploy for every case that needs no lifecycle', () => {
    before(async () => {
      const flow = [
        sub('fa', { datapointid: S('auto'), dataformat: 'auto' }),
        sub('fj', { datapointid: S('json'), dataformat: 'json' }),
        sub('fs', { datapointid: S('string'), dataformat: 'string' }),
        sub('fb', { datapointid: S('buf'), dataformat: 'buffer' }),
        // static mode: an input is ignored
        sub('sta', { datapointid: S('sta') }),
        inject('sta', 'sta', [['topic', S('other'), 'str']]),
        // dynamic mode and a queue group, each member to its own debug node
        sub('qd', { datapointid: S('dyn.base'), subscriptionMode: 'dynamic' }, [
          'dbgqd',
        ]),
        sub('qa', { datapointid: S('queue'), queueGroup: group }, ['dbgqa']),
        sub('qp', { datapointid: S('queue') }, ['dbgqp']),
        ...[
          ['a', [['topic', S('dyn.a'), 'str']]],
          ['empty', [['topic', '', 'str']]],
          ['subject', [['subject', S('dyn.a'), 'str']]],
          ['none', []],
          [
            'queue',
            [
              ['topic', S('queue'), 'str'],
              ['queueGroup', group, 'str'],
            ],
          ],
        ].map(([k, props]) => inject(`dyn-${k}`, 'qd', props)),
        {
          id: 'n-cmp',
          type: 'complete',
          z: 'tab',
          scope: ['n-sta', 'n-qd'],
          uncaught: false,
          wires: [['dbgd']],
        },
        // missing server config
        ...[
          ['none', ''],
          ['gone', 'nope'],
        ].flatMap(([k, server]) => [
          sub(`ns-${k}`, { server, datapointid: S('ns') }),
          inject(`ns-${k}`, `ns-${k}`, [
            ['payload', 'kept', 'str'],
            ['custom', 'also kept', 'str'],
          ]),
        ]),
      ];
      await deploy(
        flow,
        ['fa', 'fj', 'fs', 'fb', 'sta', 'qd', 'qa', 'qp'].map(green)
      );
      await Promise.all(
        ['auto', 'json', 'string', 'buf', 'sta', 'dyn.base', 'queue'].map(s =>
          hasInterest(S(s))
        )
      );
    });

    test('output per dataformat: topic, payload, headers, _reply; invalid JSON reaches Catch', async () => {
      const hdr = natsHeaders();
      hdr.set('X-Test', 'yes');
      hdr.append('X-Multi', 'one');
      hdr.append('X-Multi', 'two');
      const bytes = Buffer.from([0, 255, 7]);
      const [out, err] = await Promise.all([
        gather(7),
        debugOf('dbgc', m => m.rawData === 'not json'),
        (async () => {
          await publish(S('auto'), '{"a":1}');
          await publish(S('auto'), 'plain text');
          await publish(S('auto'), '');
          await publish(S('auto'), 'hdr', {
            headers: hdr,
            reply: S('replyto'),
          });
          await publish(S('json'), '{"a":1}');
          await publish(S('json'), 'not json');
          await publish(S('string'), '{"a":1}');
          await publish(S('buf'), bytes);
        })(),
      ]);
      assert.deepEqual(byTopic(out), {
        [S('auto')]: [
          { payload: { a: 1 } },
          { payload: 'plain text' },
          { payload: '' },
          {
            payload: 'hdr',
            headers: { 'X-Test': 'yes', 'X-Multi': ['one', 'two'] },
            _reply: S('replyto'),
          },
        ],
        [S('json')]: [{ payload: { a: 1 } }],
        [S('string')]: [{ payload: '{"a":1}' }],
        [S('buf')]: [
          {
            payload: {
              __enc__: true,
              type: 'Buffer',
              data: [...bytes],
              length: 3,
            },
          },
        ],
      });
      // msg.error.message is '[object Object]' today: the node passes a plain object to node.error.
      assert.deepEqual(
        [err.msg.error.code, err.msg.error.source.id, err.msg.topic],
        ['JSON_PARSE_ERROR', 'n-fj', S('json')]
      );
    });

    test('static mode: input does not change the subscription', async () => {
      await Promise.all([
        debugOf('dbgd', m => m.complete?.source?.id === 'n-sta'),
        red.inject('i-sta'),
      ]);
      await noInterest(S('other'));
      const [out] = await Promise.all([
        gather(1),
        publish(S('sta'), 'still-here'),
      ]);
      assert.deepEqual(byTopic(out), {
        [S('sta')]: [{ payload: 'still-here' }],
      });
    });

    test('missing server config (R21): input reaches Catch with NO_SERVER_CONFIG and the msg', async () => {
      for (const k of ['none', 'gone']) {
        const [c] = await Promise.all([
          debugOf('dbgc', m => m.error?.source?.id === `n-ns-${k}`),
          red.inject(`i-ns-${k}`),
        ]);
        assert.deepEqual(
          [c.msg.error.code, c.msg.payload, c.msg.custom],
          ['NO_SERVER_CONFIG', 'kept', 'also kept']
        );
      }
    });

    test('dynamic mode: msg.topic, msg.subject, empty topic and empty msg reset to the base; msg.queueGroup joins a queue group', async () => {
      const B = S('dyn.base');
      const A = S('dyn.a');
      const Q = S('queue');
      // Switch through an input, wait for the node to finish it, then check the broker.
      const switchTo = async (injectId, now, gone, deliver = true) => {
        await Promise.all([
          debugOf('dbgd', m => m.complete?.source?.id === 'n-qd'),
          red.inject(`i-dyn-${injectId}`),
        ]);
        await hasInterest(now);
        await noInterest(gone);
        // A queue group hands the message to either member: no delivery check there.
        if (!deliver) return;
        const [out] = await Promise.all([
          gather(1, 'dbgqd'),
          publish(now, `to-${injectId}`),
        ]);
        assert.deepEqual(byTopic(out), {
          [now]: [{ payload: `to-${injectId}` }],
        });
      };
      await switchTo('a', A, B);
      // an empty msg.topic is falsy: back to the base subject
      await switchTo('empty', B, A);
      // msg.subject works like msg.topic
      await switchTo('subject', A, B);
      // an input without subject or queue group also resets to the base
      await switchTo('none', B, A);

      // Join a queue group together with the static member `qa`; `qp` is a plain observer of the subject.
      await switchTo('queue', Q, B, false);
      // 100 messages and an end marker; `qp` plays the plain observer and sees every one.
      const total = 100;
      const seen = { qa: [], qd: [], qp: [] };
      const done = red.waitForDebug(d => {
        const key = { dbgqa: 'qa', dbgqd: 'qd', dbgqp: 'qp' }[d.id];
        if (key && /^q-(\d+|end)$/.test(d.msg?.payload))
          seen[key].push(d.msg.payload);
        return (
          seen.qp.includes('q-end') &&
          seen.qa.length + seen.qd.length >= total + 1
        );
      });
      for (let i = 0; i < total; i++) nc.publish(Q, `q-${i}`);
      nc.publish(Q, 'q-end');
      await nc.flush();
      await done;
      const expected = [
        ...Array.from({ length: total }, (_, i) => `q-${i}`),
        'q-end',
      ].sort();
      assert.deepEqual([...seen.qp].sort(), expected);
      // Each message went to exactly one queue member, and both members took part:
      // the dynamic node joined the group (a lone static member would take all 101).
      assert.deepEqual([...seen.qa, ...seen.qd].sort(), expected);
      assert.ok(
        seen.qa.length > 0 && seen.qd.length > 0,
        JSON.stringify([seen.qa.length, seen.qd.length])
      );
    });
  });

  describe('lifecycle', () => {
    test('redeploy and partial redeploy: new generation receives once, a modified node moves its subscription, a removed node leaves none', async () => {
      const A = S('rd.a');
      const B = S('rd.b');
      const flow = (gen, subject, withSub = true) => [
        ...(withSub ? [sub('sub', { datapointid: subject }, ['gen'])] : []),
        {
          id: 'n-gen',
          type: 'change',
          z: 'tab',
          rules: [{ t: 'set', p: 'gen', pt: 'msg', to: gen, tot: 'str' }],
          wires: [['dbg']],
        },
        // an unmodified node that keeps the shared connection alive
        pub('keep', { datapointid: S('keep') }),
      ];
      // Publish `payload` and a sentinel; return the generation of every copy of `payload`.
      const send = async (subject, payload) => {
        const seen = [];
        const end = debugOf('dbg', m => (seen.push(m), m.payload === 'end'));
        await publish(subject, payload);
        await publish(subject, 'end');
        await end;
        return seen.filter(m => m.payload === payload).map(m => m.gen);
      };
      await deploy(flow('1', A), [green('sub'), green('keep')]);
      await hasInterest(A);
      assert.deepEqual(await send(A, 'one'), ['1']);
      await deploy(flow('2', A), [green('sub')]);
      await hasInterest(A);
      assert.deepEqual(await send(A, 'two'), ['2']);
      // only the subscribe node changes: the old subject loses its subscription
      await deploy(flow('2', B), [green('sub')], 'nodes');
      await noInterest(A);
      await hasInterest(B);
      assert.deepEqual(await send(B, 'three'), ['2']);
      // remove the node: the connection stays (the publish node uses it), the subscription is gone
      await deploy(flow('2', B, false), [], 'nodes');
      await noInterest(B);
    });

    test('dead port and blackhole socket: close within the limit, also with a dynamic input in flight', async () => {
      const probe = net.createServer().listen(0, '127.0.0.1');
      await once(probe, 'listening');
      const { port: dead } = probe.address();
      probe.close();
      await once(probe, 'close');
      const sockets = new Set();
      const hole = net.createServer(s => {
        sockets.add(s);
        s.on('error', () => {});
      });
      hole.listen(0, '127.0.0.1');
      await once(hole, 'listening');
      try {
        const flow = [];
        for (const [k, url] of [
          ['dead', `nats://127.0.0.1:${dead}`],
          ['hole', `nats://127.0.0.1:${hole.address().port}`],
        ]) {
          flow.push(
            { ...serverCfg(`srv-${k}`, url), timeout: 2000 },
            {
              ...sub(`${k}-static`, { datapointid: S(k) }),
              server: `srv-${k}`,
            },
            {
              ...sub(`${k}-dyn`, {
                datapointid: S(k),
                subscriptionMode: 'dynamic',
                debug: true,
              }),
              server: `srv-${k}`,
            },
            inject(`${k}-dyn`, `${k}-dyn`, [['topic', S(`${k}.x`), 'str']])
          );
        }
        const accepted = once(hole, 'connection', {
          signal: AbortSignal.timeout(10_000),
        });
        await deploy(flow);
        // The blackhole took the connection and says nothing.
        await accepted;
        // A dynamic input is in flight when the close starts: the node logged it and waits for a connection.
        const start = red.lines.length;
        await Promise.all(
          ['dead', 'hole'].flatMap(k => [
            red.waitForLog(
              new RegExp(`n-${k}-dyn.*Input received in dynamic mode`),
              { after: start }
            ),
            red.inject(`i-${k}-dyn`),
          ])
        );
        const after = red.lines.length;
        const started = Date.now();
        await red.deploy([]);
        const ms = Date.now() - started;
        assert.ok(ms < 5000, `close took ${ms} ms`);
        assert.deepEqual(
          red.lines
            .slice(after)
            .filter(l => /Close timed out|\[error\]/i.test(l)),
          []
        );
      } finally {
        for (const s of sockets) s.destroy();
        hole.close();
        await once(hole, 'close');
      }
    });
  });
});
