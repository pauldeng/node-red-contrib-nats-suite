'use strict';
// server-pool set-servers moves a shared connection between two real brokers.
// nats.js 3.5.0 moves the connection itself when the current server leaves
// the list, so the result must be the same with reconnectAfterSet on or off.
const { describe, test, before, after, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { setTimeout: sleep } = require('node:timers/promises');
const { connect } = require('@nats-io/transport-node');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

describe('server-pool', () => {
  let a, b, red, ncA, ncB;
  before(async () => {
    [a, b] = await Promise.all([startNats(), startNats()]);
    red = await startNodeRed({ packageDir: path.resolve(__dirname, '../..') });
    ncA = await connect({ servers: a.url });
    ncB = await connect({ servers: b.url });
  });
  after(async () => {
    try {
      await ncA?.close();
      await ncB?.close();
      await red?.stop();
    } finally {
      await Promise.all([a?.stop(), b?.stop()]);
    }
  });

  // A deploy that reuses ids with new wires can crash Node-RED's rewire.
  afterEach(() => red.deploy([]));

  const poolFlow = (servers, reconnectAfterSet, subject) => {
    const flow = [
      { id: 'tab', type: 'tab', label: 'pool' },
      {
        id: 'srv',
        type: 'nats-suite-server',
        server: a.url,
        authMethod: 'none',
      },
      {
        id: 'i-set',
        type: 'inject',
        z: 'tab',
        x: 100,
        y: 100,
        props: [{ p: 'payload' }],
        payload: JSON.stringify(servers),
        payloadType: 'json',
        wires: [['n-pool']],
      },
      {
        id: 'n-pool',
        type: 'nats-suite-server-pool',
        z: 'tab',
        x: 300,
        y: 100,
        server: 'srv',
        operation: 'set-servers',
        reconnectAfterSet,
        wires: [['dbg']],
      },
      {
        id: 'i-pub',
        type: 'inject',
        z: 'tab',
        x: 100,
        y: 200,
        props: [{ p: 'payload' }],
        payload: 'moved',
        payloadType: 'str',
        wires: [['n-pub']],
      },
      {
        id: 'i-pre',
        type: 'inject',
        z: 'tab',
        x: 100,
        y: 160,
        props: [{ p: 'payload' }],
        payload: 'before',
        payloadType: 'str',
        wires: [['n-pub']],
      },
      {
        id: 'i-post',
        type: 'inject',
        z: 'tab',
        x: 100,
        y: 240,
        props: [{ p: 'payload' }],
        payload: 'after',
        payloadType: 'str',
        wires: [['n-pub']],
      },
      {
        id: 'n-pub',
        type: 'nats-suite-publish',
        z: 'tab',
        x: 300,
        y: 200,
        server: 'srv',
        mode: 'publish',
        dataformat: 'string',
        datapointid: subject,
        wires: [],
      },
      {
        id: 'n-sub',
        type: 'nats-suite-subscribe',
        z: 'tab',
        x: 300,
        y: 300,
        server: 'srv',
        dataformat: 'string',
        datapointid: `${subject}.watch`,
        subscriptionMode: 'static',
        queueGroup: '',
        wires: [[]],
      },
      {
        id: 'dbg',
        type: 'debug',
        z: 'tab',
        x: 500,
        y: 100,
        active: true,
        tosidebar: true,
        complete: 'true',
        wires: [],
      },
    ];
    return flow;
  };

  for (const reconnectAfterSet of [true, false]) {
    test(`set-servers to another broker moves the connection (reconnectAfterSet ${reconnectAfterSet})`, async () => {
      const subject = `pool.${reconnectAfterSet}.${Date.now()}`;
      const flow = poolFlow(
        [`127.0.0.1:${b.port}`],
        reconnectAfterSet,
        subject
      );
      await Promise.all([
        red.waitForStatus('n-pub', s => s.fill === 'green'),
        red.deploy(flow),
      ]);
      // Each broker records what it receives, so routing is exclusive.
      const onA = [];
      const onB = [];
      ncA.subscribe(subject, { callback: (_e, m) => onA.push(m.string()) });
      ncB.subscribe(subject, { callback: (_e, m) => onB.push(m.string()) });
      await Promise.all([ncA.flush(), ncB.flush()]);
      await red.inject('i-pre');
      await sleep(500); // allow-timer: bounded wait for a delivery that must reach only A
      await Promise.all([ncA.flush(), ncB.flush()]);
      assert.deepEqual([onA, onB], [['before'], []]);
      const [setMsg] = await Promise.all([
        red.waitForDebug(d => Array.isArray(d.msg?.payload)),
        red.inject('i-set'),
      ]);
      assert.ok(
        setMsg.msg.payload.some(s => String(s).includes(String(b.port))),
        `pool must contain broker B: ${JSON.stringify(setMsg.msg.payload)}`
      );
      // The move is asynchronous: publish until B receives, then check exclusivity.
      const deadline = Date.now() + 15_000;
      while (!onB.includes('moved')) {
        if (Date.now() > deadline)
          throw new Error('broker B never received the publish');
        await red.inject('i-pub');
        await sleep(200); // allow-timer: re-publish until the connection has moved
      }
      onA.length = 0;
      onB.length = 0;
      await red.inject('i-post');
      await sleep(500); // allow-timer: bounded wait for a delivery that must reach only B
      await Promise.all([ncA.flush(), ncB.flush()]);
      assert.deepEqual([onA, onB], [[], ['after']]);
    });
  }

  // New list [A, B] keeps the current server A. Only the forced reconnect
  // makes the subscribe node on the shared connection leave green.
  for (const reconnectAfterSet of [true, false]) {
    test(`set-servers keeping the current broker (reconnectAfterSet ${reconnectAfterSet})`, async () => {
      const flow = poolFlow(
        [`127.0.0.1:${a.port}`, `127.0.0.1:${b.port}`],
        reconnectAfterSet,
        `keep.${reconnectAfterSet}.${Date.now()}`
      );
      await Promise.all([
        red.waitForStatus('n-sub', s => s.fill === 'green'),
        red.deploy(flow),
      ]);
      // Observe from before the inject to 2 s after the set completed.
      const left = red.waitForStatus('n-sub', s => s.fill !== 'green', 2000); // allow-timer: bounded negative assertion
      const settle = async () => {
        try {
          await left;
          return 'left';
        } catch (err) {
          assert.match(err.message, /^timed out waiting for/);
          return 'stayed';
        }
      };
      const pending = settle();
      const [setMsg] = await Promise.all([
        red.waitForDebug(d => Array.isArray(d.msg?.payload)),
        red.inject('i-set'),
      ]);
      const ports = setMsg.msg.payload.join();
      assert.ok(ports.includes(a.port) && ports.includes(b.port), ports);
      const settled = await pending;
      assert.equal(settled, reconnectAfterSet ? 'left' : 'stayed');
    });
  }

  // A one-node flow with a get-servers pool node; operation can be overridden per inject.
  const getFlow = () => [
    { id: 'tab', type: 'tab', label: 'pool' },
    { id: 'srv', type: 'nats-suite-server', server: a.url, authMethod: 'none' },
    {
      id: 'i-get',
      type: 'inject',
      z: 'tab',
      props: [{ p: 'payload' }],
      payload: '',
      payloadType: 'date',
      wires: [['n-pool']],
    },
    {
      id: 'i-bad',
      type: 'inject',
      z: 'tab',
      props: [
        { p: 'operation', v: 'set-servers', vt: 'str' },
        { p: 'payload', v: '[]', vt: 'json' },
      ],
      wires: [['n-pool']],
    },
    {
      id: 'n-pool',
      type: 'nats-suite-server-pool',
      z: 'tab',
      server: 'srv',
      operation: 'get-servers',
      wires: [['dbg']],
    },
    {
      id: 'n-catch',
      type: 'catch',
      z: 'tab',
      scope: ['n-pool'],
      wires: [['dbg-err']],
    },
    {
      id: 'dbg',
      type: 'debug',
      z: 'tab',
      active: true,
      complete: 'true',
      wires: [],
    },
    {
      id: 'dbg-err',
      type: 'debug',
      z: 'tab',
      active: true,
      complete: 'true',
      wires: [],
    },
  ];

  test('get-servers returns the dialed pool; an invalid set-servers is rejected and changes nothing', async () => {
    await Promise.all([
      red.waitForStatus('n-pool', s => s.fill === 'green'),
      red.deploy(getFlow()),
    ]);
    const get = async () => {
      const [m] = await Promise.all([
        red.waitForDebug(d => Array.isArray(d.msg?.servers)),
        red.inject('i-get'),
      ]);
      return m.msg;
    };
    const before = await get();
    assert.ok(before.payload.some(s => s.includes(String(a.port))));
    assert.equal(before.servers.length, before.payload.length);
    assert.equal(typeof before.servers[0].gossiped, 'boolean');
    const [err] = await Promise.all([
      red.waitForDebug(d => /non-empty array/.test(d.msg?.error?.message)),
      red.inject('i-bad'),
    ]);
    assert.ok(err);
    assert.deepEqual((await get()).payload, before.payload);
  });
});
