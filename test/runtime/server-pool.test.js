'use strict';
// server-pool set-servers moves a shared connection between two real brokers.
// nats.js 3.5.0 moves the connection itself when the current server leaves
// the list, so the result must be the same with reconnectAfterSet on or off.
const { describe, test, before, after, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { execFile, execFileSync } = require('node:child_process');
const { promisify } = require('node:util');
const { setTimeout: sleep } = require('node:timers/promises');
const { connect } = require('@nats-io/transport-node');
const { startNodeRed } = require('../helpers/node-red');
const { startNats, IMAGE } = require('../helpers/nats');
const { register } = require('../helpers/cleanup');

const run = promisify(execFile);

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
      // A status watcher from before the inject sees every change; for the
      // negative case the 2 s window starts only after the set-servers output (C11).
      let left = false;
      const leaving = (async () => {
        try {
          await red.waitForStatus('n-sub', s => s.fill !== 'green', 30_000);
          left = true;
        } catch {
          /* no change within the deadline */
        }
      })();
      const [setMsg] = await Promise.all([
        red.waitForDebug(d => Array.isArray(d.msg?.payload)),
        red.inject('i-set'),
      ]);
      const ports = setMsg.msg.payload.join();
      assert.ok(ports.includes(a.port) && ports.includes(b.port), ports);
      if (reconnectAfterSet) {
        await leaving;
        assert.ok(left, 'the forced reconnect must take n-sub out of green');
      } else {
        const window = red.waitForStatus(
          'n-sub',
          s => s.fill !== 'green',
          2000
        ); // allow-timer: bounded negative window after the set output
        await assert.rejects(window, /^Error: timed out waiting for status/);
        assert.equal(left, false, 'no status change before or after the set');
      }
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

  // T8: user info in a set-servers entry. The client keeps the URL as given and msg.servers shows it.
  test('set-servers rejects an entry with user info (token-only, user:pass, one bad entry in a list) and keeps the pool', async () => {
    const tok = `tok-${Math.random().toString(36).slice(2)}`;
    const pw = `pw-${Math.random().toString(36).slice(2)}`;
    const good = b.url;
    const lists = {
      token: [`nats://${tok}@127.0.0.1:${b.port}`],
      userpass: [`nats://alice:${pw}@127.0.0.1:${b.port}`],
      slashes: [`nats:///${tok}@127.0.0.1:${b.port}`],
      mixed: [good, `${tok}@127.0.0.1:${b.port}`],
    };
    const flow = getFlow();
    for (const [name, list] of Object.entries(lists))
      flow.push({
        id: `i-${name}`,
        type: 'inject',
        z: 'tab',
        props: [
          { p: 'operation', v: 'set-servers', vt: 'str' },
          { p: 'payload', v: JSON.stringify(list), vt: 'json' },
        ],
        wires: [['n-pool']],
      });
    await Promise.all([
      red.waitForStatus('n-pool', s => s.fill === 'green'),
      red.deploy(flow),
    ]);
    const seen = [];
    const get = async () => {
      const [m] = await Promise.all([
        red.waitForDebug(d => Array.isArray(d.msg?.servers)),
        red.inject('i-get'),
      ]);
      seen.push(m.msg);
      return m.msg;
    };
    const before = await get();
    for (const name of Object.keys(lists)) {
      const [err] = await Promise.all([
        red.waitForDebug(d => d.msg?.error?.source?.id === 'n-pool'),
        red.inject(`i-${name}`),
      ]);
      seen.push(err.msg.error); // the rejected list is the caller's own msg.payload
      assert.equal(err.msg.error.code, 'URL_HAS_CREDENTIALS', name);
      assert.deepEqual((await get()).payload, before.payload, name);
    }
    const everything = JSON.stringify(seen) + red.lines.join('\n');
    assert.ok(!everything.includes(tok) && !everything.includes(pw));
    assert.ok(!before.payload.join().includes(String(b.port)), 'pool kept');
  });

  // R58: gossip. Two clustered brokers; the client dials only A and learns B from A's INFO.
  // TLS-upgrade gossip and ignoreClusterUpdates are dropped by decision (PLAN.md, D28): no node
  // exposes ignoreClusterUpdates and TLS-upgrade gossip is nats.js internal.
  describe('gossip', () => {
    let net, cluster;
    const suffix = `${process.pid}-${Date.now().toString(36)}`;
    // B advertises a distinct client address, so the test can tell B from A.
    const advertised = '192.0.2.77:4222';
    const names = [`nrtest-${suffix}-a`, `nrtest-${suffix}-b`];
    before(async () => {
      net = `nrtest-net-${suffix}`;
      const sweep = () => {
        for (const c of names)
          try {
            execFileSync('docker', ['rm', '-f', '-v', c], { stdio: 'ignore' });
          } catch {
            /* gone */
          }
        try {
          execFileSync('docker', ['network', 'rm', net], { stdio: 'ignore' });
        } catch {
          /* gone */
        }
      };
      // Remove the containers, then always the network; a missing network is fine, any other error is not.
      const stop = async () => {
        const errors = [];
        const ignoreGone = err => {
          if (!/No such (container|network)|not found/i.test(err.stderr ?? ''))
            errors.push(err);
        };
        for (const c of names) {
          try {
            await run('docker', ['rm', '-f', '-v', c]);
          } catch (err) {
            ignoreGone(err);
          }
        }
        // The network can only go once its containers are gone.
        try {
          await run('docker', ['network', 'rm', net]);
        } catch (err) {
          ignoreGone(err);
        }
        if (errors.length) throw errors[0]; // keep the exit sweep registered
        unregister();
      };
      const unregister = register(stop, sweep);
      cluster = { stop, sweep };
      await run('docker', ['network', 'create', net]);
      const start = (name, routes) =>
        run('docker', [
          'run',
          '-d',
          '--name',
          name,
          '--network',
          net,
          '--memory',
          '256m',
          '-p',
          '127.0.0.1::4222',
          IMAGE,
          '--server_name',
          name,
          '--cluster_name',
          'c',
          '--cluster',
          'nats://0.0.0.0:6222',
          ...routes,
        ]);
      await start(names[0], []);
      await start(names[1], [
        '--routes',
        `nats://${names[0]}:6222`,
        '--client_advertise',
        advertised,
      ]);
      const deadline = Date.now() + 30_000;
      for (;;) {
        const { stdout, stderr } = await run('docker', ['logs', names[0]]);
        if (/Route connection created/.test(stdout + stderr)) break;
        if (Date.now() > deadline) throw new Error('cluster did not form');
        await sleep(100); // allow-timer: poll the route log line until the deadline
      }
    });
    after(() => cluster?.stop());

    test('plaintext gossip: the pool learns broker B, by its advertised address, from broker A', async () => {
      const { stdout } = await run('docker', ['port', names[0], '4222/tcp']);
      const port = stdout.trim().split('\n')[0].split(':').pop();
      const flow = getFlow().map(n =>
        n.id === 'srv' ? { ...n, server: `nats://127.0.0.1:${port}` } : n
      );
      await Promise.all([
        red.waitForStatus('n-pool', s => s.fill === 'green'),
        red.deploy(flow),
      ]);
      const deadline = Date.now() + 15_000;
      let servers;
      for (;;) {
        const [m] = await Promise.all([
          red.waitForDebug(d => Array.isArray(d.msg?.servers)),
          red.inject('i-get'),
        ]);
        servers = m.msg.servers;
        if (servers.some(s => s.gossiped && s.listen === advertised)) break;
        if (Date.now() > deadline) throw new Error(JSON.stringify(servers));
        await sleep(200); // allow-timer: the gossip INFO may arrive after the first get
      }
      assert.ok(servers.some(s => !s.gossiped && s.listen.includes(port)));
    });
  });
});
