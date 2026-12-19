'use strict';
// Runtime tests of nats-suite-service: a real Node-RED child and a real pinned
// NATS. ONE deploy holds every non-lifecycle case (a unique service name per
// case); the lifecycle cases (forced overlapping start, redeploy, partial
// redeploy, close against a dead port and a blackhole) deploy their own flows.
//
// Old test -> requirement -> kept test (all in this file)
//   test/services.test.js (direct @nats-io/services calls, no node):
//     add + addEndpoint + request + discover + stats + ping -> 'request/reply ...', 'discovery modes ...'
//     addGroup namespaces the endpoint, reset zeroes stats    -> 'group endpoint ...'
//   test/promotion.test.js: custom endpointSubject + legacy serviceName filter -> 'request/reply ...', 'discovery modes ...'
//     groupSubject reachability + reset through the node      -> 'group endpoint ...'
//   test/runtime/upgrade.test.js: $SRV reserved                -> '$SRV is reserved ...' (moved)
//     auto-start + immediate manual start (no forced overlap)  -> 'an overlapping start ...' (C12, forced with a gate)
//     error reply seen by a real requester, and stats          -> 'respondError ...'
//   test/contracts-kv-object-service.test.js: failed start -> Catch, start -> Complete;
//     unknown operation -> Catch                               -> 'start, stop, reset ...'
//   test/contracts.test.js example 05 row stays there (it covers the service flow of the 1.0.1 example);
//     the health and nats-stats modes it touches get one test here.
// Elsewhere: connection-user ownership is in server.test.js, the shipped-example redeploy
//   in upgrade.test.js, the 1.0.1 example 05 row in contracts.test.js.
// New: respond falsy matrix (D23), request decode, msg precedence, partial redeploy,
// close against a dead port and a blackhole socket.
// Dropped (duplicate of a kept test): every direct-library case above and the
// $SRV text assertions of the editor tests (T6 owns the editor).
//
// msg.error.code: only SERVICE_SUBJECT_RESERVED exists in this node; every
// other failure is a plain Error asserted by message and source id.
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { once } = require('node:events');
const { setTimeout: sleep } = require('node:timers/promises');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { connect } = require('@nats-io/transport-node');
const { NoRespondersError } = require('@nats-io/nats-core');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const packageDir = path.resolve(__dirname, '../..');
const uid = () => randomBytes(4).toString('hex');

// A listener that accepts TCP and answers nothing until release(), then
// forwards to the real broker: a delayed connection (and, never released, a blackhole).
const gate = async target => {
  const held = [];
  const open = new Set();
  let released = false;
  const link = c => {
    const up = net.connect(target.port, target.hostname);
    open.add(up);
    c.pipe(up);
    up.pipe(c);
    for (const [a, b] of [
      [c, up],
      [up, c],
    ]) {
      a.on('error', () => b.destroy());
      a.on('close', () => b.destroy());
    }
  };
  const server = net.createServer(c => {
    open.add(c);
    if (released) link(c);
    else held.push(c);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  // Bounded: a missing connection attempt fails the test instead of hanging.
  const firstConnection = once(server, 'connection', {
    signal: AbortSignal.timeout(15_000),
  });
  firstConnection.catch(() => {}); // allow-promise: pre-handled; awaited by the test
  return {
    port: server.address().port,
    firstConnection,
    release: () => {
      released = true;
      for (const c of held.splice(0)) link(c);
    },
    close: async () => {
      for (const s of open) s.destroy();
      server.close();
      await once(server, 'close');
    },
  };
};
const deadPort = async () => {
  const server = net.createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  server.close();
  await once(server, 'close');
  return port;
};

describe('service', () => {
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

  const base = (url = nats.url) => [
    { id: 'tab', type: 'tab', label: 'service' },
    {
      id: 'srv',
      type: 'nats-suite-server',
      server: url,
      authMethod: 'none',
      enableTLS: false,
      reconnectTimeWait: 1000,
      timeout: 10000,
      debug: false,
    },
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
      wires: [['dbg']],
    },
  ];
  // Ids are prefixed: a property value equal to a node id breaks the flow.
  const node = (id, config, to = ['dbg']) => ({
    id: `n-${id}`,
    type: 'nats-suite-service',
    z: 'tab',
    server: 'srv',
    debug: false,
    ...config,
    wires: [to.map(t => (t === 'dbg' ? t : `n-${t}`))],
  });
  const svc = (id, name, config = {}, to = ['rsp']) =>
    node(
      id,
      {
        mode: 'service',
        serviceName: name,
        serviceVersion: '1.0.0',
        endpoint: 'process',
        autoStart: true,
        ...config,
      },
      to
    );
  // props: [name, value, valueType]
  const inject = (id, to, props) => ({
    id: `i-${id}`,
    type: 'inject',
    z: 'tab',
    props: props.map(([p, v, vt]) => ({ p, v, vt })),
    once: false,
    wires: [[`n-${to}`]],
  });
  const fn = (id, func, to = []) => ({
    id: `n-${id}`,
    type: 'function',
    z: 'tab',
    func,
    outputs: 1,
    wires: [to],
  });
  const fire = async (id, pred) =>
    (
      await Promise.all([
        red.waitForDebug(d => d.id === 'dbg' && pred(d.msg)),
        red.inject(`i-${id}`),
      ])
    )[0].msg;
  // A success wait: a Catch message (msg.error) never matches.
  const pass = (id, pred) => fire(id, m => !m.error && pred(m));
  const caughtBy = (id, message) => m =>
    m.error?.source?.id === `n-${id}` &&
    m.error.message === `Error: ${message}`;
  const running = id => red.waitForStatus(`n-${id}`, s => s.text === 'running');
  // Retry `fn` until it stops throwing, bounded by a deadline.
  const until = async (fn, ms = 10_000) => {
    const end = Date.now() + ms;
    for (;;) {
      try {
        return await fn();
      } catch (err) {
        if (Date.now() > end) throw err;
        await sleep(50); // allow-timer: retry pacing until the deadline, no broker event exists
      }
    }
  };
  // Ready when $SRV.INFO lists the endpoint: the node wrote its endpoint SUB before it
  // answered, so the broker has the subscription. INFO does not touch the stats counters.
  const ready = name =>
    until(async () => {
      const info = (
        await nc.request(`$SRV.INFO.${name}`, '', { timeout: 1000 })
      ).json();
      assert.ok(info.endpoints.length > 0);
    });
  // Every INFO reply within a window: how many instances answer. The window is a
  // bounded negative check (a second instance would answer within it).
  const instances = async name => {
    const out = [];
    const sub = await nc.requestMany(`$SRV.INFO.${name}`, '', {
      strategy: 'timer', // allow-timer: bounded window to count responders
      maxWait: 500,
    });
    for await (const m of sub) out.push(m.json());
    return out;
  };
  const noInstance = name =>
    assert.rejects(
      nc.request(`$SRV.INFO.${name}`, '', { timeout: 1000 }),
      e => e.cause instanceof NoRespondersError
    );
  const body = m => m.string();
  const hdr = m => (m.headers ? [...m.headers].map(([k, v]) => [k, v]) : null);

  // ---- the one deploy of the non-lifecycle cases ----
  const S1 = `s1${uid()}`; // request/reply, discovery
  const S2 = `s2${uid()}`; // custom subject (legacy filter)
  const S3 = `s3${uid()}`; // group
  const S4 = `s4${uid()}`; // manual start/stop
  const S5 = `s5${uid()}`; // respondError/respond/stats
  const S6 = `s6${uid()}`; // reserved, positive case
  const SP = `sp${uid()}`; // discovery prefix (3.5.0)
  const PFX = `pfx${uid()}`;
  const SB = `sb${uid()}`; // invalid version
  const SR = `sr${uid()}`; // reserved
  const custom = `custom${uid()}.request`;
  const group = `grp${uid()}`;
  const respondKinds = [
    'null',
    'undef',
    'zero',
    'false',
    'empty',
    'buffer',
    'u8',
    'obj',
  ];

  before(async () => {
    const reservedText = s => s.text === '$SRV is reserved';
    const flow = [
      ...base(),
      // request/reply
      svc(
        's1',
        S1,
        {
          serviceDescription: 'echo service',
          metadata: '{"region":"eu"}',
        },
        ['rsp']
      ),
      svc('s2', S2, { endpointSubject: custom }),
      svc('s3', S3, { groupSubject: group }),
      fn(
        'rsp',
        `if (typeof msg.respond !== 'function') return msg; // a start/stop/reset result: on to Debug
         msg.respond({ payload: msg.payload, subject: msg.subject, service: msg.service, endpoint: msg.endpoint }); return null;`,
        ['dbg']
      ),
      // Complete fires when a start finished: done() was called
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
        id: 'n-comps4',
        type: 'complete',
        z: 'tab',
        scope: ['n-s4'],
        uncaught: false,
        wires: [['dbgc']],
      },
      // respondError / respond matrix, wired to its own function
      svc('s5', S5, {}, ['rsp5']),
      fn(
        'rsp5',
        `const p = msg.payload;
         if (p === 'fail') msg.respondError('boom', 'E42');
         else if (p === 'fail-default') msg.respondError('plain');
         else if (typeof p === 'string' && p.startsWith('v:')) {
           const v = { null: null, undef: undefined, zero: 0, false: false, empty: '', buffer: Buffer.from('bb'), u8: new Uint8Array([1, 2]), obj: { a: 1 } };
           msg.respond(v[p.slice(2)]);
         } else msg.respond('fine');
         return null;`
      ),
      // discovery prefix: the service answers under PFX instead of $SRV
      svc('sp', SP, { discoveryPrefix: PFX }),
      node('dpfx', {
        mode: 'discover',
        discoveryFilter: SP,
        discoveryPrefix: PFX,
      }),
      node('dnopfx', { mode: 'discover', discoveryFilter: SP }),
      inject('dpfx', 'dpfx', [['payload', '', 'str']]),
      inject('dnopfx', 'dnopfx', [['payload', '', 'str']]),
      // discovery modes
      node('disc', { mode: 'discover', discoveryFilter: S1 }),
      node('ping', { mode: 'ping', discoveryFilter: S1 }),
      node('stats', { mode: 'stats', discoveryFilter: S5 }),
      node('badop', { mode: 'discover' }),
      inject('disc', 'disc', [['payload', '', 'str']]),
      inject('ping', 'ping', [['payload', '', 'str']]),
      inject('ping-s2', 'ping', [['serviceName', S2, 'str']]),
      inject('stats', 'stats', [['payload', '', 'str']]),
      inject('badop', 'badop', [
        ['payload', 'x', 'str'],
        ['operation', 'not-a-real-operation', 'str'],
      ]),
      // group: reset and stats
      node('gstats', { mode: 'stats', discoveryFilter: S3 }),
      inject('gstats', 'gstats', [['payload', '', 'str']]),
      inject('greset', 's3', [['operation', 'reset', 'str']]),
      // manual start/stop
      svc('s4', S4, { autoStart: false }),
      svc('sb', SB, { autoStart: false, serviceVersion: 'not-semver' }),
      inject('start', 's4', [
        ['operation', 'start', 'str'],
        ['topic', 'probe-start', 'str'],
      ]),
      inject('stop', 's4', [['operation', 'stop', 'str']]),
      inject('reset', 's4', [['operation', 'reset', 'str']]),
      inject('start-bad', 'sb', [['operation', 'start', 'str']]),
      // $SRV is reserved
      svc('srv1', SR, { endpointSubject: '$SRV.PING' }),
      svc('srv2', SR, { groupSubject: '$SRV', endpointSubject: 'x' }),
      svc('srv3', S6, { groupSubject: 'orders', endpointSubject: '$SRV.PING' }),
      inject('srv1', 'srv1', [['operation', 'start', 'str']]),
      // health and nats-stats
      node('health', {
        mode: 'health',
        checkOnStart: false,
        periodicCheck: false,
      }),
      node('natsstats', { mode: 'nats-stats', statsType: 'server' }),
      inject('health', 'health', [['operation', 'health', 'str']]),
      inject('ns-conn', 'natsstats', [['statsType', 'connections', 'str']]),
      inject('ns-bad', 'natsstats', [['statsType', 'bogus', 'str']]),
    ];
    const [r1, r2] = await Promise.all([
      red.waitForStatus('n-srv1', reservedText),
      red.waitForStatus('n-srv2', reservedText),
      red.waitForLog(/endpoint subject '\$SRV\.PING' is invalid/),
      red.waitForLog(/endpoint subject '\$SRV\.x' is invalid/),
      running('s1', S1),
      running('s2', S2),
      running('s3', S3),
      running('s5', S5),
      running('sp', SP),
      running('srv3', S6),
      red.deploy(flow),
    ]);
    assert.deepEqual([r1.fill, r2.fill], ['red', 'red']);
    for (const name of [S1, S2, S3, S5]) await ready(name);
  });

  test('request/reply: body decode, output msg, default, custom and group subjects', async () => {
    // JSON bodies become values, anything else stays a string.
    const ask = async (subject, data) =>
      (await nc.request(subject, data, { timeout: 5000 })).json();
    assert.deepEqual(await ask(`${S1}.process`, '{"hello":"world"}'), {
      payload: { hello: 'world' },
      subject: `${S1}.process`,
      service: S1,
      endpoint: 'process',
    });
    const decoded = {};
    for (const [label, data] of [
      ['plain', 'plain text'],
      ['empty', ''],
      ['null', 'null'],
      ['zero', '0'],
      ['false', 'false'],
    ]) {
      decoded[label] = (await ask(`${S1}.process`, data)).payload;
    }
    assert.deepEqual(decoded, {
      plain: 'plain text',
      empty: '',
      null: null,
      zero: 0,
      false: false,
    });
    // endpointSubject replaces the default; the group prefixes the endpoint.
    assert.equal((await ask(custom, '1')).service, S2);
    assert.equal((await ask(`${group}.process`, '1')).service, S3);
    // Neither the default subject of S2 nor the bare endpoint of the group answers.
    for (const subject of [`${S2}.process`, 'process'])
      await assert.rejects(
        nc.request(subject, '1', { timeout: 1000 }),
        e => e.cause instanceof NoRespondersError
      );
  });

  test('respondError JSON contract (R07), respond falsy matrix (D23), and library stats (R59)', async () => {
    const ask = data => nc.request(`${S5}.process`, data, { timeout: 5000 });
    // The node answers with its own JSON body: no Nats-Service-Error headers.
    const bad = await ask('fail');
    const dflt = await ask('fail-default');
    const ok = await ask('go');
    assert.deepEqual(
      [bad, dflt, ok].map(m => [body(m), hdr(m)]),
      [
        ['{"error":"boom","code":"E42"}', null],
        ['{"error":"plain","code":"SERVICE_ERROR"}', null],
        ['fine', null],
      ]
    );
    // What a real requester receives for each respond() value. undefined has no JSON
    // text, so the reply body is empty.
    // BUG(T5): a Buffer and a Uint8Array are JSON-stringified, so a service cannot reply with bytes (D23).
    const replies = {};
    for (const k of respondKinds) replies[k] = body(await ask(`v:${k}`));
    assert.deepEqual(replies, {
      null: 'null',
      undef: '',
      zero: '0',
      false: 'false',
      empty: '',
      buffer: '{"type":"Buffer","data":[98,98]}',
      u8: '{"0":1,"1":2}',
      obj: '{"a":1}',
    });
    // The library counts every request it dispatched, and not the node's error replies.
    const stats = await pass('stats', m => m.operation === 'stats');
    const ep = stats.payload[0].endpoints[0];
    assert.deepEqual(
      [stats.count, stats.payload[0].name, ep.name, ep.num_errors],
      [1, S5, 'process', 0]
    );
    assert.equal(ep.num_requests, 3 + respondKinds.length);
  });

  test('discovery modes: discover, ping, msg.serviceName, stats', async () => {
    const disc = await pass('disc', m => m.operation === 'discover');
    assert.equal(disc.count, 1);
    const [d] = disc.payload;
    assert.deepEqual(
      [d.name, d.version, d.type, d.description, d.metadata],
      [
        S1,
        '1.0.0',
        'io.nats.micro.v1.info_response',
        'echo service',
        { region: 'eu' },
      ]
    );
    assert.deepEqual(
      d.endpoints.map(e => [e.name, e.subject]),
      [['process', `${S1}.process`]]
    );
    const ping = await pass('ping', m => m.operation === 'ping');
    assert.deepEqual(
      ping.payload.map(p => [p.name, p.type]),
      [[S1, 'io.nats.micro.v1.ping_response']]
    );
    // msg.serviceName wins over the configured filter.
    const other = await pass('ping-s2', m => m.operation === 'ping');
    assert.deepEqual(
      other.payload.map(p => p.name),
      [S2]
    );
    const stats = await pass('stats', m => m.operation === 'stats');
    assert.equal(stats.payload[0].type, 'io.nats.micro.v1.stats_response');
    // An unknown operation reaches Catch with the msg.
    const bad = await fire(
      'badop',
      caughtBy('badop', 'Unknown operation: not-a-real-operation')
    );
    assert.equal(bad.payload, 'x'); // the original msg survives into Catch
  });

  test('discovery prefix: the service answers under its prefix, not $SRV (nats.js 3.5.0)', async () => {
    const found = await pass('dpfx', m => m.operation === 'discover');
    assert.deepEqual(
      found.payload.map(s => s.name),
      [SP]
    );
    await noInstance(SP); // nothing under $SRV
    // Without the prefix the node asks $SRV and nothing answers.
    const none = await fire('dnopfx', m => m.error?.source?.id === 'n-dnopfx');
    assert.match(none.error.message, /no responders/i);
  });

  test('group endpoint: only under the group prefix; reset zeroes the library stats', async () => {
    for (let i = 0; i < 3; i++)
      await nc.request(`${group}.process`, '1', { timeout: 5000 });
    const before = await pass('gstats', m => m.operation === 'stats');
    assert.ok(before.payload[0].endpoints[0].num_requests >= 3);
    const reset = await pass('greset', m => m.payload?.operation === 'reset');
    assert.equal(reset.payload.success, true);
    const after = await pass('gstats', m => m.operation === 'stats');
    assert.equal(after.payload[0].endpoints[0].num_requests, 0);
  });

  test('start, stop, reset, and failures through messages', async () => {
    await noInstance(S4); // autoStart is off
    await fire(
      'reset',
      caughtBy('s4', 'Cannot reset - service is not running')
    );
    // done() was called: Complete fires for the node, with the same msg.
    const completed = red.waitForDebug(
      d =>
        d.id === 'dbgc' &&
        d.msg.complete?.source?.id === 'n-s4' &&
        d.msg.topic === 'probe-start' &&
        d.msg.payload?.operation === 'start'
    );
    const [, start] = await Promise.all([
      completed,
      pass('start', m => m.payload?.operation === 'start'),
    ]);
    assert.equal(start.topic, 'probe-start'); // the same msg on the output path
    assert.deepEqual(start.payload, {
      operation: 'start',
      success: true,
      running: true,
    });
    await ready(S4);
    // A second start while running is a warning, not an error, and not a second instance.
    const warned = red.waitForLog(/Service already running/, {
      after: red.lines.length,
    });
    await Promise.all([
      pass('start', m => m.payload?.operation === 'start'),
      warned,
    ]);
    assert.equal((await instances(S4)).length, 1);
    const reset = await pass('reset', m => m.payload?.operation === 'reset');
    assert.equal(reset.payload.success, true);
    const stop = await pass('stop', m => m.payload?.operation === 'stop');
    assert.deepEqual(stop.payload, {
      operation: 'stop',
      success: true,
      running: false,
    });
    await noInstance(S4);
    // A failed start reaches Catch and leaves a red status; the bad service never registers.
    const status = red.waitForStatus(
      'n-sb',
      s => s.fill === 'red' && s.text === 'start failed'
    );
    await Promise.all([
      fire('start-bad', m => m.error?.source?.id === 'n-sb'),
      status,
    ]);
    await noInstance(SB);
  });

  test('$SRV is reserved: a deploy-time error; manual start reaches Catch with a code', async () => {
    // The deploy hook asserted the red status and the log lines. Manual start: Catch gets
    // the code and the status does not repaint.
    const statuses = [];
    const watching = (async () => {
      try {
        await red.waitForStatus(
          'n-srv1',
          st => {
            statuses.push(st.text);
            return false;
          },
          600_000
        );
      } catch {
        // Node-RED stopped: the collector ends with the file.
      }
    })();
    const manual = await fire(
      'srv1',
      m => m.error?.code === 'SERVICE_SUBJECT_RESERVED'
    );
    assert.deepEqual(
      [manual.operation, manual.error.source.id],
      ['start', 'n-srv1']
    );
    // The window runs for 1 s AFTER Catch confirmed the operation ran.
    await sleep(1000); // allow-timer: bounded negative check, no event marks "no repaint"
    assert.deepEqual(statuses, []);
    void watching;
    // The reserved service did not register; the effective subject 'orders.$SRV.PING' is valid.
    await noInstance(SR);
    const info = await nc.request(`$SRV.INFO.${S6}`, '', { timeout: 1000 });
    assert.deepEqual(
      info.json().endpoints.map(e => e.subject),
      ['orders.$SRV.PING']
    );
  });

  test('health and nats-stats modes', async () => {
    const health = await pass('health', m => m.topic === 'nats.health');
    const p = health.payload;
    assert.deepEqual(
      [p.healthy, p.status, typeof p.rtt, p.jetstream],
      [true, 'healthy', 'number', true]
    );
    assert.deepEqual(p.server, {
      name: nc.info.server_name,
      version: nc.info.version,
      id: nc.info.server_id,
    });
    const conn = await pass('ns-conn', m => m.operation === 'nats-stats');
    assert.deepEqual(
      [
        conn.statsType,
        conn.payload.type,
        conn.payload.server_id === nc.info.server_id,
      ],
      ['connections', 'connections', true]
    );
    await fire('ns-bad', caughtBy('natsstats', 'Unknown stats type: bogus'));
  });

  // ---- lifecycle: each case deploys its own flow ----
  describe('lifecycle', () => {
    // phase 'auto': auto-start alone (proves the node auto-starts behind a held connection);
    // phase 'overlap': a manual start arrives while that auto-start still waits (C12).
    for (const phase of ['auto', 'overlap']) {
      test(`an overlapping start (${phase}) creates one service; stop ends discovery (C12)`, async () => {
        const name = `ov${uid()}`;
        const url = new URL(nats.url);
        const held = await gate({
          hostname: url.hostname,
          port: Number(url.port),
        });
        try {
          const flow = [
            ...base(`nats://127.0.0.1:${held.port}`),
            svc('ov', name, {}, ['dbg']),
            inject('ov-start', 'ov', [['operation', 'start', 'str']]),
            inject('ov-stop', 'ov', [['operation', 'stop', 'str']]),
          ];
          const up = running('ov', name);
          up.catch(() => {}); // allow-promise: pre-handled; awaited below
          await red.deploy(flow);
          // A connection attempt is pending at the gate: the auto-start waits on it.
          await held.firstConnection;
          let started;
          if (phase === 'overlap') {
            // The input handler runs on the next tick of the runtime, long before
            // the broker handshake that follows the release below can finish.
            const start = red.waitForDebug(
              d =>
                d.id === 'dbg' &&
                !d.msg.error &&
                d.msg.payload?.operation === 'start'
            );
            await red.inject('i-ov-start');
            held.release();
            [started] = await Promise.all([start, up]);
            assert.deepEqual(started.msg.payload, {
              operation: 'start',
              success: true,
              running: true,
            });
          } else {
            // Without any manual start, only the auto-start can make the status "running".
            held.release();
            await up;
          }
          // Discovery before teardown: exactly one instance answers.
          await ready(name);
          const found = await instances(name);
          assert.deepEqual(
            found.map(i => i.name),
            [name]
          );
          // Stop through a stop message: discovery ends while the connection stays open.
          const stop = await pass(
            'ov-stop',
            m => m.payload?.operation === 'stop'
          );
          assert.equal(stop.payload.running, false);
          await noInstance(name);
        } finally {
          await held.close();
        }
      });
    }

    test('redeploy stops the service; a partial redeploy replaces it with one instance', async () => {
      const name = `rd${uid()}`;
      const flow = version => [
        ...base(),
        svc('rd', name, { serviceVersion: version }, ['dbg']),
      ];
      await Promise.all([running('rd', name), red.deploy(flow('1.0.0'))]);
      await ready(name);
      // Only n-rd changes: type "nodes" restarts just that node.
      await Promise.all([
        running('rd', name),
        red.deploy(flow('2.0.0'), 'nodes'),
      ]);
      await until(async () => {
        const found = await instances(name);
        assert.deepEqual(
          found.map(i => i.version),
          ['2.0.0']
        );
      });
      await red.deploy([]);
      await noInstance(name);
    });

    test('health check answers at once when not connected', async () => {
      await red.deploy([
        ...base(`nats://127.0.0.1:${await deadPort()}`),
        node('hc', { mode: 'health', checkOnStart: false }, ['dbg']),
        inject('hc', 'hc', [['operation', 'health', 'str']]),
      ]);
      const started = performance.now();
      const [{ msg }] = await Promise.all([
        red.waitForDebug(d => d.id === 'dbg' && d.msg.topic === 'nats.health'),
        red.inject('i-hc'),
      ]);
      assert.ok(performance.now() - started < 2000);
      assert.deepEqual(msg.payload, { healthy: false, status: 'disconnected' });
    });

    test('close finishes within the budget against a dead port and a blackhole socket', async () => {
      const hole = await gate({ hostname: '127.0.0.1', port: 1 }); // never released: a blackhole
      try {
        for (const url of [
          `nats://127.0.0.1:${await deadPort()}`,
          `nats://127.0.0.1:${hole.port}`,
        ]) {
          // An auto-starting service and a discovery request both wait for the connection.
          await red.deploy([
            ...base(url),
            svc('cs', `cs${uid()}`, {}, ['dbg']),
            node('cd', { mode: 'discover' }),
            inject('c-disc', 'cd', [['payload', '', 'str']]),
          ]);
          await red.inject('i-c-disc');
          const started = performance.now();
          await red.deploy([]);
          const took = performance.now() - started;
          assert.ok(took < 3000, `${url}: close took ${Math.round(took)} ms`);
        }
      } finally {
        await hole.close();
      }
    });
  });
});
