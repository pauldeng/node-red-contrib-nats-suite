'use strict';
// Broker outage lifecycle on one deployed flow, with no redeploy: cold start,
// status per node type, core and JetStream delivery after recovery, bounded
// close. docker stop/start keeps the fixed port. The repeated-outage case is
// slow, so it runs only with LOCAL_TIER=1; CI keeps one outage cycle.
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { execFile } = require('node:child_process');
const { promisify } = require('node:util');
const { setTimeout: sleep } = require('node:timers/promises');
const { connect } = require('@nats-io/transport-node');
const { jetstreamManager } = require('@nats-io/jetstream');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const docker = promisify(execFile);
const BOUND_MS = 10_000;
const local = process.env.LOCAL_TIER === '1' ? false : 'local tier only';
const id = Date.now().toString(36);
const stream = `rc-${id}`;
const jsSubject = `rc.js.${id}`;
const coreSubject = `rc.core.${id}`;
const pubSubject = `rc.pub.${id}`;
const types = ['pub', 'sub', 'spub', 'scon'];
const dbg = n => ({
  id: n,
  type: 'debug',
  z: 'tab',
  active: true,
  complete: 'true',
  wires: [],
});
const inj = (n, to) => ({
  id: n,
  type: 'inject',
  z: 'tab',
  props: [{ p: 'payload' }],
  payload: '',
  payloadType: 'date',
  wires: [[to]],
});

describe('reconnect', () => {
  let nats, red;
  before(async () => {
    nats = await startNats({ fixedPort: true });
    // The consumer does not retry when the stream is missing at first connect.
    const nc = await connect({ servers: nats.url });
    try {
      await (
        await jetstreamManager(nc)
      ).streams.add({ name: stream, subjects: [jsSubject] });
    } finally {
      await nc.close();
    }
    red = await startNodeRed({ packageDir: path.resolve(__dirname, '../..') });
  });
  after(async () => {
    try {
      await red?.stop();
    } finally {
      await nats?.stop();
    }
  });

  const makeFlow = () => [
    { id: 'tab', type: 'tab', label: 'reconnect' },
    {
      id: 'srv',
      type: 'nats-suite-server',
      server: nats.url,
      authMethod: 'none',
      reconnectTimeWait: 500,
    },
    {
      id: 'pub',
      type: 'nats-suite-publish',
      z: 'tab',
      server: 'srv',
      mode: 'publish',
      dataformat: 'string',
      datapointid: pubSubject,
      wires: [],
    },
    {
      id: 'sub',
      type: 'nats-suite-subscribe',
      z: 'tab',
      server: 'srv',
      dataformat: 'auto',
      datapointid: coreSubject,
      subscriptionMode: 'static',
      queueGroup: '',
      wires: [['d-sub']],
    },
    {
      id: 'spub',
      type: 'nats-suite-stream-publisher',
      z: 'tab',
      server: 'srv',
      streamName: stream,
      subjectPattern: jsSubject,
      defaultSubject: jsSubject,
      retention: 'limits',
      maxMessages: -1,
      maxAge: '24h',
      maxBytes: -1,
      duplicateWindow: '2m',
      storage: 'file',
      replicas: 1,
      operation: 'publish',
      createOnInit: true,
      wires: [['d-spub']],
    },
    {
      id: 'scon',
      type: 'nats-suite-stream-consumer',
      z: 'tab',
      server: 'srv',
      streamName: stream,
      consumerName: `rc-con-${id}`,
      createOnInit: true,
      filterSubject: jsSubject,
      // 'none': the debug snapshot cannot ack, so nothing is redelivered.
      ackPolicy: 'none',
      deliverPolicy: 'all',
      ackWait: '30s',
      maxDeliver: 5,
      maxAckPending: 1000,
      batchSize: 1,
      maxWait: 2000,
      operation: 'consume',
      dataformat: 'auto',
      wires: [['d-scon']],
    },
    dbg('d-sub'),
    dbg('d-spub'),
    dbg('d-scon'),
    inj('i-pub', 'pub'),
    inj('i-spub', 'spub'),
    inj('i-scon', 'scon'),
  ];

  const statuses = (match, ms) =>
    Promise.all(types.map(n => red.waitForStatus(n, match, ms)));
  const bounded = async (promise, what) => {
    const t0 = Date.now();
    await promise;
    assert.ok(Date.now() - t0 < BOUND_MS, `${what} must be bounded`);
  };
  const down = () => docker('docker', ['stop', '-t', '1', nats.name]);
  // Another process can take the fixed host port while the container is stopped (C8): retry a few times.
  const up = async () => {
    for (let attempt = 0; ; attempt++) {
      try {
        return await docker('docker', ['start', nats.name]);
      } catch (err) {
        const conflict = /already allocated|address already in use/.test(
          err.stderr ?? ''
        );
        if (!conflict || attempt >= 4) throw err;
        await sleep(500); // allow-timer: pacing between bounded start retries on a port conflict
      }
    }
  };

  // Core publish, the old subscription, and a durable JetStream round trip.
  async function delivers(label) {
    const nc = await connect({ servers: nats.url });
    try {
      // timeout: the iterator throws if the publish never arrives.
      const sub = nc.subscribe(pubSubject, { max: 1, timeout: 10_000 });
      await nc.flush();
      const got = (async () => {
        for await (const m of sub) return m.string();
      })();
      await red.inject('i-pub');
      assert.ok(await got, `${label}: publish must reach NATS`);
      const [m] = await Promise.all([
        red.waitForDebug(
          d => d.id === 'd-sub' && d.msg?.payload === `${label}-core`
        ),
        (async () => {
          nc.publish(coreSubject, `${label}-core`);
          await nc.flush();
        })(),
      ]);
      assert.ok(m);
    } finally {
      await nc.close();
    }
    const [pub] = await Promise.all([
      red.waitForDebug(d => d.id === 'd-spub' && d.msg?.published === true),
      red.inject('i-spub'),
    ]);
    const [con] = await Promise.all([
      red.waitForDebug(d => d.id === 'd-scon'),
      red.inject('i-scon'),
    ]);
    assert.equal(con.msg.payload, pub.msg.payload, `${label}: JetStream`);
  }

  test('close of a pending first dial is bounded', async () => {
    await down();
    try {
      await red.deploy(makeFlow().slice(0, 2));
      await bounded(red.deploy([]), 'pending-dial close');
    } finally {
      await up();
    }
  });

  test('cold start with the broker down, then recovery without redeploy', async () => {
    await down();
    const red1 = statuses(s => s.fill === 'red' && s.shape === 'ring', 20_000);
    await red.deploy(makeFlow());
    await red1;
    await red.api('GET', '/flows'); // the runtime stays up
    const green = statuses(s => s.fill === 'green', 45_000);
    await up();
    await green;
    await delivers('cold');
  });

  test('one outage: every node type leaves green, returns, and delivers', async () => {
    const left = statuses(
      s => s.fill !== 'green' && s.shape === 'ring',
      10_000
    );
    const back = statuses(s => s.fill === 'green', 45_000);
    await down();
    await left;
    await up();
    await back;
    await delivers('cycle1');
  });

  test(
    'repeated outages keep no extra connections; close while down is bounded',
    { skip: local },
    async () => {
      const base = await nats.connections();
      for (let i = 2; i <= 4; i++) {
        const back = statuses(s => s.fill === 'green', 45_000);
        await down();
        await up();
        await back;
        await delivers(`cycle${i}`);
      }
      assert.ok((await nats.connections()) <= base + 1, 'connections grew');
      await down();
      await bounded(red.deploy([]), 'close while disconnected');
      assert.ok(
        !red.lines.some(l => /unhandled/i.test(l)),
        'no unhandled rejection'
      );
    }
  );
});
