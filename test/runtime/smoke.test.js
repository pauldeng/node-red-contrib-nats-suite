'use strict';
// publish -> real NATS -> subscribe through a deployed flow in a real
// Node-RED child. Ported from test/smoke.test.js (compose harness).
const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const containerExists = name =>
  execFileSync('docker', ['ps', '-aq', '--filter', `name=^${name}$`], {
    encoding: 'utf8',
  }).trim() !== '';

test('publish -> real NATS -> subscribe round-trip, with connected status', async () => {
  const nats = await startNats();
  let red;
  try {
    red = await startNodeRed({ packageDir: path.resolve(__dirname, '../..') });
    const subject = `test.smoke.${Date.now()}`;
    const probe = `smoke-${Date.now()}`;
    const flow = [
      { id: 'tab', type: 'tab', label: 'smoke' },
      {
        id: 'srv',
        type: 'nats-suite-server',
        server: nats.url,
        authMethod: 'none',
        enableTLS: false,
        tlsRejectUnauthorized: true,
        reconnectTimeWait: 1000,
        timeout: 10000,
        pingInterval: 30000,
        maxPingOut: 3,
        debug: false,
      },
      {
        id: 'inj',
        type: 'inject',
        z: 'tab',
        x: 100,
        y: 100,
        props: [{ p: 'payload' }],
        payload: probe,
        payloadType: 'str',
        once: false,
        wires: [['pub']],
      },
      {
        id: 'pub',
        type: 'nats-suite-publish',
        z: 'tab',
        x: 300,
        y: 100,
        server: 'srv',
        debug: false,
        mode: 'publish',
        dataformat: 'string',
        datapointid: subject,
        outputs: 0,
        wires: [],
      },
      {
        id: 'sub',
        type: 'nats-suite-subscribe',
        z: 'tab',
        x: 100,
        y: 200,
        server: 'srv',
        debug: false,
        dataformat: 'auto',
        datapointid: subject,
        subscriptionMode: 'static',
        queueGroup: '',
        wires: [['dbg']],
      },
      {
        id: 'dbg',
        type: 'debug',
        z: 'tab',
        x: 300,
        y: 200,
        active: true,
        tosidebar: true,
        complete: 'true',
        wires: [],
      },
    ];
    // Register waiters before acting: comms has no replay.
    await Promise.all([
      red.waitForStatus('sub', s => s.fill === 'green'),
      red.deploy(flow),
    ]);
    const [caught] = await Promise.all([
      red.waitForDebug(d => d.msg?.payload === probe),
      red.inject('inj'),
    ]);
    assert.equal(caught.msg.payload, probe);
  } finally {
    try {
      await red?.stop();
    } finally {
      await nats.stop();
    }
  }
  assert.equal(
    containerExists(nats.name),
    false,
    'the NATS container must be removed'
  );
});
