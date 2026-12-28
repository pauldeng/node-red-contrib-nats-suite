'use strict';
// Two nodes in one wire: the result of the first node must not become the
// command of the second, and must not move an irreversible operation to another
// target. Real nodes, real Node-RED, real broker; the server state is the proof.
const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { connect } = require('@nats-io/transport-node');
const { jetstreamManager, AckPolicy } = require('@nats-io/jetstream');
const { Kvm } = require('@nats-io/kv');
const { Objm } = require('@nats-io/obj');
const { startNodeRed } = require('../helpers/node-red');
const { startNats } = require('../helpers/nats');

const packageDir = path.resolve(__dirname, '../..');
const run = randomBytes(4).toString('hex');
const name = tag => `${tag}${run}`;

describe('chained nodes', () => {
  let nats, red, nc, jsm, kvm, objm;

  const SA = name('SA');
  const SB = name('SB');
  const SG = name('SG');
  const KA = name('KA');
  const KB = name('KB');
  const OA = name('OA');
  const OB = name('OB');

  const wire = to => [to.map(t => `n-${t}`)];
  const node = (id, type, config, to = ['dbg']) => ({
    id: `n-${id}`,
    type,
    z: 'tab',
    server: 'srv',
    debug: false,
    ...config,
    wires: wire(to),
  });
  const debug = id => ({
    id,
    type: 'debug',
    z: 'tab',
    active: true,
    tosidebar: true,
    complete: 'true',
    wires: [],
  });
  const inject = (id, to, props) => ({
    id: `i-${id}`,
    type: 'inject',
    z: 'tab',
    props: Object.entries(props).map(([p, v]) => ({ p, v, vt: 'str' })),
    once: false,
    wires: wire([to]),
  });
  const kvPut = (id, bucket, config = {}, to) =>
    node(
      id,
      'nats-suite-kv-put',
      {
        bucket,
        operation: 'put',
        keyFrom: 'msg',
        valueFrom: 'payload',
        stringifyJSON: true,
        ...config,
      },
      to
    );
  const kvGet = (id, bucket, to) =>
    node(
      id,
      'nats-suite-kv-get',
      { bucket, mode: 'get', keyFrom: 'msg', parseJSON: false },
      to
    );
  const objPut = (id, bucket, config = {}, to) =>
    node(
      id,
      'nats-suite-object-put',
      {
        bucket,
        operation: 'put',
        nameFrom: 'msg',
        dataFrom: 'payload',
        ...config,
      },
      to
    );
  const publisher = (id, streamName, config = {}, to) =>
    node(
      id,
      'nats-suite-stream-publisher',
      {
        streamName,
        operation: 'publish',
        defaultSubject: `${streamName}.x`,
        createOnInit: false,
        scheduleType: 'none',
        ...config,
      },
      to
    );
  const consumer = (id, config, to) =>
    node(
      id,
      'nats-suite-stream-consumer',
      { useDirectGet: false, ...config },
      to
    );

  const flow = () => [
    { id: 'tab', type: 'tab', label: 'chain' },
    {
      id: 'srv',
      type: 'nats-suite-server',
      authMethod: 'none',
      enableTLS: false,
      server: nats.url,
    },
    { ...debug('n-dbg') },
    debug('dbgc'),
    {
      id: 'n-catch',
      type: 'catch',
      z: 'tab',
      scope: null,
      uncaught: false,
      wires: [['dbgc']],
    },

    // a. kv get -> kv put, kv put -> kv get
    kvGet('get-put', KA, ['put-after-get']),
    kvPut('put-after-get', KA),
    kvPut('put-get', KA, {}, ['get-after-put']),
    kvGet('get-after-put', KA),
    inject('get-put', 'get-put', { key: 'k' }),
    inject('put-get', 'put-get', { key: 'k2', payload: 'two' }),

    // b. object get -> object put (delete)
    node(
      'oget',
      'nats-suite-object-get',
      { bucket: OA, operation: 'get', nameFrom: 'msg' },
      ['odel']
    ),
    objPut('odel', OA, { operation: 'delete' }),
    inject('odel', 'oget', { objectName: 'gone' }),

    // c. stream publish SA -> purge SB / delete SB
    publisher('pub-purge', SA, {}, ['purge-sb']),
    publisher('purge-sb', SB, { operation: 'purge' }),
    publisher('pub-delete', SA, {}, ['delete-sb']),
    publisher('delete-sb', SB, { operation: 'delete' }),
    publisher('pub-cpurge', SA, {}, ['cpurge-sb']),
    consumer('cpurge-sb', {
      streamName: SB,
      consumerName: 'c',
      operation: 'purge',
    }),
    inject('purge', 'pub-purge', { payload: 'p' }),
    inject('delete', 'pub-delete', { payload: 'd' }),
    inject('cpurge', 'pub-cpurge', { payload: 'c' }),

    // d. kv put A -> bucket-delete B
    kvPut('put-a', KA, {}, ['drop-b']),
    kvPut('drop-b', KB, { operation: 'bucket-delete' }),
    inject('drop', 'put-a', { key: 'd', payload: 'v' }),

    // consumer delete with another stream or another consumer in msg
    consumer('cdel', {
      streamName: SB,
      consumerName: 'c',
      operation: 'delete',
    }),
    inject('cdel-stream', 'cdel', { stream: SA }),
    inject('cdel-consumer', 'cdel', { consumer: 'other' }),

    // object put A -> seal B / bucket-delete B
    objPut('oput-seal', OA, {}, ['seal-b']),
    objPut('seal-b', OB, { operation: 'seal' }),
    objPut('oput-drop', OA, {}, ['odrop-b']),
    objPut('odrop-b', OB, { operation: 'bucket-delete' }),
    inject('seal', 'oput-seal', { objectName: 's', payload: 'x' }),
    inject('odrop', 'oput-drop', { objectName: 's', payload: 'x' }),

    // bucket list label -> kv put; get-message -> kv put
    kvPut('blist', KA, { operation: 'bucket-list' }, ['put-after-list']),
    kvPut('put-after-list', KA),
    inject('blist', 'blist', { key: 'listed' }),
    consumer(
      'gm',
      { streamName: SG, consumerName: 'c', operation: 'get-message' },
      ['put-after-gm']
    ),
    kvPut('put-after-gm', KA),
    inject('gm', 'gm', { key: 'gm', lastBySubject: `${SG}.gm` }),

    // the dialog defaults and an empty bucket mean "no name chosen"
    publisher('purge-def', 'default-stream', { operation: 'purge' }),
    consumer('cdel-def', {
      streamName: 'default-stream',
      consumerName: 'default-consumer',
      operation: 'delete',
    }),
    kvPut('drop-any', '', { operation: 'bucket-delete' }),
    inject('purge-def', 'purge-def', { stream: name('SD') }),
    inject('cdel-def', 'cdel-def', { stream: name('SD'), consumer: 'c' }),
    inject('drop-any', 'drop-any', { bucket: name('KD') }),
  ];

  before(async () => {
    nats = await startNats();
    nc = await connect({ servers: nats.url });
    jsm = await jetstreamManager(nc);
    kvm = new Kvm(nc);
    objm = new Objm(nc);
    for (const stream of [SA, SB, SG, name('SD')]) {
      await jsm.streams.add({ name: stream, subjects: [`${stream}.>`] });
      await jsm.consumers.add(stream, {
        durable_name: 'c',
        ack_policy: AckPolicy.Explicit,
      });
      await nc.request(`${stream}.seed`, 'seed');
    }
    await nc.request(`${SG}.gm`, 'from-stream');
    for (const bucket of [KA, KB, name('KD')]) {
      await (await kvm.create(bucket)).put('k', 'one');
    }
    for (const bucket of [OA, OB]) {
      const os = await objm.create(bucket);
      await os.putBlob({ name: 'gone' }, Buffer.from('data'));
    }
    red = await startNodeRed({ packageDir });
    await red.deploy(flow());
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

  // Inject and return the first msg that the flow or the Catch node reports.
  const fire = async id => {
    const [seen] = await Promise.all([
      red.waitForDebug(d => d.id === 'n-dbg' || d.id === 'dbgc'),
      red.inject(`i-${id}`),
    ]);
    return seen.msg;
  };
  const ok = async id => {
    const msg = await fire(id);
    assert.equal(msg.error, undefined);
    return msg;
  };
  const mismatch = async (id, source, ...names) => {
    const { error } = await fire(id);
    assert.equal(error?.code, 'TARGET_MISMATCH', error?.message ?? 'no error');
    assert.equal(error.source.id, `n-${source}`);
    for (const n of names) assert.match(error.message, new RegExp(n));
  };
  const holds = async (stream, subject) => {
    const m = await jsm.streams.getMessage(stream, {
      last_by_subj: `${stream}.${subject}`,
    });
    assert.ok(m, `${stream} lost ${subject}`);
  };
  const value = async (bucket, key) =>
    (await (await kvm.open(bucket)).get(key))?.string();

  test('kv get -> kv put writes the value again', async () => {
    await ok('get-put');
    const entry = await (await kvm.open(KA)).get('k');
    assert.equal(entry.string(), 'one');
    assert.equal(entry.operation, 'PUT');
    assert.ok(entry.revision > 1);
  });

  test('kv put -> kv get reads the value', async () => {
    assert.equal((await ok('put-get')).payload, 'two');
  });

  test('object get -> object put (delete) deletes the object', async () => {
    await ok('odel');
    const info = await (await objm.open(OA)).info('gone');
    assert.ok(!info || info.deleted, 'the object is still there');
  });

  for (const [id, source] of [
    ['purge', 'purge-sb'],
    ['delete', 'delete-sb'],
    ['cpurge', 'cpurge-sb'],
  ]) {
    test(`publish to SA -> ${source}: nothing changes`, async () => {
      await mismatch(id, source, SA, SB);
      await holds(SA, 'seed');
      await holds(SB, 'seed');
    });
  }

  test('kv put to A -> bucket-delete B: both buckets stay', async () => {
    await mismatch('drop', 'drop-b', KA, KB);
    assert.equal(await value(KA, 'd'), 'v');
    assert.equal(await value(KB, 'k'), 'one');
  });

  test('consumer delete with another stream or consumer: it stays', async () => {
    await mismatch('cdel-stream', 'cdel', SA, SB);
    await mismatch('cdel-consumer', 'cdel', 'other');
    await jsm.consumers.info(SA, 'c');
    await jsm.consumers.info(SB, 'c');
  });

  test('object put to A -> seal B or delete B: nothing changes', async () => {
    await mismatch('seal', 'seal-b', OA, OB);
    await mismatch('odrop', 'odrop-b', OA, OB);
    for (const bucket of [OA, OB]) {
      const os = await objm.open(bucket);
      assert.equal((await os.status()).sealed, false);
    }
  });

  test('a list result -> kv put uses the dialog', async () => {
    await ok('blist');
    assert.ok(await value(KA, 'listed'));
  });

  test('get-message -> kv put stores the message', async () => {
    await ok('gm');
    assert.equal(await value(KA, 'gm'), 'from-stream');
  });

  test('the message target works over a dialog default', async () => {
    const SD = name('SD');
    await ok('purge-def');
    assert.equal((await jsm.streams.info(SD)).state.messages, 0);
    await ok('cdel-def');
    await assert.rejects(jsm.consumers.info(SD, 'c'));
    await ok('drop-any');
    await assert.rejects(jsm.streams.info(`KV_${name('KD')}`));
  });
});
