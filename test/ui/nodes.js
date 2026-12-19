'use strict';
// One row per dialog: a minimal flow node (absent props, as a 1.0.1 flow without them), the
// fields the regression spec edits, and the legacy fixture holding a 1.0.1 node of that type.
const SRV = {
  id: 'srv1',
  type: 'nats-suite-server',
  server: 'nats://localhost:4222',
  authMethod: 'none',
};
const P = 'nats-suite-';
// edit: [input id suffix, value]; the name field is always edited too.
const NODES = [
  {
    type: 'publish',
    props: {},
    edit: [['datapointid', 'orders.new']],
    legacy: ['01-publish-subscribe', 'publish-basic'],
  },
  {
    type: 'subscribe',
    props: { subscriptionMode: 'static' },
    edit: [['datapointid', 'orders.>']],
    legacy: ['01-publish-subscribe', 'subscribe-auto'],
  },
  {
    type: 'kv-get',
    props: { mode: 'get' },
    edit: [['bucket', 'cfg']],
    legacy: ['03-kv-store', 'kv-get'],
  },
  {
    type: 'kv-put',
    props: { operation: 'put' },
    edit: [['bucket', 'cfg']],
    legacy: ['03-kv-store', 'kv-put'],
  },
  {
    type: 'object-get',
    props: { operation: 'get' },
    edit: [['bucket', 'files']],
    legacy: ['04-object-store', 'object-get'],
  },
  {
    type: 'object-put',
    props: { operation: 'put' },
    edit: [['bucket', 'files']],
    legacy: ['04-object-store', 'object-put'],
  },
  {
    type: 'service',
    props: { mode: 'service' },
    edit: [['serviceName', 'echo']],
    legacy: ['05-service', 'service-echo'],
  },
  {
    type: 'stream-publisher',
    props: { operation: 'publish' },
    edit: [
      ['streamName', 'ORDERS'],
      ['defaultSubject', 'orders.new'],
    ],
    legacy: ['02-jetstream', 'stream-publisher'],
  },
  {
    type: 'stream-consumer',
    props: { operation: 'consume' },
    edit: [
      ['streamName', 'ORDERS'],
      ['consumerName', 'worker'],
    ],
    legacy: ['02-jetstream', 'stream-consumer'],
  },
  // no 1.0.1 fixture holds a server-pool node: a frozen 1.0.1-shaped flow, non-default operation
  {
    type: 'server-pool',
    props: { operation: 'get-servers' },
    edit: [['operation', 'set-servers']],
    legacy: null,
    legacyFlow: [
      { id: 'f1', type: 'tab', label: 'legacy' },
      {
        id: 'srv1',
        type: 'nats-suite-server',
        server: 'nats://localhost:4222',
        authMethod: 'none',
      },
      {
        id: 'sp1',
        type: 'nats-suite-server-pool',
        z: 'f1',
        name: 'Pool',
        server: 'srv1',
        operation: 'set-servers',
        reconnectAfterSet: true,
        wires: [[]],
      },
    ],
  },
].map(n => ({ ...n, type: P + n.type, id: 'n1' }));

const flow = n => [
  { id: 'f1', type: 'tab', label: 'ui' },
  SRV,
  {
    ...n.props,
    id: n.id,
    type: n.type,
    z: 'f1',
    server: 'srv1',
    wires: n.type.endsWith('server-pool') ? [[]] : undefined,
  },
];
module.exports = { NODES, SRV, flow };
