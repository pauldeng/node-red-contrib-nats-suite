# @pauldeng/node-red-contrib-nats-suite

[![npm version](https://img.shields.io/npm/v/@pauldeng/node-red-contrib-nats-suite.svg)](https://www.npmjs.com/package/@pauldeng/node-red-contrib-nats-suite)
[![npm downloads](https://img.shields.io/npm/dm/@pauldeng/node-red-contrib-nats-suite.svg)](https://www.npmjs.com/package/@pauldeng/node-red-contrib-nats-suite)
[![CI](https://github.com/pauldeng/node-red-contrib-nats-suite/actions/workflows/ci.yml/badge.svg)](https://github.com/pauldeng/node-red-contrib-nats-suite/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Node-RED nodes for [NATS](https://nats.io). The nodes work with any NATS server.
They cover core NATS, JetStream, the key-value store, the object store, and the
Service API.

## Install

In the Node-RED editor, open **Menu → Manage palette → Install**. Search for
`@pauldeng/node-red-contrib-nats-suite`. Click **Install**.

Or install it from the command line, then restart Node-RED:

```bash
cd ~/.node-red
npm install @pauldeng/node-red-contrib-nats-suite
```

This is a new package. It is not an update of the unscoped
`node-red-contrib-nats-suite`.

Upgrading from 1.x? Read [docs/MIGRATION.md](docs/MIGRATION.md).

## Quick start

The package does not start a NATS server. Start your own:

```bash
docker run -p 4222:4222 nats:2.15.4 -js
```

Then:

1. Drag a **nats subscribe** node and a **nats publish** node onto a flow.
2. Open one node. Click the pencil next to **Server**. Enter `nats://localhost:4222`. Click **Add**.
3. Set the same **Subject** on both nodes, for example `hello`.
4. Wire an **inject** node to **nats publish**. Wire **nats subscribe** to a **debug** node.
5. Deploy. Click the inject button.

Import the flows in [examples/](examples/) for more.

## Nodes

Each node has a help tab in the editor. The help holds all options.

| Node                          | Use                                                       |
| ----------------------------- | --------------------------------------------------------- |
| `nats-suite-server`           | Connection settings (config node). All other nodes use it |
| `nats-suite-server-pool`      | Read or replace the server list of a connection           |
| `nats-suite-publish`          | Publish, request and reply, request many                  |
| `nats-suite-subscribe`        | Subscribe to a subject, with queue groups                 |
| `nats-suite-stream-publisher` | Publish to a JetStream stream and manage streams          |
| `nats-suite-stream-consumer`  | Pull from a consumer and manage consumers                 |
| `nats-suite-kv-get`           | Read, list and watch key-value data                       |
| `nats-suite-kv-put`           | Write and delete key-value data, manage buckets           |
| `nats-suite-object-get`       | Read, list and watch objects                              |
| `nats-suite-object-put`       | Upload, delete and link objects, manage buckets           |
| `nats-suite-service`          | Run a service, discover services, check health            |

New in 2.0.0: message counters, consumer reset, batch get, and more. See
[docs/FEATURES.md](docs/FEATURES.md).

## Supported versions

| Part        | Version                                                |
| ----------- | ------------------------------------------------------ |
| Node.js     | 24 or later (tested on 24 and 26)                      |
| Node-RED    | 5.0 or later                                           |
| nats-server | 2.14 or later (tested on 2.14.11 and 2.15.4)           |
| JetStream   | Enable it for stream, key-value and object-store nodes |

Some features need a newer server. Each help text names the version.

## Security

- Give each Node-RED connection a NATS user with only the permissions it needs.
- Put credentials in the credential fields. The server node rejects a URL with
  user info (`nats://user:pass@host`).
- Use TLS on any network you do not trust. Keep **Verify Server Certificate** on.

Read [SECURITY.md](SECURITY.md) for the full list and how to report a problem.

## References

- [NATS concepts](https://docs.nats.io/nats-concepts/overview)
- [NATS authentication and authorization](https://docs.nats.io/running-a-nats-service/configuration/securing_nats/auth_intro)
- [nats.js documentation](https://github.com/nats-io/nats.js)
- [nats-server releases](https://github.com/nats-io/nats-server/releases)
- [Node-RED documentation](https://nodered.org/docs/)

## Help

- Report a bug: [GitHub issues](https://github.com/pauldeng/node-red-contrib-nats-suite/issues).
- Ask the NATS community: [nats.io/community](https://nats.io/community/).

## License

MIT. See [LICENSE](LICENSE). Maintained by [Paul Deng](https://github.com/pauldeng).
Created by blanpa.
