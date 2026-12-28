# Changelog

<!-- markdownlint-disable MD024 -->

## 2.0.1 – 2026-12-29

### Fixed

- You can wire one node to the next. A node no longer reads the result label in `msg.operation` (for example `GET` or `PUT`) as a command. It uses the operation in its dialog.
- When a node names its own stream, consumer or bucket, a message from an earlier node can no longer move a delete, purge or seal to a different one.

### Changed

- All result labels in `msg.operation` are now in capitals: `BUCKET-LIST`, `LIST`, `BATCH-PUBLISH`, `GET-MESSAGE`, `GET-BATCH`, `LAST-FOR`, `NATS-STATS`, `DISCOVER`, `STATS` and `PING`. If your flow compares these values, change the comparison. Commands stay in lowercase.
- Stream delete, stream purge, consumer delete, bucket delete and bucket seal now stop with the error `TARGET_MISMATCH` if `msg.stream`, `msg.consumer` or `msg.bucket` names a different target than the node. Nothing changes on the server. Delete the property before the node, or set the node name to its default (`default-stream`, `default-consumer` or an empty bucket).

## 2.0.0 – 2026-12-20

Version 2.0.0 removes the server manager node, simplifies every node, and adds
new NATS features. It needs Node.js 24 and nats-server 2.14 or later. Read
[docs/MIGRATION.md](docs/MIGRATION.md) before you upgrade.

### Breaking

- `nats-suite-server-manager` is removed. Run `nats-suite-server` against your own `nats-server`.
- Node.js 24 or later is required.
- A server URL with user info (`user:pass@` or `token@`) is rejected. The node turns red with `URL has credentials`. `server-pool` `set-servers` rejects the whole list (`URL_HAS_CREDENTIALS`). Rotate a credential that was in a shared URL.
- The per-node "Debug logging" checkbox is removed. The server node has one checkbox for all its nodes.
- Status texts follow one list: "connected", "running", "watching", "connecting", "disconnected", "paused", "error: reason".
- `stream-consumer`: Pinned client priority is removed. A node set to it shows `error: pinned not supported`.
- `stream-consumer`: `create` no longer reads `msg.deliverSubject` (push consumers).
- `publish`: "Publish on timeout" (`requestFallbackToPublish`, `msg.fallback`) is removed. A request timeout is always `TIMEOUT`.
- `kv-get`, `object-get`: they only open an existing bucket. A missing bucket is `BUCKET_NOT_FOUND`. The bucket settings are removed from both nodes. `kv-put` and `object-put` `bucket-info`, `bucket-delete` and `seal` also fail on a missing bucket.
- `stream-publisher`: `update-subjects` is removed. Use `update` with `msg.subjects`.
- `server-pool`: "Reconnect after set" and `msg.reconnectAfterSet` are removed.
- `service` Health check: `msg.payload` is `{healthy, status, rtt, server, jetstream}`. `msg.status`, the self-test, throughput, `summary`, alerts and thresholds are removed.
- Error codes: `publish` no responders is `NO_RESPONDERS` (was `REQUEST_FAILED`).
- `server`: a TLS file (CA, certificate, key) that cannot be read stops the connection with the status "TLS file error". Before, the node skipped it.
- `object-get`: the Advanced tab is removed.

### Added

- Modern editor dialogs for every node: tabs, one label for each concept, help in the sidebar.
- `stream-publisher`: counter streams and "Increment counter" (nats-server 2.12), delete marker TTL, republish, subject transform, metadata, consumer limits, mirror and sources.
- `publish` Request many: optional "First reply" timeout and "Quiet time".
- `service`: optional discovery "Prefix" (empty means `$SRV`).
- `kv-put`: "Value TTL" for `create` and "Marker TTL" for the bucket.
- `stream-consumer`: "Reset consumer" (2.14), "Get batch" and "Last for subjects" (2.11).
- `kv-get`, `object-get`: a watch on a missing bucket shows "waiting for bucket" and retries every 5 seconds.
- `server`: a failed connect logs the reason once.
- Example flows in `examples/` create their bucket on deploy.

### Fixed

- A burst of messages before a bucket or stream is ready opens it once.
- Header names such as `__proto__` and `constructor` are plain names on every path. An array header value is sent as several values. Several received values arrive as an array.
- `stream-publisher` drops `Nats-Stream-Source`, so nats-server 2.15 accepts a forwarded message.
- An object-store watch event with headers no longer stops the watcher.
- "Create stream if missing" now uses the Discard setting (it always used `old`).
- `stream-consumer`: the pending count updates on every message.
- `service`: a flow saved before the Discovery filter existed no longer uses `serviceName` as the filter.
- `msg` overrides are capped: Request many wait and stall 60000 ms, count 10000; consumer batch size 10000 and `expires` 60000 ms.
- No node starts a child process or writes a file.
- `kv get`: **History limit** now keeps the most recent revisions. Before, it kept the oldest ones, so a limit of 1 returned the first value ever written.
- `object get` holds one copy of the object in memory, not two.

### Limits

- `stream-consumer` has no Pinned client priority. nats.js 3.5.0 does not keep the pin across pulls.
- NATS Streaming and push consumers are not supported.

### Verification

- Runtime tests pass on nats-server 2.15.4 and 2.14.11.
- CI runs on Node.js 24 and 26.
- Editor tests run on Node-RED 5.0.
- CI enforces coverage floors: 90% lines and 80% branches.

## 1.0.1 – Release and CI hardening

- Fixed CI's embedded NATS server startup on clean runners.
- Corrected server-pool reconnection coverage against the embedded broker.
- Raised the Node.js floor to `>= 22.13` for the latest ESLint toolchain.

## 1.0.0 – First public release as `@pauldeng/node-red-contrib-nats-suite`

First npm publication of this fork. Modular `@nats-io/*` 3.4.0 client; Node-RED `>= 5.0` and Node.js `>= 22.13`. Maintained by Paul Deng at [github.com/pauldeng/node-red-contrib-nats-suite](https://github.com/pauldeng/node-red-contrib-nats-suite). Originally created by blanpa. Later releases publish from GitHub Actions via npm trusted publishing (OIDC + provenance).

---

## 0.2.2 – NKey-Only Authentication Fix

> Note: version `0.2.1` was published to npm directly without a corresponding commit on `main`. This release continues from `0.2.0` on `main` and skips `0.2.1` to avoid version drift.

### Bug Fixes

**NATS Server (`nats-suite-server`)**

- Fixed broken NKey-only authentication (#14, fixes #15):
  - Resolved duplicate HTML element ID `node-config-input-nkeySeed` shared between the JWT and NKey-only sections, which caused the seed value entered in the NKey-only form to never be persisted by Node-RED.
  - The two NKey seed fields are now kept in sync via jQuery so the value entered in either section ends up in the credential store.
  - Replaced incorrect use of `credsAuthenticator` with `nkeyAuthenticator` for the NKey-only authentication path (`credsAuthenticator` is only valid for combined JWT + NKey credentials files).
  - Added a clear error message when `authMethod` is `nkey` but no NKey seed is configured.

### Credits

- Thanks to @cfedersp for reporting (#15) and contributing the fix (#14).

---

## 0.0.5 – Stream Consumer Enhancements & Documentation

### New Features

**Stream Consumer (`nats-suite-stream-consumer`)**

- **Create on Init option**: New `createOnInit` setting to control whether a consumer is automatically created on node initialization
- **Output data format**: Configurable output format and debug logging for consumed messages
- **Flow control UI**: Improved UI with idle status indicator for better visibility of consumer state
- **Consumer config visibility**: Refactored UI to show/hide consumer configuration options based on context

**Stream Publisher (`nats-suite-stream-publisher`)**

- **Create on Init option**: New `createOnInit` setting to control whether a stream is automatically created on node initialization

#### NATS Feature Coverage Documentation

- Added comprehensive NATS Feature Coverage section to README
- Detailed feature matrix for all NATS areas:
  - Core NATS (17 features documented)
  - JetStream (25 features documented)
  - KV Store (16 features documented)
  - Object Store (13 features documented)
  - Services API (8 features documented)
  - Server Management (8 features documented)
- Coverage summary with implementation percentages
- Clear status indicators (✅ Complete, 🔧 In Development, 🔄 Partial, ❌ Not Implemented)
- Roadmap for planned features

### Improvements

- `nats-memory-server` moved from `dependencies` to `optionalDependencies` – no longer required for installation
- Added contributors to `package.json`
- Added npm downloads and Node.js version badges to README

### Documentation

- All documentation files are now in English
- Added legend explaining status symbols
- Added feature-to-node mapping for easy reference
- Improved structure and readability of README
- Updated test cases in `TEST-CASES.md`

### CI/CD

- Added workflow to create GitHub issues from TODO comments
- Simplified todo-workflow by removing unused steps and permissions
- Refactored `.npmignore` and updated `package.json` for development environment

---

## 0.0.3 – Stability & Bug Fixes

### Improvements

- Improved connection handling stability
- Better error messages for common issues
- Enhanced debug logging across all nodes

### Bug Fixes

- Fixed edge cases in KV Store watch operation
- Improved Stream Consumer message acknowledgment handling
- Fixed status display inconsistencies

---

## 0.0.2 – Server Manager Enhancements

### New Features

**Server Manager (`nats-suite-server-manager`)**

- **External Config File Support**: Use a mounted `.conf` file instead of generating config from UI settings
- **WebSocket Support**: Enable WebSocket connections for browser-based clients (configurable port)
- **TLS/SSL Encryption**: Full TLS support with certificate, key, and CA file configuration
- **Authentication**: Token-based or username/password authentication for the embedded server
- **Max File Store**: Configure JetStream file storage limits
- **Improved Status Display**: Shows startup phases (initializing → starting → running)
- **Debug Logging Options**: Enable NATS server debug (`-D`) and trace (`-V`) modes from UI
- **Simplified Command API**: Use `msg.command` instead of `msg.payload.command`

#### Pre-built Binaries

- Included NATS server binaries v2.12.2 for Linux (AMD64 and ARM64)
- Custom binary path support for mounting your own nats-server

#### Example Configs

- Added an embedded-server config file as example configuration for the server manager

### Improvements

- Config sections hide automatically when using external config file
- Better port detection from external config files
- Connection verification before marking server as "running"
- Removed "NEW" badges from stabilized features

### Bug Fixes

- Fixed `credentials: null` in Leaf Node configuration
- Fixed `node.serverType` undefined in stop payload
- Fixed repeated status updates during stdout processing

---

## 0.0.1 – Initial preview

- Initial public release of `node-red-contrib-nats-suite`.
- Core NATS nodes: `nats-suite-server`, `nats-suite-publish`, `nats-suite-subscribe`.
- JetStream nodes: `nats-suite-stream-publisher`, `nats-suite-stream-consumer` (including stream/consumer management operations).
- Key-Value Store nodes: `nats-suite-kv-get`, `nats-suite-kv-put`.
- Object Store nodes (dev): `nats-suite-object-put`, `nats-suite-object-get`.
- Service API node (dev): `nats-suite-service` (service discovery, stats, endpoints, ping).
- NATS Server Manager node: `nats-suite-server-manager` for starting/stopping NATS directly from Node-RED.
- Added Jest configuration and initial test cases under `__tests__` plus detailed manual scenarios in `TEST-CASES.md`.
