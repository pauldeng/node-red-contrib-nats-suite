## Changelog

### Unreleased — 2.0.0

#### Removed: `nats-suite-server-manager`

The package no longer starts a NATS server inside Node-RED. Run `nats-server` yourself.

- Docker: `docker run -p 4222:4222 nats:2.15.4 -js`
- System package or binary: see [Installation](https://docs.nats.io/running-a-nats-service/introduction/installation).

After the upgrade, a flow that contains the node shows it as an unknown type. Delete the node. Point the `nats-suite-server` config node at your own server.

#### Removed: `stream-consumer` Pinned client priority

- `stream-consumer`: the Pinned client priority is removed. The node starts a new pull for each message, so the pin was lost and later pulls waited for the priority timeout. A node set to it shows `error: pinned not supported`. Use Overflow or Prioritized, or no priority group.

#### Removed: push consumer creation

`stream-consumer` `create` no longer reads `msg.deliverSubject`. That made a push consumer, which NATS calls legacy and which this node cannot read (it pulls). Create pull consumers. A full consumer config in `msg.config` is still sent as is.

#### Security: credentials, headers, limits

- **A server URL with user info is rejected.** A NATS server URL never needs an `@`, so any `@` counts. `nats://user:pass@host` and `nats://token@host` (in any entry of a comma-separated list) now turn the `nats-suite-server` node red with `URL has credentials` and it does not connect. The editor marks the field invalid. The URL is part of the exported flow and of the node label, so a credential there leaks. Move it to the Authentication fields (they are stored as Node-RED credentials). **Rotate any credential that was in a URL you exported or shared.**
  - Node-RED saves an imported flow before the node starts, so the imported URL stays in the saved flow until you edit it. The node label now hides user info.
  - `server-pool` `set-servers`: one entry with user info rejects the whole list (`msg.error.code` `URL_HAS_CREDENTIALS`) and the current pool is kept.
- **NKey seed:** one input, shown for both `JWT + NKey` and `NKey Only`.
- **A failed connect says why.** The reason is written once as a warning (no need for debug logging).
- **Headers:** names such as `__proto__` and `constructor` are plain header names on every path (subscribe, stream-consumer, publish, stream-publisher, object store). An array value in `msg.headers` is sent as several values; several received values arrive as an array (object-get/put previously kept only the last). `stream-publisher` drops `Nats-Stream-Source` so a message forwarded from a sourced stream is accepted by nats-server 2.15 and later. An object-store watch event with headers no longer stops the watcher.
- **`msg` overrides are capped:** `msg.requestManyMaxWait` and `msg.requestManyStall` 60000 ms, `msg.requestManyMaxMessages` 10000, stream-consumer `msg.batchSize`/`msg.options.max_messages` 10000 and `msg.options.expires` 60000 ms.
- No node starts a child process or writes a file.

#### New: stream counters and stream options

- `stream-publisher`: counter streams and an "Increment counter" operation (nats-server 2.12; the total is a decimal string, exact beyond 2^53), delete marker TTL, republish, subject transform, metadata, consumer limits, mirror and sources (JSON fields with the server's key names).

#### New: request many first reply timeout, discovery prefix, KV TTL labels

- `publish` Request many: optional "First reply" timeout and "Quiet time" (Advanced tab, empty by default).
- `service`: optional "Prefix" (discovery prefix) (Advanced tab, empty = `$SRV`).
- `kv-put`: the `create` field is now labelled "Value TTL" (it is the TTL of the new value) and the bucket field "Marker TTL" (delete marker TTL). Property names are unchanged.

#### New: consumer reset, batch get

- `stream-consumer`: operations "Reset consumer" (server 2.14), "Get batch" and "Last for subjects" (direct get, server 2.11; required max count and per-reply timeout, one output message with an array payload).

#### Changed in T10

- `service` Health check now follows common practice: it checks that the connection is open and a ping round trip finishes in 5 seconds. `msg.payload` is `{healthy, status, rtt, server: {name, version, id}, jetstream}`; `status` is `healthy`, `unhealthy` (with `error`) or `disconnected` (answered at once). Removed: `msg.status`, the connectivity self-test, throughput (it was wrong), `summary`, the alerts and the latency/reconnect/throughput threshold options.
- `service`: a flow saved before the Discovery filter field existed no longer falls back to `serviceName` for the filter.
- `server`: a configured TLS file (CA, certificate, key) that cannot be read is now a connect error: red status "TLS file error" and a log error with the reason; the node does not dial. Before, a missing file was skipped and the connection went out without it. No CA file still means the system trust store.
- `server`: the connection-time warning ("taking longer than expected") is gone; the failure reason is still logged once. The server node no longer keeps uptime, last-connected or last-disconnected values in its status events (only `reconnectAttempts`).
- `server-pool`: removed "Reconnect after set" and `msg.reconnectAfterSet`. nats.js 3.5.0 already moves the connection when the current server leaves the list; a list that keeps the current server leaves the connection alone.
- `publish`: removed "Publish on timeout" (`requestFallbackToPublish`, was on by default) and `msg.fallback`/`msg.fallbackReason`. A request timeout is now always an error (`TIMEOUT`; no responders keeps its error); the message is no longer published anyway. A 1.0.1 flow with the option keeps working, the option is ignored.
- `publish`, `subscribe`: the connection-time warning, the "Subscribed to" duplicate and most debug lines are gone; `_requestReplyProcessed` / `_requestManyProcessed` are no longer set on messages; a dynamic `subscribe` input no longer checks `isClosed()` a second time.
- `stream-publisher`: removed the `update-subjects` operation (and its editor option). Use `update` with `msg.subjects`; a 1.0.1 flow that still has `update-subjects` gets the error "Unknown operation: update-subjects". Create, Update and "Create stream if missing" now read stream settings through one shared table. "Create stream if missing" now also honors the Discard setting (it always used `old` before). Debug log lines that only restated the next step are gone.
- `stream-consumer`: the pending-count status now updates on every consumed message (it was skipped when the text was unchanged) and returns to "running" 2 s after the last one. Unused stream `info`/`delete` branches and most debug lines are gone.
- `kv get`, `object get`: they only open an existing bucket. A missing bucket is now an error (`BUCKET_NOT_FOUND`, "Bucket not found: name"); before, the getter created it. The bucket settings (description, history, max age, max bytes, max value size, storage, replicas, compression) are removed from both nodes and their editors; the old values in a saved flow are ignored. Create buckets with `kv put` / `object put` (`bucket-create` or a put).
- `kv put`, `object put`: `bucket-info`, `bucket-delete` and `seal` on a missing bucket no longer create it first (then delete it); they fail with `BUCKET_NOT_FOUND`.
- `nats publish` request: no responders now fails with `msg.error.code` `NO_RESPONDERS` (was `REQUEST_FAILED`).
- `object get`: the Advanced tab is gone (it held only the bucket settings).
- `kv get`, `object get` watch: a watch on a missing bucket shows a yellow "waiting for bucket" status and retries every 5 s until the bucket exists (no error); the shipped KV and object-store examples create their bucket with an inject on deploy.

### 1.0.1 – Release and CI hardening

- Fixed CI's embedded NATS server startup on clean runners.
- Corrected server-pool reconnection coverage against the embedded broker.
- Raised the Node.js floor to `>= 22.13` for the latest ESLint toolchain.

### 1.0.0 – First public release as `@pauldeng/node-red-contrib-nats-suite`

First npm publication of this fork. Modular `@nats-io/*` 3.4.0 client; Node-RED `>= 5.0` and Node.js `>= 22.13`. Maintained by Paul Deng at [github.com/pauldeng/node-red-contrib-nats-suite](https://github.com/pauldeng/node-red-contrib-nats-suite). Originally created by blanpa. Later releases publish from GitHub Actions via npm trusted publishing (OIDC + provenance).

---

### 0.2.2 – NKey-Only Authentication Fix

> Note: version `0.2.1` was published to npm directly without a corresponding commit on `main`. This release continues from `0.2.0` on `main` and skips `0.2.1` to avoid version drift.

#### Bug Fixes

**NATS Server (`nats-suite-server`)**

- Fixed broken NKey-only authentication (#14, fixes #15):
  - Resolved duplicate HTML element ID `node-config-input-nkeySeed` shared between the JWT and NKey-only sections, which caused the seed value entered in the NKey-only form to never be persisted by Node-RED.
  - The two NKey seed fields are now kept in sync via jQuery so the value entered in either section ends up in the credential store.
  - Replaced incorrect use of `credsAuthenticator` with `nkeyAuthenticator` for the NKey-only authentication path (`credsAuthenticator` is only valid for combined JWT + NKey credentials files).
  - Added a clear error message when `authMethod` is `nkey` but no NKey seed is configured.

#### Credits

- Thanks to @cfedersp for reporting (#15) and contributing the fix (#14).

---

### 0.0.5 – Stream Consumer Enhancements & Documentation

#### New Features

**Stream Consumer (`nats-suite-stream-consumer`)**

- **Create on Init option**: New `createOnInit` setting to control whether a consumer is automatically created on node initialization
- **Output data format**: Configurable output format and debug logging for consumed messages
- **Flow control UI**: Improved UI with idle status indicator for better visibility of consumer state
- **Consumer config visibility**: Refactored UI to show/hide consumer configuration options based on context

**Stream Publisher (`nats-suite-stream-publisher`)**

- **Create on Init option**: New `createOnInit` setting to control whether a stream is automatically created on node initialization

**NATS Feature Coverage Documentation**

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

#### Improvements

- `nats-memory-server` moved from `dependencies` to `optionalDependencies` – no longer required for installation
- Added contributors to `package.json`
- Added npm downloads and Node.js version badges to README

#### Documentation

- All documentation files are now in English
- Added legend explaining status symbols
- Added feature-to-node mapping for easy reference
- Improved structure and readability of README
- Updated test cases in `TEST-CASES.md`

#### CI/CD

- Added workflow to create GitHub issues from TODO comments
- Simplified todo-workflow by removing unused steps and permissions
- Refactored `.npmignore` and updated `package.json` for development environment

---

### 0.0.3 – Stability & Bug Fixes

#### Improvements

- Improved connection handling stability
- Better error messages for common issues
- Enhanced debug logging across all nodes

#### Bug Fixes

- Fixed edge cases in KV Store watch operation
- Improved Stream Consumer message acknowledgment handling
- Fixed status display inconsistencies

---

### 0.0.2 – Server Manager Enhancements

#### New Features

**Server Manager (`nats-suite-server-manager`)**

- **External Config File Support**: Use a mounted `.conf` file instead of generating config from UI settings
- **WebSocket Support**: Enable WebSocket connections for browser-based clients (configurable port)
- **TLS/SSL Encryption**: Full TLS support with certificate, key, and CA file configuration
- **Authentication**: Token-based or username/password authentication for the embedded server
- **Max File Store**: Configure JetStream file storage limits
- **Improved Status Display**: Shows startup phases (initializing → starting → running)
- **Debug Logging Options**: Enable NATS server debug (`-D`) and trace (`-V`) modes from UI
- **Simplified Command API**: Use `msg.command` instead of `msg.payload.command`

**Pre-built Binaries**

- Included NATS server binaries v2.12.2 for Linux (AMD64 and ARM64)
- Custom binary path support for mounting your own nats-server

**Example Configs**

- Added `config/nats-embedded.conf` as example configuration for the server manager

#### Improvements

- Config sections hide automatically when using external config file
- Better port detection from external config files
- Connection verification before marking server as "running"
- Removed "NEW" badges from stabilized features

#### Bug Fixes

- Fixed `credentials: null` in Leaf Node configuration
- Fixed `node.serverType` undefined in stop payload
- Fixed repeated status updates during stdout processing

---

### 0.0.1 – Initial preview

- Initial public release of `node-red-contrib-nats-suite`.
- Core NATS nodes: `nats-suite-server`, `nats-suite-publish`, `nats-suite-subscribe`.
- JetStream nodes: `nats-suite-stream-publisher`, `nats-suite-stream-consumer` (including stream/consumer management operations).
- Key-Value Store nodes: `nats-suite-kv-get`, `nats-suite-kv-put`.
- Object Store nodes (dev): `nats-suite-object-put`, `nats-suite-object-get`.
- Service API node (dev): `nats-suite-service` (service discovery, stats, endpoints, ping).
- NATS Server Manager node: `nats-suite-server-manager` for starting/stopping NATS directly from Node-RED.
- Added Jest configuration and initial test cases under `__tests__` plus detailed manual scenarios in `TEST-CASES.md`.
