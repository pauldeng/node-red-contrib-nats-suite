# NATS client and layout

The installed `.d.ts` files under `node_modules/@nats-io/*/lib/` are the API ground truth. Confirm each signature there before you write a call site. Do not cite `migration.md` of nats.js for anything after v3.0.0.

Use the native client operation (create-or-open, native reconnect, `requestMany`) instead of a wrapper. A wrapper hides the client behavior that the tests prove.

Support a new NATS feature in the node of its area. Add a node only if no node fits. Each feature needs a minimum server version in its help, a test on a real server, and a row in [FEATURES.md](../FEATURES.md). Do not add admin-only server APIs that nats.js does not expose. Do not add push consumers.

`lib/` holds the helpers that more than one node uses. [ARCHITECTURE.md](../ARCHITECTURE.md) lists them. A node file in `nodes/` owns one node type. Do not add an abstraction with one implementation. Do not add a setting for a value that never changes. Do not copy a helper that already lives in `lib/`.
