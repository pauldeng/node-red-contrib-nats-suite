# Architecture

This document explains the design decisions that a maintainer needs. The code shows the rest.

## Connection ownership

The `nats-suite-server` config node owns one NATS connection. Every node that uses the server shares it.

- A node calls `getConnection()`. The call is single-flight: many callers wait for one dial. Each dial uses the Connection Timeout from the editor. The config node retries until the broker answers or the node closes. After the first connection, the native client reconnects.
- A node calls `registerConnectionUser(node.id)` at start and `unregisterConnectionUser(node.id)` at close. The set of user ids tells the config node when nobody needs the connection.
- **Deferred close.** After the last user leaves, the config node waits 250 ms before it drains and closes the connection. A partial deploy removes the old node before it creates the new node. The wait stops a close and a reopen in that gap. A new user waits for a close that is already running, so it never gets a connection that is draining.
- **`cancelDial`.** The `connect()` call of nats.js has no abort signal. The config node races the dial against `cancelDial`. A close of the config node calls `cancelDial` so Node-RED does not wait for a dead broker. If the dial wins after the close, the node closes that late connection.
- The `nats-suite-server-pool` node changes the server list of the shared connection. It does not own a connection.

## Settlement modes (stream-consumer)

Node-RED does not tell a node when the flow after it has finished a message. For this reason the settlement is explicit. The `ackPolicy` option selects the mode:

| `ackPolicy` | Mode       | What the node does                                                                   |
| ----------- | ---------- | ------------------------------------------------------------------------------------ |
| `all`       | Auto ack   | Acks each message when it arrives. A failed flow loses the message.                  |
| `explicit`  | Manual ack | Adds `msg.ack()`, `msg.nak(delay)`, `msg.term()`, and `msg.inProgress()` to the msg. |
| `none`      | No ack     | Sends no ack.                                                                        |

- A second `ack`, `nak`, or `term` on one message fails with `ALREADY_SETTLED`. A call after the node closed fails with `CONSUMER_CLOSED`. `inProgress()` can repeat.
- If nothing settles a message before AckWait, the server delivers it again, up to `maxDeliver`. With a pull consumer, the new delivery arrives with a later fetch or an active consume. The flow must be safe to repeat.
- The actual ack policy of an existing durable consumer decides. If it differs from the node setting, the node stops with `ACK_POLICY_MISMATCH` and does not consume. A manual ack on an `AckAll` consumer would ack earlier messages too.

## The `lib/` helpers

| File           | Use                                                                            |
| -------------- | ------------------------------------------------------------------------------ |
| `connect.js`   | Finds the server config node. Reports `NO_SERVER_CONFIG` on each input.        |
| `status.js`    | Paints the node status from the connection status of the config node.          |
| `operation.js` | Reads `msg.operation` as a command and guards a target (`TARGET_MISMATCH`).    |
| `subject.js`   | Checks a destination subject (see Subject policy).                             |
| `payload.js`   | Encodes a value for a stream publish (auto format).                            |
| `headers.js`   | Converts NATS headers to a plain object. A `__proto__` name stays a plain key. |
| `duration.js`  | Converts `30s`, `5m`, `2h`, `1d` to nanoseconds.                               |
| `limits.js`    | Caps a number from `msg` at the editor maximum.                                |
| `source.js`    | Picks a value from the config, `msg`, the topic, or the payload.               |
| `bucket.js`    | Builds KV and Object Store bucket options. Finds missing buckets.              |
| `watch.js`     | The watch loop that `kv-get` and `object-get` share.                           |

`publish` and `stream-publisher` encode payloads in different ways on purpose. `publish` uses an explicit `dataformat` and fails on an unknown one. `stream-publisher` detects the format.

## Error codes

A node reports each failure with `done(err)`. The error has a stable `err.code` string in capital letters, for example `INVALID_SUBJECT`, `NO_SERVER_CONFIG`, or `BUCKET_NOT_FOUND`. A Catch node and a flow can test the code. Do not call `node.error(err, msg)` on the same path, because `done(err)` already triggers Catch. A server API error keeps its code. Do not change a code without a CHANGELOG entry.

## Subject policy

- The configured subject applies. If the checkbox "msg.topic sets the subject" is on, a non-empty `msg.topic` wins. An empty `msg.topic` falls back to the configured subject.
- `publish` reply mode uses `msg._reply`, then `msg._unsreply`. `stream-publisher` uses `msg.subject`, then `defaultSubject`. Each item of a batch needs its own subject.
- A concrete destination subject must not be empty. It must have no whitespace, control characters, `*`, or `>`. It must have no empty token (a leading dot, a trailing dot, or `..`). A failure gives `INVALID_SUBJECT`.
- Subscriptions and stream subject filters keep their wildcards.
- [SECURITY.md](../SECURITY.md) explains the permissions that a least-privilege NATS user needs.
