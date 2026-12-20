# Migrate from 1.0.1 to 2.0.0

Version 2.0.0 has breaking changes. Read each section. Do the steps for the
nodes that your flows use. The [CHANGELOG](../CHANGELOG.md) lists all changes.

## Node.js 24 or later

2.0.0 needs Node.js 24 or later. Node-RED 5.0 or later and nats-server 2.14 or
later are also required. Update Node.js before you update the package.

## `nats-suite-server-manager` removed

The package no longer starts a NATS server. A flow with the node shows an
unknown type after the upgrade.

1. Delete the node.
2. Run `nats-server` yourself. For example: `docker run -p 4222:4222 nats:2.15.4 -js`.
3. Set the **Server URL** of the `nats-suite-server` node to your server.

## Credentials in server URLs rejected

The `nats-suite-server` node turns red with `URL has credentials` when a URL
contains `user:pass@` or `token@`. It does not connect.

1. Remove the credential from the URL.
2. Enter it in the Authentication fields of the node.
3. Rotate each credential that was in a URL you exported or shared.

The `server-pool` operation `set-servers` rejects the whole list when one entry
has user info. The error code is `URL_HAS_CREDENTIALS`.

## Debug logging moved to the server node

Flow nodes no longer have a **Debug logging** checkbox. Use the checkbox on the
`nats-suite-server` node (Advanced tab). It controls all nodes that use that
server. Old flows keep working. The saved per-node value is ignored.

## New status texts

Status texts now follow one list: "connected", "running", "watching",
"connecting", "disconnected", "paused", and "error: reason". If a flow or a
status node compares status text, update the comparison.

## Pinned client priority removed

`stream-consumer` no longer has the Pinned client priority. A node set to it
shows `error: pinned not supported`. Select Overflow, Prioritized, or no
priority group.

## Push consumer creation removed

`stream-consumer` `create` ignores `msg.deliverSubject`. Create a pull
consumer. A full consumer config in `msg.config` is still sent as it is.

## "Publish on timeout" removed

`nats-suite-publish` no longer has `requestFallbackToPublish`, `msg.fallback`,
or `msg.fallbackReason`. A request timeout is always an error. Use a Catch node
to handle `msg.error.code` `TIMEOUT`. A flow that has the old option keeps
running. The node ignores the option.

## Getters only open existing buckets

`kv-get` and `object-get` no longer create a missing bucket. A missing bucket is
the error `BUCKET_NOT_FOUND`. A watch waits for the bucket and retries every 5
seconds.

1. Create the bucket with `kv-put` or `object-put` (`bucket-create`).
2. Remove bucket settings from your getter nodes. The node ignores them.

The `bucket-info`, `bucket-delete` and `seal` operations of `kv-put` and
`object-put` also fail with `BUCKET_NOT_FOUND` on a missing bucket.

## `update-subjects` removed

`stream-publisher` no longer has the `update-subjects` operation. Use `update`
with `msg.subjects`. The old operation gives the error `Unknown operation: update-subjects`.

## "Reconnect after set" removed

`server-pool` no longer has `reconnectAfterSet` or `msg.reconnectAfterSet`. The
NATS client moves the connection when the new list does not contain the current
server. It keeps the connection when the list contains it.

## Health check payload changed

`nats-suite-service` in Health mode now checks that the connection is open and
that a ping finishes in 5 seconds. `msg.payload` is now
`{ healthy, status, rtt, server, jetstream }`. `status` is `healthy`,
`unhealthy` or `disconnected`.

Removed: `msg.status`, the self-test, throughput, `summary`, alerts, and the
threshold options. Change flows that read them.

## Error codes changed

| Node and case                      | 1.0.1              | 2.0.0                 |
| ---------------------------------- | ------------------ | --------------------- |
| `nats-suite-publish` timeout       | fallback publish   | `TIMEOUT`             |
| `nats-suite-publish` no responders | `REQUEST_FAILED`   | `NO_RESPONDERS`       |
| Request with an empty subject      | `NO_SUBJECT`       | `INVALID_SUBJECT`     |
| Getter on a missing bucket         | bucket was created | `BUCKET_NOT_FOUND`    |
| Server list with user info         | accepted           | `URL_HAS_CREDENTIALS` |

## `kv get` history limit keeps the newest revisions

`msg._history` now holds the last **History limit** revisions of the key,
oldest first. Before, it held the first revisions. A flow that read
`msg._history[0]` as the current value gets the oldest of the kept revisions;
use `msg.payload` for the current value.

## TLS file errors

A TLS file (CA, certificate or key) that cannot be read now stops the
connection. The node shows "TLS file error" and logs the reason. Before, the
node skipped the file.

- No TLS: turn TLS off.
- Public certificate: turn TLS on. Leave the CA file empty. The node uses the
  system trust store.
- Self-signed certificate: turn TLS on. Set the CA file to your CA.
