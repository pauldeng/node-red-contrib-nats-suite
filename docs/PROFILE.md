# Profile comparison

This file compares the performance of three builds on one fixed workload.
The profile is local only. It does not run in CI.

## How to run

```sh
node scripts/profile.js --out result.json
node scripts/profile.js --new-ops --out result.json   # adds the 2.0.0 operations
```

The script starts one pinned NATS container and one Node-RED child.
It prints JSON to stdout and a short table to stderr.
Run it on a quiet machine. Run each build at least three times.

## Workload

- **redeploys:** 20 full deploys of one flow. Time until deployed and the subscribe node is green. Child RSS after the phase.
- **messages:** 10000 publishes to one subscribe node. Wall time until the counter node saw all of them.
- **objects:** `object-put` and `object-get` of a 5 MiB object, 5 times each. Peak child RSS, sampled every 200 ms.
- **listings:** `kv-get` keys over 1000 keys, stream `list` and stream `info`. One warm-up and 9 timed runs each.
- **newOps** (`--new-ops`, 2.0.0 only): stream-consumer `get-batch` and `last-for` over 1000 stored messages, and stream-publisher `increment`. One warm-up and 9 timed runs each.

All times include the HTTP inject round trip.
The listing operations cost about 54 ms each because of this round trip, not because of the operation.

## Machine

- CPU: AMD Ryzen 7 5700X3D, 6 cores visible, 24 GB RAM, Linux 7.0.
- Node.js v26.8.1, Node-RED 5.0.12.
- NATS image: `nats:2.15.4` (pinned by digest in `test/helpers/nats.js`).
- Memory limit per run: `systemd-run --user --scope -p MemoryMax=6G -p MemorySwapMax=0`.

## Builds

| Name       | Commit               | nats.js |
| ---------- | -------------------- | ------- |
| 3.4.0      | 1.0.1 code, baseline | 3.4.0   |
| before T10 | `7a87fb8`            | 3.5.0   |
| after T10  | `7deb53b` (HEAD)     | 3.5.0   |

## Results

Median of 4 runs per build. The range of the 4 runs is in brackets.

| Metric                    | 3.4.0               | before T10          | after T10           |
| ------------------------- | ------------------- | ------------------- | ------------------- |
| redeploy median (ms)      | 58.8 [58.7-59.1]    | 56.3 [55.4-56.9]    | 56.5 [56.2-56.5]    |
| redeploy p95 (ms)         | 62.8 [62.2-64.1]    | 59.4 [57.6-60.7]    | 59.5 [58.5-61]      |
| RSS after redeploys (MiB) | 194.2 [193.9-194.5] | 194.2 [191.2-194.7] | 194.1 [190.2-194.6] |
| messages per second       | 12718 [12446-13512] | 16422 [16325-16728] | 16853 [15818-16977] |
| object put, 5 MiB (ms)    | 178.1 [160.9-180.8] | 101.2 [100.5-102.2] | 98.2 [95.8-107]     |
| object get, 5 MiB (ms)    | 141.3 [136.7-143.1] | 77.5 [76.8-79]      | 76.5 [76-78]        |
| RSS peak, objects (MiB)   | 299.9 [297.9-306.1] | 307.6 [301.1-308.7] | 306.6 [300.6-308.6] |
| kv keys, 1000 (ms)        | 65.1 [64.4-66]      | 61.0 [60.9-62]      | 61.0 [60.5-61]      |
| stream list (ms)          | 55.5 [55.5-55.6]    | 53.8 [53.7-54.1]    | 53.8 [53.6-54.1]    |
| stream info (ms)          | 55.2 [55-55.3]      | 53.8 [53.7-54.1]    | 53.7 [53.4-54]      |

New operations (after T10 only, 3 runs, 1000 stored messages):

| Operation                  | Runs (ms)        |
| -------------------------- | ---------------- |
| `get-batch`, 1000 messages | 77.5, 86.5, 82.5 |
| `last-for`, 10 subjects    | 54.8, 56.5, 55.2 |
| `increment`                | 54.8, 55.2, 55.1 |

## What changed

A difference inside the run-to-run range is "no change".

- **3.4.0 to before T10:** objects are about 40% faster (put 178 to 101 ms, get 141 to 78 ms). Messages are about 29% faster. Listings are 3 to 6% faster. The ranges do not overlap.
  The likely cause is the nats.js 3.5.0 upgrade. T7 changed no hot path for these operations.
  We did not isolate the cause. Only the nats.js version and the T7 code differ between the builds.
- **before T10 to after T10:** no change. Every median is inside the range of the other build.
  The simplification in T10 did not change the speed or the memory of this workload.
- **Memory:** redeploy RSS is the same for all builds. The object RSS peak is about 2% higher on 3.5.0. This is within about 1.5 times the range, so treat it as no change.
- **New operations:** `get-batch` costs about 25 ms more than the round-trip floor for 1000 messages. `last-for` and `increment` are at the floor.

## Hot spots

No operation shows a cost above the round-trip floor, except the 5 MiB object transfer and the 10000-message burst.
Both improved with nats.js 3.5.0.
There is no measured gain to chase.

## CPU and allocation

Reproduce: `NODE_RED_NODE_ARGS="--cpu-prof --heap-prof" node scripts/profile.js --new-ops`. The test helper passes the variable to the Node-RED child. Node writes `.cpuprofile` and `.heapprofile` files on exit.

- **CPU share (whole run, 10 s):** idle 68%, Node core 11%, native 6%, Node-RED and its libraries 5%, nats.js 5%, GC 2%, this package 1.9%. Without idle time this package is about 6%.
- **Top hot spots:** socket `writeBuffer` (3%), module loading at start-up, and `lib/payload.js` `fromMsg` (2.1-2.5% of active CPU, see below). Request errors in nats.js cost 1%, from `Error` stack capture.
- **Allocation:** the heap profile shows live memory at exit (42 MiB). Node core and module loading hold most of it. This package holds less than 1 MiB. It has no large allocation site.
- **Growth check** (heap after forced GC, RSS): start 43.4 MiB, 152 MiB. After 10k messages 44.2, 206. After 50k messages 44.6, 228. After 20 redeploys 45.4, 229. After 100 redeploys 41.3, 227. There is no growth per message or per redeploy.
- **`fromMsg`:** 2.1-2.5% of active CPU in 4 runs. The UTF-8 decode (`msg.string()`) is only 0.02-0.14%. The ticks are at `lib/payload.js:35`, the `JSON.parse` call. The workload sends plain strings through `auto` detection, so each message throws and catches one `JSON.parse` error. Real JSON payloads do not pay this cost. This is a report only. No decision is made here.
- **`node.status()` per message:** the `Node.status` frame is 0.63-0.77% of active CPU in 4 runs (5000 watch entries, 5000 service requests, 10000 messages each). It is not a hot spot.
- **Static headers `JSON.parse` per message:** `enableHeaders` on, 3 headers, 3 runs of 3 bursts: 11032-17308 messages per second (median 14189). Headers off: 17009-21331 (median 18735). Headers on is about 25% slower, with noise. The node parsed the static header text again for each message; it now parses it once at deploy. The difference was not measured again.

No profiling experiment led to a code change. The Big-O fixes of this stage are: `object-get` reads one buffer, `kv-get` history has a limit, `watch` retries, and the bucket/stream init fix.
