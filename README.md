# Mastra slow-subscriber reproduction

This standalone project demonstrates retained JavaScript heap in Redis-backed `DurableAgent.subscribeToThread()` subscriptions when consumers stop reading.

## Expected and actual behavior

Expected: slow subscribers have a defined, bounded backlog or are explicitly disconnected/reset when a limit is exceeded, while the producer and healthy subscribers continue.

Actual: eight stalled subscribers retain hundreds of MiB of additional heap after the producer saves all 8 MiB of text and Redis trims the thread stream to zero entries. Healthy delivery and saved output remain correct.

| Core version | Healthy-only heap growth | With eight stalled subscribers | Additional retained heap |
| --- | ---: | ---: | ---: |
| 1.83.0 | 131.92 MiB | 560.30 MiB | +428.38 MiB |
| 1.86.0 | 131.75 MiB | 562.84 MiB | +431.09 MiB |

Exact heap values vary. These are iterator-level measurements with subscriptions attached, using distinct producer and observer agent instances within one Node process. Real Redis carries their events. No provider calls or external database are used.

## Environment

- macOS 26.5.2 arm64
- Node.js 22.23.4
- npm 10.9.9
- Redis server 7.2.16, run using Docker
- Core 1.86.0 at the root; core 1.83.0 in `core-1.83.0/`
- Both configurations pin memory 1.38.0, redis-streams 0.6.3, redis client 5.12.1, ai 7.0.154 and zod 4.6.7

## Install and reproduce

Use Node.js 22.23.4 and run these commands from the repository root. Start disposable Redis on an unused loopback port:

```sh
docker run --rm -d --name mastra-slow-subscriber-repro \
  -p 127.0.0.1:6387:6379 redis:7.2.16 \
  redis-server --save "" --appendonly no
npm ci --ignore-scripts --no-audit --no-fund
REDIS_URL=redis://127.0.0.1:6387 npm run repro
```

`npm run repro` triggers the issue at runtime; no build step is required. The script runs the healthy-only and stalled configurations sequentially in fresh child processes. Each emits eight steps of 256 text deltas, each 4 KiB: 2,048 deltas and 8 MiB of text. Slow subscribers read one event and remain attached without advancing their iterators. Before and after the workload, the script waits one second and performs three GC passes before measuring `heapUsed`.

The script asserts the checksum and count of healthy-subscriber text deltas, successful producer completion, eight completed save-based trim calls, and the saved response's size and checksum. It also reads the remaining Redis stream entry count independently. It then unsubscribes and closes clients.

The final JSON line reports `extraRetainedHeapMiB`: stalled-case heap growth minus healthy-only heap growth. `output.txt` contains the captured run.

To reproduce with core 1.83.0 using the identical script:

```sh
cd core-1.83.0
npm ci --ignore-scripts --no-audit --no-fund
REDIS_URL=redis://127.0.0.1:6387 npm run repro
```

Only the direct core version changes; other direct package pins and the workload stay the same. The older directory has its own lockfile and captured output.

## Cleanup

```sh
docker stop mastra-slow-subscriber-repro
```
