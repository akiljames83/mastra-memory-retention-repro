import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { Agent } from '@mastra/core/agent';
import { createDurableAgent } from '@mastra/core/agent/durable';
import { Mastra } from '@mastra/core/mastra';
import { InMemoryStore } from '@mastra/core/storage';
import { createTool } from '@mastra/core/tools';
import { Memory } from '@mastra/memory';
import { RedisStreamsPubSub } from '@mastra/redis-streams';
import { MockLanguageModelV3 } from 'ai/test';
import { createClient } from 'redis';
import { z } from 'zod';

const steps = 8;
const deltasPerStep = 256;
const bytesPerDelta = 4096;
const mib = bytes => +(bytes / 1024 / 1024).toFixed(2);

async function waitFor(test, label) {
  const deadline = Date.now() + 15000;
  while (!test()) {
    if (Date.now() > deadline) throw new Error(`Timed out: ${label}`);
    await delay(10);
  }
}

async function heap() {
  await delay(1000);
  for (let i = 0; i < 3; i++) {
    global.gc();
    await delay(0);
  }
  return process.memoryUsage().heapUsed;
}

async function probe(slowCount) {
  assert.equal(typeof global.gc, 'function', 'Run with --expose-gc');
  const storage = new InMemoryStore({ id: randomUUID() });
  const memory = new Memory({ storage, options: { generateTitle: false } });
  const url = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
  const keyPrefix = `slow-repro:${randomUUID()}`;
  const pubsub = new RedisStreamsPubSub({ url, keyPrefix, blockMs: 50 });
  const inspector = createClient({ url });
  await inspector.connect();
  let saveTrims = 0;
  let streamKey;
  const trimTopic = pubsub.trimTopic.bind(pubsub);
  pubsub.trimTopic = async (topic, options) => {
    await trimTopic(topic, options);
    if (options.producedBefore !== undefined) {
      saveTrims++;
      streamKey = `${keyPrefix}:${topic}`;
    }
  };
  const identity = { threadId: randomUUID(), resourceId: 'repro-resource' };
  let modelCalls = 0;
  const expectedHash = createHash('sha256');
  const actualHash = createHash('sha256');
  let expectedBytes = 0;
  const model = new MockLanguageModelV3({
    doStream: async () => {
      const step = ++modelCalls;
      return { stream: new ReadableStream({
        start(controller) {
          controller.enqueue({ type: 'stream-start', warnings: [] });
          controller.enqueue({ type: 'text-start', id: `text-${step}` });
          for (let i = 0; i < deltasPerStep; i++) {
            const prefix = `${step}:${i}:`;
            const delta = prefix + 'x'.repeat(bytesPerDelta - prefix.length);
            expectedHash.update(delta);
            expectedBytes += Buffer.byteLength(delta);
            controller.enqueue({ type: 'text-delta', id: `text-${step}`, delta });
          }
          controller.enqueue({ type: 'text-end', id: `text-${step}` });
          if (step < steps) controller.enqueue({
            type: 'tool-call', toolCallId: `continue-${step}`,
            toolName: 'continue_run', input: '{}',
          });
          controller.enqueue({
            type: 'finish',
            finishReason: { unified: step < steps ? 'tool-calls' : 'stop', raw: undefined },
            usage: {
              inputTokens: { total: 1, noCache: 1, cacheRead: 0, cacheWrite: 0 },
              outputTokens: { total: 1, text: 1, reasoning: 0 },
            },
          });
          controller.close();
        },
      }) };
    },
  });
  const agent = createDurableAgent({
    agent: new Agent({
      id: 'repro-agent', name: 'Reproduction', instructions: 'Synthetic test',
      memory, model, maxRetries: 0,
      tools: { continue_run: createTool({
        id: 'continue_run', description: 'Continue the synthetic run.',
        inputSchema: z.object({}), execute: async () => ({ ok: true }),
      }) },
    }),
    pubsub, cache: false, maxSteps: steps,
  });
  const mastra = new Mastra({
    agents: { agent }, storage, pubsub, logger: false, workers: false,
    recovery: { durableAgents: 'off' },
  });
  // A second agent runtime receives the producer's output through PubSub.
  const observerAgent = createDurableAgent({
    agent: new Agent({ id: 'repro-agent', name: 'Observer',
      instructions: 'Unused', memory, model: new MockLanguageModelV3({}) }),
    pubsub, cache: false,
  });
  const observerMastra = new Mastra({
    agents: { agent: observerAgent }, storage, pubsub, logger: false, workers: false,
    recovery: { durableAgents: 'off' },
  });

  const healthy = await observerAgent.subscribeToThread(identity);
  let healthyDeltas = 0;
  let readingError;
  const reading = (async () => {
    for await (const chunk of healthy.stream) {
      if (chunk.type === 'text-delta') {
        healthyDeltas++;
        actualHash.update(chunk.payload.text);
      }
    }
  })().catch(error => { readingError = error; });
  const slow = [];
  for (let i = 0; i < slowCount; i++) {
    const subscription = await observerAgent.subscribeToThread(identity);
    const iterator = subscription.stream[Symbol.asyncIterator]();
    slow.push({ subscription, iterator, first: iterator.next() });
  }

  let run;
  try {
    const before = await heap();
    run = await agent.stream('Emit the controlled workload.', {
      memory: { thread: identity.threadId, resource: identity.resourceId },
      savePerStep: true,
    });
    await Promise.all(slow.map(viewer => viewer.first));
    // Keep the slow iterators alive, but do not read another event.
    const result = await run.output.getFullOutput();
    assert.equal(result.finishReason, 'stop');
    await waitFor(() => healthyDeltas === steps * deltasPerStep || readingError,
      'healthy subscriber received all text');
    if (readingError) throw readingError;
    assert.equal(run.output.status, 'success');
    assert.equal(modelCalls, steps);
    assert.equal(healthyDeltas, steps * deltasPerStep);
    const expectedDigest = expectedHash.digest('hex');
    assert.equal(actualHash.digest('hex'), expectedDigest);
    const after = await heap();
    assert.equal(saveTrims, steps);
    const redisEntriesAfterRun = await inspector.xLen(streamKey);
    const saved = await memory.recall({ ...identity, page: 0, perPage: 100 });
    const savedHash = createHash('sha256');
    let savedBytes = 0;
    for (const message of saved.messages) {
      if (message.role !== 'assistant') continue;
      for (const part of message.content.parts) if (part.type === 'text') {
        savedBytes += Buffer.byteLength(part.text);
        savedHash.update(part.text);
      }
    }
    assert.equal(savedBytes, expectedBytes);
    assert.equal(savedHash.digest('hex'), expectedDigest);
    console.log(JSON.stringify({
      slowSubscribers: slowCount,
      modelCalls, healthyDeltas, producerStatus: run.output.status,
      outputMiB: mib(expectedBytes), savedMiB: mib(savedBytes),
      saveTrims, redisEntriesAfterRun,
      heapBeforeMiB: mib(before), heapAfterMiB: mib(after),
      heapGrowthMiB: mib(after - before),
    }));
  } finally {
    healthy.unsubscribe();
    for (const viewer of slow) viewer.subscription.unsubscribe();
    await reading;
    for (const viewer of slow) await viewer.iterator.return?.();
    run?.cleanup();
    await observerMastra.shutdown();
    await mastra.shutdown();
    await pubsub.close();
    await inspector.quit();
  }
}

if (process.argv[2] === '--child') {
  await probe(Number(process.argv[3]));
  process.exit(0);
} else {
  const results = [];
  for (const count of [0, 8]) {
    const child = spawnSync(process.execPath,
      ['--expose-gc', import.meta.filename, '--child', String(count)],
      { encoding: 'utf8', timeout: 60000 });
    if (child.status !== 0) throw new Error(child.stderr || child.stdout || String(child.error));
    const result = JSON.parse(child.stdout.trim().split('\n').at(-1));
    results.push(result);
    console.log(JSON.stringify(result));
  }
  console.log(JSON.stringify({
    extraRetainedHeapMiB: +(results[1].heapGrowthMiB - results[0].heapGrowthMiB).toFixed(2),
  }));
}
