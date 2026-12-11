import { threadId } from 'node:worker_threads';
import { setTimeout as delay } from 'node:timers/promises';
import { serveChannelWorker } from '../../dist/channel-worker.js';

serveChannelWorker(async (input, context) => {
  if (input.hang) {
    await new Promise(() => {});
  }
  if (input.delayMs) {
    await delay(input.delayMs, undefined, { signal: context.signal });
  }
  await context.commit({ groupId: input.groupId, threadId, step: input.step ?? 1 });
});
