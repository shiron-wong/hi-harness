import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createChannelWorker } from '../dist/index.js';

const entryUrl = new URL('./fixtures/channel-worker-entry.mjs', import.meta.url);

test('shared ChannelWorker serializes multiple scheduled groups on one thread and supports dynamic intervals', async (t) => {
  const activeGroups = new Set();
  let maxActive = 0;
  const commits = [];
  let calendarIntervalMs = 5_000;
  const abort = new AbortController();

  const worker = createChannelWorker({
    url: entryUrl,
    maxConcurrency: 1,
    async commit(value, run) {
      activeGroups.add(run.groupId);
      maxActive = Math.max(maxActive, activeGroups.size);
      await delay(15);
      commits.push({ ...value, reportedGroup: run.groupId });
      activeGroups.delete(run.groupId);
    },
  });
  t.after(() => worker.close());

  worker.start(
    {
      intervalMs: 10_000,
      timing: 'after-completion',
      input: () => ({ groupId: 'meetings', delayMs: 15 }),
    },
    { groupId: 'meetings', signal: abort.signal, progress() {} },
  );
  worker.start(
    {
      intervalMs: () => calendarIntervalMs,
      timing: 'after-completion',
      input: () => ({ groupId: 'calendar', delayMs: 15 }),
    },
    { groupId: 'calendar', signal: abort.signal, progress() {} },
  );

  await worker.sync();
  assert.equal(maxActive, 1, 'expected maxConcurrency=1 to serialize concurrent group polls');
  assert.equal(commits.length, 2);
  assert.equal(
    commits[0].threadId,
    commits[1].threadId,
    'expected both groups to share one Worker thread',
  );
  assert.deepEqual(commits.map((item) => item.reportedGroup).sort(), ['calendar', 'meetings']);

  calendarIntervalMs = 30;
  await worker.sync('calendar');
  assert.equal(commits.filter((item) => item.reportedGroup === 'calendar').length, 2);
  await delay(80);
  assert.ok(
    commits.filter((item) => item.reportedGroup === 'calendar').length >= 3,
    'expected dynamic intervalMs callback to reschedule calendar at 30ms',
  );
});

test('shared ChannelWorker recovers on a fresh thread after one group stalls without breaking queued groups', async (t) => {
  const commits = [];
  const abort = new AbortController();
  let shouldHang = true;

  const worker = createChannelWorker({
    url: entryUrl,
    maxConcurrency: 1,
    timeoutMs: 100,
    async commit(value) {
      commits.push(value);
    },
  });
  t.after(() => worker.close());

  worker.start(
    {
      intervalMs: 60_000,
      timing: 'after-completion',
      input: () => ({ groupId: 'docs', hang: shouldHang }),
    },
    { groupId: 'docs', signal: abort.signal, progress() {} },
  );
  worker.start(
    {
      intervalMs: 60_000,
      timing: 'after-completion',
      timeoutMs: 5_000,
      input: () => ({ groupId: 'mail', delayMs: 5 }),
    },
    { groupId: 'mail', signal: abort.signal, progress() {} },
  );

  await Promise.allSettled([worker.sync('docs'), worker.sync('mail')]);
  assert.equal(commits.filter((item) => item.groupId === 'mail').length, 1);

  shouldHang = false;
  await worker.sync('docs');
  assert.equal(commits.filter((item) => item.groupId === 'docs').length, 1);
});
