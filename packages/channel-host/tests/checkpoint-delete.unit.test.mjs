import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createChannelHost } from '../dist/index.js';
import { openSqliteStorage } from '../../../plugins/storage/sqlite/dist/index.js';

test('ChannelPluginContext.deleteCheckpoint removes scoped checkpoints and honors aborted runSignal', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'hh-checkpoint-delete-'));
  const storage = await openSqliteStorage({ dataRoot: root });
  t.after(async () => {
    await storage.close();
    await rm(root, { recursive: true, force: true });
  });

  const context = {
    principalId: 'owner',
    scope: { tenantId: 'local', accountId: 'owner', agentId: 'default' },
    requestId: 'cp-del',
    traceId: 'cp-del',
  };

  let pluginHost;
  const host = createChannelHost({
    storage,
    ingest: async () => ({ status: 'persisted', eventId: 'evt-1' }),
    channels: [
      {
        connectionId: 'work',
        enabledByDefault: true,
        plugin: {
          manifest: {
            id: 'work-plugin',
            name: 'Work',
            description: 'Fixture',
            kind: 'channel',
            version: '0.0.0',
            contractVersion: 1,
          },
          async create(hostContext) {
            pluginHost = hostContext;
            return {
              capabilities: () => ({ ingress: ['poll'], outbound: false, resumable: true }),
              async start() {},
              async stop() {},
            };
          },
        },
      },
    ],
  });
  t.after(() => host.close());

  await host.connect(context, 'work');
  assert.ok(pluginHost?.deleteCheckpoint);

  await pluginHost.saveCheckpoint('work', { items: [1] }, 'snapshot-1');
  assert.deepEqual(await pluginHost.loadCheckpoint('work', 'snapshot-1'), { items: [1] });

  const aborted = new AbortController();
  aborted.abort(new Error('stale_run'));
  await assert.rejects(
    pluginHost.deleteCheckpoint('work', 'snapshot-1', aborted.signal),
    /stale_run/,
  );
  assert.deepEqual(await pluginHost.loadCheckpoint('work', 'snapshot-1'), { items: [1] });

  await pluginHost.deleteCheckpoint('work', 'snapshot-1');
  assert.equal(await pluginHost.loadCheckpoint('work', 'snapshot-1'), null);
});
