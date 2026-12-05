import { describe, expect, it } from 'vitest';
import type { ConsumerId, EventBusName, StreamName, TargetId } from '@streambridge/core';
import { createOfflineStreamBridgeClient, StreamBridgeHttpClient, type HttpResponse } from '@streambridge/client';
import { ManualClock, OfflineNetworkGuard } from '@streambridge/storage-offline';
import { createStreamBridgeRouter } from './router.js';

describe('StreamBridge Fabric API (In-Process Offline)', () => {
  it('streams Kinesis records across a shard split through EventBridge Pipes, DLQ, and Archive Replay', async () => {
    const guard = new OfflineNetworkGuard();
    guard.install();
    try {
      const clock = new ManualClock('2026-12-04T12:00:00.000Z');
      const router = createStreamBridgeRouter(createOfflineStreamBridgeClient({ clock }));
      const client = new StreamBridgeHttpClient({
        request: async <T>(method: 'GET' | 'POST', path: string, body?: unknown) =>
          (await router({ method, url: path, body })) as HttpResponse<T>,
      });

      const streamName = 'checkout-stream' as StreamName;
      const busName = 'commerce-bus' as EventBusName;

      const streamRes = await client.createStream(streamName, 2);
      expect(streamRes.ok).toBe(true);
      if (!streamRes.ok) return;

      await client.createEventBus(busName, 'Core checkout events');
      const arc = await client.createArchive(busName, 'orders-archive', 30);
      expect(arc.ok).toBe(true);
      if (!arc.ok) return;

      const rule = await client.putRule({
        busName,
        name: 'high-value-orders',
        pattern: {
          source: ['com.commerce.checkout'],
          detail: { amountPence: [{ numeric: ['>=', 5000] }] },
        },
        targets: [{
          id: 'tgt_fulfilment' as TargetId,
          name: 'fulfilment-webhook',
          kind: 'WEBHOOK_SIM',
          destination: 'https://internal.local/fulfil',
          retryPolicy: { maxRetryAttempts: 2, maxEventAgeSeconds: 300, baseBackoffSeconds: 5 },
          dlqName: 'fulfilment-dlq',
          healthy: true,
        }],
      });
      expect(rule.ok).toBe(true);
      if (!rule.ok) return;

      const pipe = await client.createPipe({
        name: 'checkout-to-bus',
        sourceStream: streamName,
        consumerId: 'pipe-consumer-1' as ConsumerId,
        targetBus: busName,
        eventSource: 'com.commerce.checkout',
        detailType: 'OrderCaptured',
        batchSize: 10,
      });
      expect(pipe.ok).toBe(true);
      if (!pipe.ok) return;

      const tStart = clock.now();
      await client.putRecord({ streamName, partitionKey: 'acct-1', payload: { orderSeq: 1, amountPence: 9000 } });
      await client.splitShard(streamName, streamRes.value.shards[0]!.id);
      clock.advanceSeconds(10);
      await client.putRecord({ streamName, partitionKey: 'acct-1', payload: { orderSeq: 2, amountPence: 12000 } });

      await client.setTargetHealth(rule.value.id, 'tgt_fulfilment' as TargetId, false);
      const poll1 = await client.pollPipe(pipe.value.id);
      const poll2 = await client.pollPipe(pipe.value.id);
      expect(poll1.ok && poll2.ok).toBe(true);

      const dlq = await client.listDlqEntries('fulfilment-dlq');
      expect(dlq.length).toBeGreaterThanOrEqual(1);

      await client.setTargetHealth(rule.value.id, 'tgt_fulfilment' as TargetId, true);
      clock.advanceSeconds(30);
      const replay = await client.replayArchive(arc.value.id, tStart, clock.now());
      expect(replay.ok).toBe(true);
      if (replay.ok) expect(replay.value.replayedCount).toBe(2);
    } finally {
      guard.uninstall();
    }
  });
});
