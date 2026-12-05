import type { ConsumerId, EventBusName, StreamName, TargetId } from '@streambridge/core';
import { createOfflineStreamBridgeClient } from '@streambridge/client';
import { verifyPerPartitionKeyOrdering } from '@streambridge/pipe-engine';
import { InMemoryFabricStore, ManualClock, OfflineNetworkGuard } from '@streambridge/storage-offline';

export interface FabricChaosReport {
  readonly seed: number;
  readonly totalRecordsIngested: number;
  readonly totalDeliveredSuccess: number;
  readonly totalDlqQuarantined: number;
  readonly shardSplitsExecuted: number;
  readonly orderingViolationCount: number;
  readonly zeroEventsLost: boolean;
}

function createMulberry32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state += 0x6d2b79f5;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t ^= t + Math.imul(t ^ (t >>> 7), 61 | t);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export async function runDeterministicFabricChaos(
  seed = 20261204,
  recordCount = 120
): Promise<FabricChaosReport> {
  const guard = new OfflineNetworkGuard();
  guard.install();
  try {
    const rng = createMulberry32(seed);
    const clock = new ManualClock('2026-12-04T08:00:00.000Z');
    const store = new InMemoryFabricStore();
    const client = createOfflineStreamBridgeClient({ clock, store });

    const streamName = 'ledger-events' as StreamName;
    const busName = 'routing-bus' as EventBusName;
    const targetId = 'tgt_sink' as TargetId;

    const streamRes = await client.createStream(streamName, 2);
    if (!streamRes.ok) throw streamRes.error;
    await client.createEventBus(busName, 'Chaos routing bus');

    const ruleRes = await client.putRule({
      busName,
      name: 'route-all-orders',
      pattern: { source: ['com.chaos.producer'] },
      targets: [{
        id: targetId,
        name: 'downstream-sink',
        kind: 'WEBHOOK_SIM',
        destination: 'sink://orders',
        retryPolicy: { maxRetryAttempts: 2, maxEventAgeSeconds: 300, baseBackoffSeconds: 2 },
        dlqName: 'chaos-dlq',
        healthy: true,
      }],
    });
    if (!ruleRes.ok) throw ruleRes.error;

    const pipeRes = await client.createPipe({
      name: 'kinesis-to-eb',
      sourceStream: streamName,
      consumerId: 'chaos-pipe-consumer' as ConsumerId,
      targetBus: busName,
      eventSource: 'com.chaos.producer',
      detailType: 'OrderEvent',
      batchSize: 15,
    });
    if (!pipeRes.ok) throw pipeRes.error;

    const archiveRes = await client.createArchive(busName, 'all-chaos-events', 7);
    if (!archiveRes.ok) throw archiveRes.error;

    const seqByKey = new Map<string, number>();
    let shardSplitsExecuted = 0;

    for (let i = 0; i < recordCount; i++) {
      clock.advanceSeconds(1);
      const key = `tenant-${Math.floor(rng() * 8)}`;
      const nextSeq = (seqByKey.get(key) ?? 0) + 1;
      seqByKey.set(key, nextSeq);

      await client.putRecord({
        streamName,
        partitionKey: key,
        payload: { orderSeq: nextSeq, amountPence: Math.floor(rng() * 20000) + 500 },
      });

      if (i === 35 || i === 75) {
        const latestStream = await client.getStream(streamName);
        if (latestStream.ok) {
          const openShard = latestStream.value.shards.find((s) => s.status === 'OPEN');
          if (openShard) {
            const split = await client.splitShard(streamName, openShard.id);
            if (split.ok) shardSplitsExecuted += 1;
          }
        }
      }

      const targetHealthy = !(i >= 50 && i < 65);
      await client.setTargetHealth(ruleRes.value.id, targetId, targetHealthy);

      if ((i + 1) % 10 === 0) {
        await client.pollPipe(pipeRes.value.id);
      }
    }

    for (let flush = 0; flush < 12; flush++) {
      const polled = await client.pollPipe(pipeRes.value.id);
      if (polled.ok && polled.value.recordsRead === 0) break;
    }

    const receipts = await client.listDeliveryReceipts();
    const dlq = await client.listDlqEntries('chaos-dlq');
    const archived = await store.repositories.archives.listEvents(archiveRes.value.id);
    const orderingViolations = verifyPerPartitionKeyOrdering(archived);

    const totalDeliveredSuccess = receipts.filter((r) => r.succeeded).length;
    const totalDlqQuarantined = dlq.length;

    return {
      seed,
      totalRecordsIngested: recordCount,
      totalDeliveredSuccess,
      totalDlqQuarantined,
      shardSplitsExecuted,
      orderingViolationCount: orderingViolations.length,
      zeroEventsLost: totalDeliveredSuccess + totalDlqQuarantined === recordCount,
    };
  } finally {
    guard.uninstall();
  }
}
