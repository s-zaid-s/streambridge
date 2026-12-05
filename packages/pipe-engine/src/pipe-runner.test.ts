import { describe, expect, it } from 'vitest';
import type {
  ConsumerId, EventBridgePipe, EventBusName, IsoTimestamp, KinesisRecord,
  KinesisStream, PipeId, SequenceNumber, ShardId, StreamName,
} from '@streambridge/core';
import { createInitialShards, formatSequenceNumber, hashPartitionKey, splitShardInTopology } from '@streambridge/kinesis-engine';
import { EventBridgePatternMatcher } from '@streambridge/eventbridge-engine';
import { verifyPerPartitionKeyOrdering } from './ordering-verifier.js';
import { planPipeBatch } from './pipe-runner.js';

describe('Pipe Batch Planner (Lineage Ordering)', () => {
  it('drains closed parent shard records strictly before reading child shard records', () => {
    const t0 = '2026-12-04T10:00:00.000Z' as IsoTimestamp;
    const t1 = '2026-12-04T10:01:00.000Z' as IsoTimestamp;
    const streamName = 'events-stream' as StreamName;
    const initial: KinesisStream = {
      name: streamName,
      retentionHours: 24,
      shards: createInitialShards(streamName, 1, t0),
      createdAt: t0,
      updatedAt: t0,
    };

    const split = splitShardInTopology(initial, initial.shards[0]!.id, t1);
    expect(split.ok).toBe(true);
    if (!split.ok) return;

    const parentId = initial.shards[0]!.id;
    const childId = split.value.childShardIds[0]!;
    const hk = hashPartitionKey('order-99');

    const parentRec: KinesisRecord = {
      streamName,
      shardId: parentId,
      sequenceNumber: formatSequenceNumber(0, 1),
      partitionKey: 'order-99',
      hashKey: hk,
      payload: { orderSeq: 1, stage: 'created' },
      approximateArrivalAt: t0,
    };
    const childRec: KinesisRecord = {
      streamName,
      shardId: childId,
      sequenceNumber: formatSequenceNumber(1, 1),
      partitionKey: 'order-99',
      hashKey: hk,
      payload: { orderSeq: 2, stage: 'settled' },
      approximateArrivalAt: t1,
    };

    const pipe: EventBridgePipe = {
      id: 'pipe_1' as PipeId,
      name: 'orders-pipe',
      sourceStream: streamName,
      consumerId: 'cons_1' as ConsumerId,
      targetBus: 'orders-bus' as EventBusName,
      eventSource: 'com.test.orders',
      detailType: 'OrderEvent',
      batchSize: 10,
      enabled: true,
      createdAt: t0,
    };

    let seq = 0;
    const ids = { nextId: (p: string) => `${p}_${++seq}` };
    const recordsByShard = new Map<ShardId, readonly KinesisRecord[]>([
      [parentId, [parentRec]],
      [childId, [childRec]],
    ]);

    const plan = planPipeBatch({
      pipe,
      stream: split.value.stream,
      recordsByShard,
      checkpointsByShard: new Map<ShardId, SequenceNumber>(),
      matcher: new EventBridgePatternMatcher(),
      ids,
      now: t1,
    });

    expect(plan.readRecords).toHaveLength(2);
    expect(plan.readRecords[0]?.shardId).toBe(parentId);
    expect(plan.readRecords[1]?.shardId).toBe(childId);
    expect(plan.filteredOutCount).toBe(0);
    expect(verifyPerPartitionKeyOrdering(plan.filteredEvents)).toHaveLength(0);
  });
});
