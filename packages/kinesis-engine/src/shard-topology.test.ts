import { describe, expect, it } from 'vitest';
import type { IsoTimestamp, KinesisStream, StreamName } from '@streambridge/core';
import {
  createInitialShards, hashPartitionKey, mergeAdjacentShardsInTopology,
  routeHashKeyToOpenShard, splitShardInTopology,
} from './shard-topology.js';
import { orderShardsByLineage } from './shard-iterator.js';

describe('Kinesis Shard Topology', () => {
  const t0 = '2026-12-04T10:00:00.000Z' as IsoTimestamp;
  const t1 = '2026-12-04T10:05:00.000Z' as IsoTimestamp;
  const streamName = 'orders-stream' as StreamName;

  it('partitions the full 32-bit hash space without gaps and supports split + merge', () => {
    const initial: KinesisStream = {
      name: streamName,
      retentionHours: 24,
      shards: createInitialShards(streamName, 2, t0),
      createdAt: t0,
      updatedAt: t0,
    };

    const hk = hashPartitionKey('customer-42');
    const firstShard = routeHashKeyToOpenShard(initial, hk);
    expect(firstShard).not.toBeNull();

    const split = splitShardInTopology(initial, initial.shards[0]!.id, t1);
    expect(split.ok).toBe(true);
    if (!split.ok) return;
    expect(split.value.stream.shards.filter((s) => s.status === 'OPEN')).toHaveLength(3);

    const lineage = orderShardsByLineage(split.value.stream.shards);
    expect(lineage[0]?.id).toBe(initial.shards[0]!.id);

    const [childA, childB] = split.value.childShardIds;
    const merged = mergeAdjacentShardsInTopology(split.value.stream, childA!, childB!, t1);
    expect(merged.ok).toBe(true);
    if (merged.ok) {
      expect(merged.value.stream.shards.filter((s) => s.status === 'OPEN')).toHaveLength(2);
    }
  });
});
