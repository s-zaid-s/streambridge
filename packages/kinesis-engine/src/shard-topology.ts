import {
  DomainError, err, ok,
  type IsoTimestamp, type KinesisShard, type KinesisStream, type Result,
  type SequenceNumber, type ShardId, type StreamName,
} from '@streambridge/core';

export const MAX_HASH_KEY = 0xffffffff;

export function hashPartitionKey(partitionKey: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < partitionKey.length; i++) {
    hash ^= partitionKey.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}

export function formatShardId(index: number): ShardId {
  return `shardId-${String(index).padStart(12, '0')}` as ShardId;
}

export function formatSequenceNumber(shardIndex: number, seq: number): SequenceNumber {
  return `${String(shardIndex).padStart(6, '0')}-${String(seq).padStart(12, '0')}` as SequenceNumber;
}

export function createInitialShards(
  streamName: StreamName,
  shardCount: number,
  createdAt: IsoTimestamp
): readonly KinesisShard[] {
  const span = Math.floor((MAX_HASH_KEY + 1) / shardCount);
  const shards: KinesisShard[] = [];

  for (let i = 0; i < shardCount; i++) {
    const startInclusive = i * span;
    const endInclusive = i === shardCount - 1 ? MAX_HASH_KEY : (i + 1) * span - 1;
    shards.push({
      id: formatShardId(i),
      streamName,
      hashRange: { startInclusive, endInclusive },
      parentShardIds: [],
      status: 'OPEN',
      nextSequence: 1,
      createdAt,
    });
  }

  return shards;
}

export function routeHashKeyToOpenShard(stream: KinesisStream, hashKey: number): KinesisShard | null {
  for (const shard of stream.shards) {
    if (shard.status !== 'OPEN') continue;
    if (hashKey >= shard.hashRange.startInclusive && hashKey <= shard.hashRange.endInclusive) {
      return shard;
    }
  }
  return null;
}

export function splitShardInTopology(
  stream: KinesisStream,
  shardId: ShardId,
  now: IsoTimestamp,
  explicitSplitKey?: number
): Result<{ readonly stream: KinesisStream; readonly childShardIds: readonly ShardId[] }> {
  const target = stream.shards.find((s) => s.id === shardId);
  if (!target) {
    return err(new DomainError('NOT_FOUND', `Shard "${shardId}" not found in stream "${stream.name}".`));
  }
  if (target.status !== 'OPEN') {
    return err(new DomainError('SHARD_CLOSED', `Shard "${shardId}" is already closed.`));
  }

  const { startInclusive, endInclusive } = target.hashRange;
  if (endInclusive - startInclusive < 1) {
    return err(new DomainError('VALIDATION_ERROR', `Shard "${shardId}" hash range is too narrow to split.`));
  }

  const mid = explicitSplitKey ?? Math.floor((startInclusive + endInclusive) / 2) + 1;
  if (mid <= startInclusive || mid > endInclusive) {
    return err(new DomainError('VALIDATION_ERROR', `Split hash key ${mid} must fall strictly inside shard range.`));
  }

  const nextIdx = stream.shards.length;
  const childA: KinesisShard = {
    id: formatShardId(nextIdx),
    streamName: stream.name,
    hashRange: { startInclusive, endInclusive: mid - 1 },
    parentShardIds: [target.id],
    status: 'OPEN',
    nextSequence: 1,
    createdAt: now,
  };
  const childB: KinesisShard = {
    id: formatShardId(nextIdx + 1),
    streamName: stream.name,
    hashRange: { startInclusive: mid, endInclusive },
    parentShardIds: [target.id],
    status: 'OPEN',
    nextSequence: 1,
    createdAt: now,
  };

  const nextShards = stream.shards.map((s) =>
    s.id === target.id ? { ...s, status: 'CLOSED' as const, closedAt: now } : s
  );
  nextShards.push(childA, childB);

  return ok({
    stream: { ...stream, shards: nextShards, updatedAt: now },
    childShardIds: [childA.id, childB.id],
  });
}

export function mergeAdjacentShardsInTopology(
  stream: KinesisStream,
  shardIdA: ShardId,
  shardIdB: ShardId,
  now: IsoTimestamp
): Result<{ readonly stream: KinesisStream; readonly childShardId: ShardId }> {
  const a = stream.shards.find((s) => s.id === shardIdA);
  const b = stream.shards.find((s) => s.id === shardIdB);
  if (!a || !b) {
    return err(new DomainError('NOT_FOUND', 'Both shards must exist to merge.'));
  }
  if (a.status !== 'OPEN' || b.status !== 'OPEN') {
    return err(new DomainError('SHARD_CLOSED', 'Only OPEN shards can be merged.'));
  }

  const [left, right] = a.hashRange.startInclusive < b.hashRange.startInclusive ? [a, b] : [b, a];
  if (left.hashRange.endInclusive + 1 !== right.hashRange.startInclusive) {
    return err(new DomainError('VALIDATION_ERROR', 'Only adjacent hash-key shards can be merged.'));
  }

  const child: KinesisShard = {
    id: formatShardId(stream.shards.length),
    streamName: stream.name,
    hashRange: { startInclusive: left.hashRange.startInclusive, endInclusive: right.hashRange.endInclusive },
    parentShardIds: [left.id, right.id],
    status: 'OPEN',
    nextSequence: 1,
    createdAt: now,
  };

  const nextShards = stream.shards.map((s) =>
    s.id === left.id || s.id === right.id ? { ...s, status: 'CLOSED' as const, closedAt: now } : s
  );
  nextShards.push(child);

  return ok({
    stream: { ...stream, shards: nextShards, updatedAt: now },
    childShardId: child.id,
  });
}
