import type { IsoTimestamp, IteratorType, KinesisRecord, KinesisShard, SequenceNumber, ShardId } from '@streambridge/core';

export function sliceShardRecords(params: {
  readonly records: readonly KinesisRecord[];
  readonly iteratorType: IteratorType;
  readonly sequenceNumber?: SequenceNumber;
  readonly timestamp?: IsoTimestamp;
  readonly limit: number;
}): readonly KinesisRecord[] {
  const { records, iteratorType, sequenceNumber, timestamp, limit } = params;
  const maxItems = Math.max(1, limit);

  if (iteratorType === 'LATEST') {
    return [];
  }

  if (iteratorType === 'TRIM_HORIZON') {
    return records.slice(0, maxItems);
  }

  if (iteratorType === 'AT_SEQUENCE_NUMBER' && sequenceNumber) {
    const idx = records.findIndex((r) => r.sequenceNumber === sequenceNumber);
    return idx >= 0 ? records.slice(idx, idx + maxItems) : [];
  }

  if (iteratorType === 'AFTER_SEQUENCE_NUMBER' && sequenceNumber) {
    const idx = records.findIndex((r) => r.sequenceNumber === sequenceNumber);
    return idx >= 0 ? records.slice(idx + 1, idx + 1 + maxItems) : [];
  }

  if (iteratorType === 'AT_TIMESTAMP' && timestamp) {
    const targetMs = Date.parse(timestamp);
    const idx = records.findIndex((r) => Date.parse(r.approximateArrivalAt) >= targetMs);
    return idx >= 0 ? records.slice(idx, idx + maxItems) : [];
  }

  return records.slice(0, maxItems);
}

export function orderShardsByLineage(shards: readonly KinesisShard[]): readonly KinesisShard[] {
  const byId = new Map(shards.map((s) => [s.id, s]));
  const visited = new Set<ShardId>();
  const ordered: KinesisShard[] = [];

  const visit = (shard: KinesisShard) => {
    if (visited.has(shard.id)) return;
    for (const parentId of shard.parentShardIds) {
      const parent = byId.get(parentId);
      if (parent) visit(parent);
    }
    visited.add(shard.id);
    ordered.push(shard);
  };

  for (const shard of shards) visit(shard);
  return ordered;
}
