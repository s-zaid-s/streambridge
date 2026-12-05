import type {
  EventBridgePipe, EventEnvelope, EventId, IsoTimestamp, KinesisRecord,
  KinesisStream, SequenceNumber, ShardId,
} from '@streambridge/core';
import type { IIdGenerator, IPatternMatcher } from '@streambridge/ports';
import { orderShardsByLineage } from '@streambridge/kinesis-engine';

export interface PipeBatchPlan {
  readonly readRecords: readonly KinesisRecord[];
  readonly filteredEvents: readonly EventEnvelope[];
  readonly filteredOutCount: number;
  readonly updatedCheckpoints: ReadonlyMap<ShardId, SequenceNumber>;
}

export function planPipeBatch(params: {
  readonly pipe: EventBridgePipe;
  readonly stream: KinesisStream;
  readonly recordsByShard: ReadonlyMap<ShardId, readonly KinesisRecord[]>;
  readonly checkpointsByShard: ReadonlyMap<ShardId, SequenceNumber>;
  readonly matcher: IPatternMatcher;
  readonly ids: IIdGenerator;
  readonly now: IsoTimestamp;
}): PipeBatchPlan {
  const { pipe, stream, recordsByShard, checkpointsByShard, matcher, ids, now } = params;
  const orderedShards = orderShardsByLineage(stream.shards);
  const drainedShards = new Set<ShardId>();

  const readRecords: KinesisRecord[] = [];
  const filteredEvents: EventEnvelope[] = [];
  let filteredOutCount = 0;
  const updatedCheckpoints = new Map<ShardId, SequenceNumber>();

  for (const shard of orderedShards) {
    const records = recordsByShard.get(shard.id) ?? [];
    const lastSeq = checkpointsByShard.get(shard.id);
    const startIdx = lastSeq ? records.findIndex((r) => r.sequenceNumber === lastSeq) + 1 : 0;
    const remainingOnShard = records.slice(Math.max(0, startIdx));

    if (shard.parentShardIds.some((parentId) => !drainedShards.has(parentId))) {
      continue;
    }

    const room = Math.max(0, pipe.batchSize - readRecords.length);
    const taken = remainingOnShard.slice(0, room);

    for (const record of taken) {
      readRecords.push(record);
      updatedCheckpoints.set(shard.id, record.sequenceNumber);

      const envelope: EventEnvelope = {
        id: ids.nextId('evt') as EventId,
        busName: pipe.targetBus,
        source: pipe.eventSource,
        detailType: pipe.detailType,
        detail: {
          ...record.payload,
          _kinesis: {
            streamName: record.streamName,
            shardId: record.shardId,
            sequenceNumber: record.sequenceNumber,
            partitionKey: record.partitionKey,
          },
        },
        resources: [`arn:streambridge:kinesis:${record.streamName}:${record.shardId}`],
        time: now,
      };

      if (!pipe.filterPattern || matcher.matches(envelope, pipe.filterPattern)) {
        filteredEvents.push(envelope);
      } else {
        filteredOutCount += 1;
      }
    }

    const shardFullyConsumed = startIdx + taken.length >= records.length;
    if (shard.status === 'CLOSED' && shardFullyConsumed) {
      drainedShards.add(shard.id);
    }

    if (readRecords.length >= pipe.batchSize) break;
  }

  return {
    readRecords,
    filteredEvents,
    filteredOutCount,
    updatedCheckpoints,
  };
}
