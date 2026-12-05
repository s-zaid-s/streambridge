import {
  DomainError, err, ok, parseStreamName, validatePartitionKey, validateShardCount,
  type IEventBus, type KinesisRecord, type KinesisStream, type Result,
  type ShardId, type StreamName,
} from '@streambridge/core';
import type { GetRecordsInput, IClock, IUnitOfWork, PutRecordInput } from '@streambridge/ports';
import {
  createInitialShards, formatSequenceNumber, hashPartitionKey,
  mergeAdjacentShardsInTopology, routeHashKeyToOpenShard, sliceShardRecords,
  splitShardInTopology,
} from '@streambridge/kinesis-engine';

export class KinesisStreamService {
  constructor(
    private readonly uow: IUnitOfWork,
    private readonly clock: IClock,
    private readonly events: IEventBus
  ) {}

  async createStream(rawName: string, shardCount: number, retentionHours = 24): Promise<Result<KinesisStream>> {
    const nameRes = parseStreamName(rawName);
    if (!nameRes.ok) return nameRes;
    const shardRes = validateShardCount(shardCount);
    if (!shardRes.ok) return shardRes;
    if (retentionHours < 24 || retentionHours > 8760) {
      return err(new DomainError('VALIDATION_ERROR', 'Retention hours must be between 24 and 8760.'));
    }

    return this.uow.runInTransaction(async (repos) => {
      if (await repos.streams.findByName(nameRes.value)) {
        return err(new DomainError('CONFLICT', `Stream "${nameRes.value}" already exists.`));
      }
      const now = this.clock.now();
      const stream: KinesisStream = {
        name: nameRes.value,
        retentionHours,
        shards: createInitialShards(nameRes.value, shardCount, now),
        createdAt: now,
        updatedAt: now,
      };
      await repos.streams.save(stream);
      this.events.publish({ type: 'StreamCreated', streamName: stream.name, shardCount, at: now });
      return ok(stream);
    });
  }

  async getStream(name: StreamName): Promise<Result<KinesisStream>> {
    return this.uow.runInTransaction(async (repos) => {
      const stream = await repos.streams.findByName(name);
      return stream ? ok(stream) : err(new DomainError('NOT_FOUND', `Stream "${name}" not found.`));
    });
  }

  async putRecord(input: PutRecordInput): Promise<Result<KinesisRecord>> {
    const keyRes = validatePartitionKey(input.partitionKey);
    if (!keyRes.ok) return keyRes;

    return this.uow.runInTransaction(async (repos) => {
      const stream = await repos.streams.findByName(input.streamName);
      if (!stream) return err(new DomainError('NOT_FOUND', `Stream "${input.streamName}" not found.`));

      const hashKey = hashPartitionKey(keyRes.value);
      const shard = routeHashKeyToOpenShard(stream, hashKey);
      if (!shard) return err(new DomainError('SHARD_CLOSED', `No OPEN shard covers hash key ${hashKey}.`));

      const shardIndex = stream.shards.findIndex((s) => s.id === shard.id);
      const sequenceNumber = formatSequenceNumber(shardIndex, shard.nextSequence);
      const now = this.clock.now();

      const record: KinesisRecord = {
        streamName: stream.name,
        shardId: shard.id,
        sequenceNumber,
        partitionKey: keyRes.value,
        hashKey,
        payload: { ...input.payload },
        approximateArrivalAt: now,
      };

      const nextShards = stream.shards.map((s) =>
        s.id === shard.id ? { ...s, nextSequence: s.nextSequence + 1 } : s
      );
      await repos.streams.save({ ...stream, shards: nextShards, updatedAt: now });
      await repos.records.append(record);
      this.events.publish({
        type: 'RecordAppended',
        streamName: stream.name,
        shardId: shard.id,
        sequenceNumber,
        at: now,
      });
      return ok(record);
    });
  }

  async getRecords(input: GetRecordsInput): Promise<Result<readonly KinesisRecord[]>> {
    return this.uow.runInTransaction(async (repos) => {
      const stream = await repos.streams.findByName(input.streamName);
      if (!stream) return err(new DomainError('NOT_FOUND', `Stream "${input.streamName}" not found.`));
      const records = await repos.records.listByShard(input.streamName, input.shardId);
      return ok(
        sliceShardRecords({
          records,
          iteratorType: input.iteratorType,
          ...(input.sequenceNumber ? { sequenceNumber: input.sequenceNumber } : {}),
          ...(input.timestamp ? { timestamp: input.timestamp } : {}),
          limit: input.limit ?? 100,
        })
      );
    });
  }

  async splitShard(streamName: StreamName, shardId: ShardId, splitHashKey?: number): Promise<Result<KinesisStream>> {
    return this.uow.runInTransaction(async (repos) => {
      const stream = await repos.streams.findByName(streamName);
      if (!stream) return err(new DomainError('NOT_FOUND', `Stream "${streamName}" not found.`));
      const now = this.clock.now();
      const res = splitShardInTopology(stream, shardId, now, splitHashKey);
      if (!res.ok) return res;
      await repos.streams.save(res.value.stream);
      this.events.publish({
        type: 'ShardSplit',
        streamName,
        parentShardId: shardId,
        childShardIds: res.value.childShardIds,
        at: now,
      });
      return ok(res.value.stream);
    });
  }

  async mergeShards(streamName: StreamName, shardA: ShardId, shardB: ShardId): Promise<Result<KinesisStream>> {
    return this.uow.runInTransaction(async (repos) => {
      const stream = await repos.streams.findByName(streamName);
      if (!stream) return err(new DomainError('NOT_FOUND', `Stream "${streamName}" not found.`));
      const now = this.clock.now();
      const res = mergeAdjacentShardsInTopology(stream, shardA, shardB, now);
      if (!res.ok) return res;
      await repos.streams.save(res.value.stream);
      this.events.publish({
        type: 'ShardMerged',
        streamName,
        parentShardIds: [shardA, shardB],
        childShardId: res.value.childShardId,
        at: now,
      });
      return ok(res.value.stream);
    });
  }
}
