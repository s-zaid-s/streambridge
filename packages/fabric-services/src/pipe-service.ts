import {
  DomainError, err, ok,
  type DeliveryReceipt, type EventBridgePipe, type IEventBus,
  type KinesisRecord, type PipeId, type Result, type SequenceNumber, type ShardId,
} from '@streambridge/core';
import type {
  CreatePipeInput, IClock, IIdGenerator, IPatternMatcher, IUnitOfWork, PipePollResult,
} from '@streambridge/ports';
import { planPipeBatch } from '@streambridge/pipe-engine';
import type { EventBridgeBusService } from './eventbridge-service.js';

export class EventBridgePipeService {
  constructor(
    private readonly uow: IUnitOfWork,
    private readonly busService: EventBridgeBusService,
    private readonly matcher: IPatternMatcher,
    private readonly clock: IClock,
    private readonly ids: IIdGenerator,
    private readonly events: IEventBus
  ) {}

  async createPipe(input: CreatePipeInput): Promise<Result<EventBridgePipe>> {
    return this.uow.runInTransaction(async (repos) => {
      if (!(await repos.streams.findByName(input.sourceStream))) {
        return err(new DomainError('NOT_FOUND', `Source Kinesis stream "${input.sourceStream}" not found.`));
      }
      if (!(await repos.buses.findByName(input.targetBus))) {
        return err(new DomainError('NOT_FOUND', `Target EventBus "${input.targetBus}" not found.`));
      }
      const pipe: EventBridgePipe = {
        id: this.ids.nextId('pipe') as PipeId,
        name: input.name.trim(),
        sourceStream: input.sourceStream,
        consumerId: input.consumerId,
        targetBus: input.targetBus,
        eventSource: input.eventSource.trim(),
        detailType: input.detailType.trim(),
        ...(input.filterPattern ? { filterPattern: input.filterPattern } : {}),
        batchSize: Math.max(1, Math.min(500, input.batchSize ?? 50)),
        enabled: true,
        createdAt: this.clock.now(),
      };
      await repos.pipes.save(pipe);
      return ok(pipe);
    });
  }

  async pollPipe(pipeId: PipeId): Promise<Result<PipePollResult>> {
    const context = await this.uow.runInTransaction(async (repos) => {
      const pipe = await repos.pipes.findById(pipeId);
      if (!pipe) return err(new DomainError('NOT_FOUND', `Pipe "${pipeId}" not found.`));
      const stream = await repos.streams.findByName(pipe.sourceStream);
      if (!stream) return err(new DomainError('NOT_FOUND', `Stream "${pipe.sourceStream}" not found.`));

      const recordsByShard = new Map<ShardId, readonly KinesisRecord[]>();
      for (const shard of stream.shards) {
        recordsByShard.set(shard.id, await repos.records.listByShard(stream.name, shard.id));
      }
      const existingCheckpoints = await repos.checkpoints.listByConsumer(pipe.consumerId, stream.name);
      const checkpointsByShard = new Map<ShardId, SequenceNumber>(
        existingCheckpoints.map((cp) => [cp.shardId, cp.lastSequenceNumber])
      );
      return ok({ pipe, stream, recordsByShard, checkpointsByShard });
    });

    if (!context.ok) return context;
    const { pipe, stream, recordsByShard, checkpointsByShard } = context.value;
    if (!pipe.enabled) {
      return ok({ pipeId, recordsRead: 0, recordsFilteredOut: 0, eventsForwarded: 0, receipts: [] });
    }

    const now = this.clock.now();
    const plan = planPipeBatch({
      pipe,
      stream,
      recordsByShard,
      checkpointsByShard,
      matcher: this.matcher,
      ids: this.ids,
      now,
    });

    const receipts: DeliveryReceipt[] = [];
    for (const evt of plan.filteredEvents) {
      const pub = await this.busService.putEvent({
        busName: evt.busName,
        source: evt.source,
        detailType: evt.detailType,
        detail: evt.detail,
        resources: evt.resources,
      });
      if (pub.ok) receipts.push(...pub.value.receipts);
    }

    await this.uow.runInTransaction(async (repos) => {
      for (const [shardId, lastSequenceNumber] of plan.updatedCheckpoints.entries()) {
        await repos.checkpoints.save({
          consumerId: pipe.consumerId,
          streamName: stream.name,
          shardId,
          lastSequenceNumber,
          updatedAt: now,
        });
      }
    });

    this.events.publish({
      type: 'PipeFlushed',
      pipeId,
      recordsRead: plan.readRecords.length,
      eventsForwarded: plan.filteredEvents.length,
      at: now,
    });

    return ok({
      pipeId,
      recordsRead: plan.readRecords.length,
      recordsFilteredOut: plan.filteredOutCount,
      eventsForwarded: plan.filteredEvents.length,
      receipts,
    });
  }
}
