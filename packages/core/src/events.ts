import type {
  ArchiveId, DlqEntryId, EventBusName, EventId, IsoTimestamp, PipeId,
  ReplayId, SequenceNumber, ShardId, StreamName, TargetId,
} from './primitives.js';

export type DomainEvent =
  | { type: 'StreamCreated'; streamName: StreamName; shardCount: number; at: IsoTimestamp }
  | { type: 'ShardSplit'; streamName: StreamName; parentShardId: ShardId; childShardIds: readonly ShardId[]; at: IsoTimestamp }
  | { type: 'ShardMerged'; streamName: StreamName; parentShardIds: readonly ShardId[]; childShardId: ShardId; at: IsoTimestamp }
  | { type: 'RecordAppended'; streamName: StreamName; shardId: ShardId; sequenceNumber: SequenceNumber; at: IsoTimestamp }
  | { type: 'EventPublished'; busName: EventBusName; eventId: EventId; matchedRuleCount: number; at: IsoTimestamp }
  | { type: 'TargetDelivered'; eventId: EventId; targetId: TargetId; attempts: number; at: IsoTimestamp }
  | { type: 'DeadLetterQueued'; dlqEntryId: DlqEntryId; eventId: EventId; dlqName: string; at: IsoTimestamp }
  | { type: 'PipeFlushed'; pipeId: PipeId; recordsRead: number; eventsForwarded: number; at: IsoTimestamp }
  | { type: 'ArchiveReplayed'; replayId: ReplayId; archiveId: ArchiveId; replayedCount: number; at: IsoTimestamp };

export type DomainEventListener = (event: DomainEvent) => void;

export interface IEventBus {
  publish(event: DomainEvent): void;
  subscribe(listener: DomainEventListener): () => void;
}
