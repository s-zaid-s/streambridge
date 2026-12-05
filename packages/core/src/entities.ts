import type {
  ArchiveId, ConsumerId, DlqEntryId, EventBusName, EventId, IsoTimestamp,
  PipeId, ReplayId, ReplayStatus, RuleId, SequenceNumber, ShardId, ShardStatus,
  StreamName, TargetId, TargetKind,
} from './primitives.js';

export interface HashKeyRange {
  readonly startInclusive: number;
  readonly endInclusive: number;
}

export interface KinesisShard {
  readonly id: ShardId;
  readonly streamName: StreamName;
  readonly hashRange: HashKeyRange;
  readonly parentShardIds: readonly ShardId[];
  readonly status: ShardStatus;
  readonly nextSequence: number;
  readonly createdAt: IsoTimestamp;
  readonly closedAt?: IsoTimestamp;
}

export interface KinesisStream {
  readonly name: StreamName;
  readonly retentionHours: number;
  readonly shards: readonly KinesisShard[];
  readonly createdAt: IsoTimestamp;
  readonly updatedAt: IsoTimestamp;
}

export interface KinesisRecord {
  readonly streamName: StreamName;
  readonly shardId: ShardId;
  readonly sequenceNumber: SequenceNumber;
  readonly partitionKey: string;
  readonly hashKey: number;
  readonly payload: Readonly<Record<string, unknown>>;
  readonly approximateArrivalAt: IsoTimestamp;
}

export interface ConsumerCheckpoint {
  readonly consumerId: ConsumerId;
  readonly streamName: StreamName;
  readonly shardId: ShardId;
  readonly lastSequenceNumber: SequenceNumber;
  readonly updatedAt: IsoTimestamp;
}

export type NumericComparison = readonly [string, number, ...(string | number)[]];

export type PatternLeafCondition =
  | string
  | number
  | boolean
  | null
  | { readonly prefix: string }
  | { readonly suffix: string }
  | { readonly 'anything-but': string | number | readonly (string | number)[] }
  | { readonly numeric: NumericComparison }
  | { readonly exists: boolean };

export interface EventPattern {
  readonly [field: string]: readonly PatternLeafCondition[] | EventPattern;
}

export interface RetryPolicy {
  readonly maxRetryAttempts: number;
  readonly maxEventAgeSeconds: number;
  readonly baseBackoffSeconds: number;
}

export interface InputTransformer {
  readonly inputPathsMap: Readonly<Record<string, string>>;
  readonly template: string;
}

export interface EventTarget {
  readonly id: TargetId;
  readonly name: string;
  readonly kind: TargetKind;
  readonly destination: string;
  readonly retryPolicy: RetryPolicy;
  readonly dlqName?: string;
  readonly inputTransformer?: InputTransformer;
  readonly healthy: boolean;
}

export interface EventRule {
  readonly id: RuleId;
  readonly busName: EventBusName;
  readonly name: string;
  readonly pattern: EventPattern;
  readonly targets: readonly EventTarget[];
  readonly enabled: boolean;
  readonly createdAt: IsoTimestamp;
}

export interface EventBus {
  readonly name: EventBusName;
  readonly description: string;
  readonly createdAt: IsoTimestamp;
}

export interface EventEnvelope {
  readonly id: EventId;
  readonly busName: EventBusName;
  readonly source: string;
  readonly detailType: string;
  readonly detail: Readonly<Record<string, unknown>>;
  readonly resources: readonly string[];
  readonly time: IsoTimestamp;
  readonly replayName?: string;
}

export interface EventBridgePipe {
  readonly id: PipeId;
  readonly name: string;
  readonly sourceStream: StreamName;
  readonly consumerId: ConsumerId;
  readonly targetBus: EventBusName;
  readonly eventSource: string;
  readonly detailType: string;
  readonly filterPattern?: EventPattern;
  readonly batchSize: number;
  readonly enabled: boolean;
  readonly createdAt: IsoTimestamp;
}

export interface EventArchive {
  readonly id: ArchiveId;
  readonly name: string;
  readonly busName: EventBusName;
  readonly filterPattern?: EventPattern;
  readonly retentionDays: number;
  readonly createdAt: IsoTimestamp;
}

export interface ReplayExecution {
  readonly id: ReplayId;
  readonly archiveId: ArchiveId;
  readonly busName: EventBusName;
  readonly startTime: IsoTimestamp;
  readonly endTime: IsoTimestamp;
  readonly replayedCount: number;
  readonly status: ReplayStatus;
  readonly startedAt: IsoTimestamp;
  readonly completedAt?: IsoTimestamp;
}

export interface DeliveryReceipt {
  readonly eventId: EventId;
  readonly ruleId: RuleId;
  readonly targetId: TargetId;
  readonly destination: string;
  readonly attempts: number;
  readonly succeeded: boolean;
  readonly transformedBody?: string;
  readonly errorMessage?: string;
  readonly deliveredAt: IsoTimestamp;
}

export interface DeadLetterEntry {
  readonly id: DlqEntryId;
  readonly dlqName: string;
  readonly event: EventEnvelope;
  readonly ruleId: RuleId;
  readonly targetId: TargetId;
  readonly attempts: number;
  readonly failureReason: string;
  readonly quarantinedAt: IsoTimestamp;
}
