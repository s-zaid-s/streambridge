import type {
  ArchiveId, ConsumerId, DeadLetterEntry, DeliveryReceipt, EventArchive,
  EventBridgePipe, EventBus, EventBusName, EventEnvelope, EventPattern,
  EventRule, EventTarget, IsoTimestamp, IteratorType, KinesisRecord,
  KinesisStream, PipeId, ReplayExecution, Result, RuleId, SequenceNumber,
  ShardId, StreamName, TargetId,
} from '@streambridge/core';

export interface IClock {
  now(): IsoTimestamp;
}

export interface IIdGenerator {
  nextId(prefix: string): string;
}

export interface INetworkGuard {
  install(): void;
  uninstall(): void;
  isActive(): boolean;
}

export interface IPatternMatcher {
  matches(event: EventEnvelope, pattern: EventPattern): boolean;
}

export interface ITargetDispatcher {
  dispatch(
    event: EventEnvelope,
    rule: EventRule,
    target: EventTarget,
    now: IsoTimestamp
  ): Promise<DeliveryReceipt>;
}

export interface PutRecordInput {
  readonly streamName: StreamName;
  readonly partitionKey: string;
  readonly payload: Readonly<Record<string, unknown>>;
}

export interface GetRecordsInput {
  readonly streamName: StreamName;
  readonly shardId: ShardId;
  readonly iteratorType: IteratorType;
  readonly sequenceNumber?: SequenceNumber;
  readonly timestamp?: IsoTimestamp;
  readonly limit?: number;
}

export interface CreateRuleInput {
  readonly busName: EventBusName;
  readonly name: string;
  readonly pattern: EventPattern;
  readonly targets: readonly EventTarget[];
}

export interface PutEventInput {
  readonly busName: EventBusName;
  readonly source: string;
  readonly detailType: string;
  readonly detail: Readonly<Record<string, unknown>>;
  readonly resources?: readonly string[];
  readonly replayName?: string;
}

export interface CreatePipeInput {
  readonly name: string;
  readonly sourceStream: StreamName;
  readonly consumerId: ConsumerId;
  readonly targetBus: EventBusName;
  readonly eventSource: string;
  readonly detailType: string;
  readonly filterPattern?: EventPattern;
  readonly batchSize?: number;
}

export interface PipePollResult {
  readonly pipeId: PipeId;
  readonly recordsRead: number;
  readonly recordsFilteredOut: number;
  readonly eventsForwarded: number;
  readonly receipts: readonly DeliveryReceipt[];
}

export interface PublishEventResult {
  readonly event: EventEnvelope;
  readonly matchedRuleIds: readonly RuleId[];
  readonly receipts: readonly DeliveryReceipt[];
  readonly dlqEntries: readonly DeadLetterEntry[];
}

export interface IStreamBridgeClient {
  createStream(name: string, shardCount: number, retentionHours?: number): Promise<Result<KinesisStream>>;
  getStream(name: StreamName): Promise<Result<KinesisStream>>;
  putRecord(input: PutRecordInput): Promise<Result<KinesisRecord>>;
  getRecords(input: GetRecordsInput): Promise<Result<readonly KinesisRecord[]>>;
  splitShard(streamName: StreamName, shardId: ShardId, splitHashKey?: number): Promise<Result<KinesisStream>>;
  mergeShards(streamName: StreamName, shardA: ShardId, shardB: ShardId): Promise<Result<KinesisStream>>;
  createEventBus(name: string, description?: string): Promise<Result<EventBus>>;
  putRule(input: CreateRuleInput): Promise<Result<EventRule>>;
  setTargetHealth(ruleId: RuleId, targetId: TargetId, healthy: boolean): Promise<Result<EventRule>>;
  putEvent(input: PutEventInput): Promise<Result<PublishEventResult>>;
  createPipe(input: CreatePipeInput): Promise<Result<EventBridgePipe>>;
  pollPipe(pipeId: PipeId): Promise<Result<PipePollResult>>;
  createArchive(busName: EventBusName, name: string, retentionDays: number, filterPattern?: EventPattern): Promise<Result<EventArchive>>;
  replayArchive(archiveId: ArchiveId, startTime: IsoTimestamp, endTime: IsoTimestamp): Promise<Result<ReplayExecution>>;
  listDeliveryReceipts(): Promise<readonly DeliveryReceipt[]>;
  listDlqEntries(dlqName?: string): Promise<readonly DeadLetterEntry[]>;
}
