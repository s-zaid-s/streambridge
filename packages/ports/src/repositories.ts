import type {
  ArchiveId, ConsumerCheckpoint, ConsumerId, DeadLetterEntry, DeliveryReceipt,
  EventArchive, EventBridgePipe, EventBus, EventBusName, EventEnvelope,
  EventRule, KinesisRecord, KinesisStream, PipeId, ReplayExecution, RuleId,
  ShardId, StreamName,
} from '@streambridge/core';

export interface IKinesisStreamRepository {
  findByName(name: StreamName): Promise<KinesisStream | null>;
  listAll(): Promise<readonly KinesisStream[]>;
  save(stream: KinesisStream): Promise<void>;
}

export interface IKinesisRecordRepository {
  append(record: KinesisRecord): Promise<void>;
  listByShard(streamName: StreamName, shardId: ShardId): Promise<readonly KinesisRecord[]>;
  listByStream(streamName: StreamName): Promise<readonly KinesisRecord[]>;
}

export interface ICheckpointRepository {
  find(consumerId: ConsumerId, streamName: StreamName, shardId: ShardId): Promise<ConsumerCheckpoint | null>;
  listByConsumer(consumerId: ConsumerId, streamName: StreamName): Promise<readonly ConsumerCheckpoint[]>;
  save(checkpoint: ConsumerCheckpoint): Promise<void>;
}

export interface IEventBusRepository {
  findByName(name: EventBusName): Promise<EventBus | null>;
  listAll(): Promise<readonly EventBus[]>;
  save(bus: EventBus): Promise<void>;
}

export interface IEventRuleRepository {
  findById(id: RuleId): Promise<EventRule | null>;
  listByBus(busName: EventBusName): Promise<readonly EventRule[]>;
  save(rule: EventRule): Promise<void>;
}

export interface IPipeRepository {
  findById(id: PipeId): Promise<EventBridgePipe | null>;
  listAll(): Promise<readonly EventBridgePipe[]>;
  save(pipe: EventBridgePipe): Promise<void>;
}

export interface IArchiveRepository {
  findById(id: ArchiveId): Promise<EventArchive | null>;
  listByBus(busName: EventBusName): Promise<readonly EventArchive[]>;
  save(archive: EventArchive): Promise<void>;
  appendEvent(archiveId: ArchiveId, event: EventEnvelope): Promise<void>;
  listEvents(archiveId: ArchiveId): Promise<readonly EventEnvelope[]>;
  saveReplay(replay: ReplayExecution): Promise<void>;
}

export interface IDeliveryLogRepository {
  appendReceipt(receipt: DeliveryReceipt): Promise<void>;
  listReceipts(): Promise<readonly DeliveryReceipt[]>;
  appendDlq(entry: DeadLetterEntry): Promise<void>;
  listDlq(dlqName?: string): Promise<readonly DeadLetterEntry[]>;
}

export interface IRepositoryRegistry {
  readonly streams: IKinesisStreamRepository;
  readonly records: IKinesisRecordRepository;
  readonly checkpoints: ICheckpointRepository;
  readonly buses: IEventBusRepository;
  readonly rules: IEventRuleRepository;
  readonly pipes: IPipeRepository;
  readonly archives: IArchiveRepository;
  readonly deliveries: IDeliveryLogRepository;
}

export interface IUnitOfWork {
  runInTransaction<T>(work: (repos: IRepositoryRegistry) => Promise<T>): Promise<T>;
}
