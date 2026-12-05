import type {
  ArchiveId, ConsumerCheckpoint, DeadLetterEntry, DeliveryReceipt,
  EventArchive, EventBridgePipe, EventBus, EventBusName, EventEnvelope,
  EventRule, KinesisRecord, KinesisStream, PipeId, ReplayExecution, RuleId,
  StreamName,
} from '@streambridge/core';
import type { IRepositoryRegistry, IUnitOfWork } from '@streambridge/ports';

export class InMemoryFabricStore implements IUnitOfWork {
  private streamsMap = new Map<StreamName, KinesisStream>();
  private recordsList: KinesisRecord[] = [];
  private checkpointsMap = new Map<string, ConsumerCheckpoint>();
  private busesMap = new Map<EventBusName, EventBus>();
  private rulesMap = new Map<RuleId, EventRule>();
  private pipesMap = new Map<PipeId, EventBridgePipe>();
  private archivesMap = new Map<ArchiveId, EventArchive>();
  private archiveEventsMap = new Map<ArchiveId, EventEnvelope[]>();
  private replaysList: ReplayExecution[] = [];
  private receiptsList: DeliveryReceipt[] = [];
  private dlqList: DeadLetterEntry[] = [];

  readonly repositories: IRepositoryRegistry = {
    streams: {
      findByName: async (name) => this.streamsMap.get(name) ?? null,
      listAll: async () => [...this.streamsMap.values()],
      save: async (stream) => { this.streamsMap.set(stream.name, stream); },
    },
    records: {
      append: async (record) => { this.recordsList.push(record); },
      listByShard: async (streamName, shardId) =>
        this.recordsList.filter((r) => r.streamName === streamName && r.shardId === shardId),
      listByStream: async (streamName) =>
        this.recordsList.filter((r) => r.streamName === streamName),
    },
    checkpoints: {
      find: async (consumerId, streamName, shardId) =>
        this.checkpointsMap.get(`${consumerId}::${streamName}::${shardId}`) ?? null,
      listByConsumer: async (consumerId, streamName) =>
        [...this.checkpointsMap.values()].filter(
          (c) => c.consumerId === consumerId && c.streamName === streamName
        ),
      save: async (cp) => {
        this.checkpointsMap.set(`${cp.consumerId}::${cp.streamName}::${cp.shardId}`, cp);
      },
    },
    buses: {
      findByName: async (name) => this.busesMap.get(name) ?? null,
      listAll: async () => [...this.busesMap.values()],
      save: async (bus) => { this.busesMap.set(bus.name, bus); },
    },
    rules: {
      findById: async (id) => this.rulesMap.get(id) ?? null,
      listByBus: async (busName) =>
        [...this.rulesMap.values()].filter((r) => r.busName === busName),
      save: async (rule) => { this.rulesMap.set(rule.id, rule); },
    },
    pipes: {
      findById: async (id) => this.pipesMap.get(id) ?? null,
      listAll: async () => [...this.pipesMap.values()],
      save: async (pipe) => { this.pipesMap.set(pipe.id, pipe); },
    },
    archives: {
      findById: async (id) => this.archivesMap.get(id) ?? null,
      listByBus: async (busName) =>
        [...this.archivesMap.values()].filter((a) => a.busName === busName),
      save: async (archive) => { this.archivesMap.set(archive.id, archive); },
      appendEvent: async (archiveId, event) => {
        const list = this.archiveEventsMap.get(archiveId) ?? [];
        list.push(event);
        this.archiveEventsMap.set(archiveId, list);
      },
      listEvents: async (archiveId) => [...(this.archiveEventsMap.get(archiveId) ?? [])],
      saveReplay: async (replay) => { this.replaysList.push(replay); },
    },
    deliveries: {
      appendReceipt: async (receipt) => { this.receiptsList.push(receipt); },
      listReceipts: async () => [...this.receiptsList],
      appendDlq: async (entry) => { this.dlqList.push(entry); },
      listDlq: async (dlqName) =>
        dlqName ? this.dlqList.filter((e) => e.dlqName === dlqName) : [...this.dlqList],
    },
  };

  async runInTransaction<T>(work: (repos: IRepositoryRegistry) => Promise<T>): Promise<T> {
    const snapStreams = new Map(this.streamsMap);
    const snapRecords = [...this.recordsList];
    const snapCheckpoints = new Map(this.checkpointsMap);
    const snapBuses = new Map(this.busesMap);
    const snapRules = new Map(this.rulesMap);
    const snapPipes = new Map(this.pipesMap);
    const snapArchives = new Map(this.archivesMap);
    const snapArchiveEvents = new Map([...this.archiveEventsMap.entries()].map(([k, v]) => [k, [...v]]));
    const snapReplays = [...this.replaysList];
    const snapReceipts = [...this.receiptsList];
    const snapDlq = [...this.dlqList];

    try {
      return await work(this.repositories);
    } catch (error) {
      this.streamsMap = snapStreams;
      this.recordsList = snapRecords;
      this.checkpointsMap = snapCheckpoints;
      this.busesMap = snapBuses;
      this.rulesMap = snapRules;
      this.pipesMap = snapPipes;
      this.archivesMap = snapArchives;
      this.archiveEventsMap = snapArchiveEvents;
      this.replaysList = snapReplays;
      this.receiptsList = snapReceipts;
      this.dlqList = snapDlq;
      throw error;
    }
  }
}
