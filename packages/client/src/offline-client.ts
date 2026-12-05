import type { IsoTimestamp } from '@streambridge/core';
import type { IClock, IIdGenerator, IPatternMatcher, IStreamBridgeClient } from '@streambridge/ports';
import { EventBridgePatternMatcher } from '@streambridge/eventbridge-engine';
import { InMemoryFabricStore } from '@streambridge/storage-offline';
import {
  EventBridgeBusService, EventBridgePipeService, KinesisStreamService, SynchronousEventBus,
} from '@streambridge/fabric-services';

export interface OfflineStreamBridgeDeps {
  readonly clock?: IClock;
  readonly ids?: IIdGenerator;
  readonly store?: InMemoryFabricStore;
  readonly matcher?: IPatternMatcher;
}

export function createOfflineStreamBridgeClient(deps: OfflineStreamBridgeDeps = {}): IStreamBridgeClient {
  let seq = 0;
  const clock: IClock = deps.clock ?? { now: () => new Date().toISOString() as IsoTimestamp };
  const ids: IIdGenerator = deps.ids ?? { nextId: (prefix) => `${prefix}_${++seq}` };
  const store = deps.store ?? new InMemoryFabricStore();
  const matcher = deps.matcher ?? new EventBridgePatternMatcher();
  const events = new SynchronousEventBus();

  const kinesis = new KinesisStreamService(store, clock, events);
  const eventBridge = new EventBridgeBusService(store, matcher, clock, ids, events);
  const pipes = new EventBridgePipeService(store, eventBridge, matcher, clock, ids, events);

  return {
    createStream: (name, shards, ret) => kinesis.createStream(name, shards, ret),
    getStream: (name) => kinesis.getStream(name),
    putRecord: (input) => kinesis.putRecord(input),
    getRecords: (input) => kinesis.getRecords(input),
    splitShard: (name, shardId, key) => kinesis.splitShard(name, shardId, key),
    mergeShards: (name, a, b) => kinesis.mergeShards(name, a, b),
    createEventBus: (name, desc) => eventBridge.createEventBus(name, desc),
    putRule: (input) => eventBridge.putRule(input),
    setTargetHealth: (ruleId, targetId, healthy) => eventBridge.setTargetHealth(ruleId, targetId, healthy),
    putEvent: (input) => eventBridge.putEvent(input),
    createPipe: (input) => pipes.createPipe(input),
    pollPipe: (pipeId) => pipes.pollPipe(pipeId),
    createArchive: (bus, name, days, pattern) => eventBridge.createArchive(bus, name, days, pattern),
    replayArchive: (id, start, end) => eventBridge.replayArchive(id, start, end),
    listDeliveryReceipts: () => store.repositories.deliveries.listReceipts(),
    listDlqEntries: (dlqName) => store.repositories.deliveries.listDlq(dlqName),
  };
}
