import {
  DomainError, err, ok,
  type ArchiveId, type DeadLetterEntry, type DeliveryReceipt, type EventArchive,
  type EventBridgePipe, type EventBus, type EventBusName, type EventPattern,
  type EventRule, type IsoTimestamp, type KinesisRecord, type KinesisStream,
  type PipeId, type ReplayExecution, type Result, type RuleId, type ShardId,
  type StreamName, type TargetId,
} from '@streambridge/core';
import type {
  CreatePipeInput, CreateRuleInput, GetRecordsInput, IStreamBridgeClient,
  PipePollResult, PublishEventResult, PutEventInput, PutRecordInput,
} from '@streambridge/ports';

export interface HttpResponse<T = unknown> {
  readonly status: number;
  readonly body: T;
}

export interface HttpTransport {
  request<T>(method: 'GET' | 'POST', path: string, body?: unknown): Promise<HttpResponse<T>>;
}

interface ErrorEnvelope {
  readonly error?: { readonly code?: DomainError['code']; readonly message?: string };
}

function toResult<T>(res: HttpResponse<T | ErrorEnvelope>): Result<T> {
  if (res.status >= 200 && res.status < 300) return ok(res.body as T);
  const env = res.body as ErrorEnvelope;
  return err(new DomainError(env.error?.code ?? 'VALIDATION_ERROR', env.error?.message ?? 'StreamBridge API error.'));
}

export class StreamBridgeHttpClient implements IStreamBridgeClient {
  constructor(private readonly transport: HttpTransport) {}

  async createStream(name: string, shardCount: number, retentionHours?: number): Promise<Result<KinesisStream>> {
    return toResult(await this.transport.request('POST', '/api/v1/kinesis/streams', { name, shardCount, retentionHours }));
  }

  async getStream(name: StreamName): Promise<Result<KinesisStream>> {
    return toResult(await this.transport.request('GET', `/api/v1/kinesis/streams/${name}`));
  }

  async putRecord(input: PutRecordInput): Promise<Result<KinesisRecord>> {
    return toResult(await this.transport.request('POST', `/api/v1/kinesis/streams/${input.streamName}/records`, input));
  }

  async getRecords(input: GetRecordsInput): Promise<Result<readonly KinesisRecord[]>> {
    return toResult(await this.transport.request('POST', `/api/v1/kinesis/streams/${input.streamName}/shards/${input.shardId}/read`, input));
  }

  async splitShard(streamName: StreamName, shardId: ShardId, splitHashKey?: number): Promise<Result<KinesisStream>> {
    return toResult(await this.transport.request('POST', `/api/v1/kinesis/streams/${streamName}/shards/${shardId}/split`, { splitHashKey }));
  }

  async mergeShards(streamName: StreamName, shardA: ShardId, shardB: ShardId): Promise<Result<KinesisStream>> {
    return toResult(await this.transport.request('POST', `/api/v1/kinesis/streams/${streamName}/shards/merge`, { shardA, shardB }));
  }

  async createEventBus(name: string, description?: string): Promise<Result<EventBus>> {
    return toResult(await this.transport.request('POST', '/api/v1/eventbridge/buses', { name, description }));
  }

  async putRule(input: CreateRuleInput): Promise<Result<EventRule>> {
    return toResult(await this.transport.request('POST', `/api/v1/eventbridge/buses/${input.busName}/rules`, input));
  }

  async setTargetHealth(ruleId: RuleId, targetId: TargetId, healthy: boolean): Promise<Result<EventRule>> {
    return toResult(await this.transport.request('POST', `/api/v1/eventbridge/rules/${ruleId}/targets/${targetId}/health`, { healthy }));
  }

  async putEvent(input: PutEventInput): Promise<Result<PublishEventResult>> {
    return toResult(await this.transport.request('POST', `/api/v1/eventbridge/buses/${input.busName}/events`, input));
  }

  async createPipe(input: CreatePipeInput): Promise<Result<EventBridgePipe>> {
    return toResult(await this.transport.request('POST', '/api/v1/pipes', input));
  }

  async pollPipe(pipeId: PipeId): Promise<Result<PipePollResult>> {
    return toResult(await this.transport.request('POST', `/api/v1/pipes/${pipeId}/poll`, {}));
  }

  async createArchive(busName: EventBusName, name: string, retentionDays: number, filterPattern?: EventPattern): Promise<Result<EventArchive>> {
    return toResult(await this.transport.request('POST', `/api/v1/eventbridge/buses/${busName}/archives`, { name, retentionDays, filterPattern }));
  }

  async replayArchive(archiveId: ArchiveId, startTime: IsoTimestamp, endTime: IsoTimestamp): Promise<Result<ReplayExecution>> {
    return toResult(await this.transport.request('POST', `/api/v1/eventbridge/archives/${archiveId}/replay`, { startTime, endTime }));
  }

  async listDeliveryReceipts(): Promise<readonly DeliveryReceipt[]> {
    const res = await this.transport.request<{ receipts: readonly DeliveryReceipt[] }>('GET', '/api/v1/deliveries/receipts');
    return res.status === 200 ? res.body.receipts : [];
  }

  async listDlqEntries(dlqName?: string): Promise<readonly DeadLetterEntry[]> {
    const q = dlqName ? `?dlqName=${dlqName}` : '';
    const res = await this.transport.request<{ entries: readonly DeadLetterEntry[] }>('GET', `/api/v1/deliveries/dlq${q}`);
    return res.status === 200 ? res.body.entries : [];
  }
}
