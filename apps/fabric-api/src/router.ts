import type {
  ArchiveId, DomainError, EventBusName, EventPattern, IsoTimestamp,
  PipeId, Result, RuleId, ShardId, StreamName, TargetId,
} from '@streambridge/core';
import type {
  CreatePipeInput, CreateRuleInput, GetRecordsInput, IStreamBridgeClient,
  PutEventInput, PutRecordInput,
} from '@streambridge/ports';

export interface ApiRequest {
  readonly method: string;
  readonly url: string;
  readonly body?: unknown;
}

export interface ApiResponse {
  readonly status: number;
  readonly body: unknown;
}

function statusForError(error: DomainError): number {
  switch (error.code) {
    case 'VALIDATION_ERROR': return 400;
    case 'NOT_FOUND': return 404;
    case 'CONFLICT':
    case 'SHARD_CLOSED': return 409;
    case 'THROUGHPUT_EXCEEDED': return 429;
    case 'DELIVERY_FAILED': return 502;
    default: return 500;
  }
}

function send<T>(result: Result<T>, status = 200): ApiResponse {
  if (result.ok) return { status, body: result.value };
  return {
    status: statusForError(result.error),
    body: { error: { code: result.error.code, message: result.error.message } },
  };
}

export function createStreamBridgeRouter(client: IStreamBridgeClient) {
  return async function handle(req: ApiRequest): Promise<ApiResponse> {
    const parsed = new URL(req.url, 'http://localhost');
    const path = parsed.pathname;

    if (req.method === 'GET' && path === '/api/v1/health') {
      return { status: 200, body: { status: 'ok', service: 'streambridge-fabric-api' } };
    }

    if (req.method === 'POST' && path === '/api/v1/kinesis/streams') {
      const b = req.body as { name: string; shardCount: number; retentionHours?: number };
      return send(await client.createStream(b.name, b.shardCount, b.retentionHours), 201);
    }

    const getStreamMatch = path.match(/^\/api\/v1\/kinesis\/streams\/([^/]+)$/);
    if (req.method === 'GET' && getStreamMatch) {
      return send(await client.getStream(getStreamMatch[1] as StreamName));
    }

    const putRecMatch = path.match(/^\/api\/v1\/kinesis\/streams\/([^/]+)\/records$/);
    if (req.method === 'POST' && putRecMatch) {
      return send(await client.putRecord(req.body as PutRecordInput), 201);
    }

    const readMatch = path.match(/^\/api\/v1\/kinesis\/streams\/([^/]+)\/shards\/([^/]+)\/read$/);
    if (req.method === 'POST' && readMatch) {
      return send(await client.getRecords(req.body as GetRecordsInput));
    }

    const splitMatch = path.match(/^\/api\/v1\/kinesis\/streams\/([^/]+)\/shards\/([^/]+)\/split$/);
    if (req.method === 'POST' && splitMatch) {
      const b = req.body as { splitHashKey?: number };
      return send(await client.splitShard(splitMatch[1] as StreamName, splitMatch[2] as ShardId, b.splitHashKey));
    }

    const mergeMatch = path.match(/^\/api\/v1\/kinesis\/streams\/([^/]+)\/shards\/merge$/);
    if (req.method === 'POST' && mergeMatch) {
      const b = req.body as { shardA: ShardId; shardB: ShardId };
      return send(await client.mergeShards(mergeMatch[1] as StreamName, b.shardA, b.shardB));
    }

    if (req.method === 'POST' && path === '/api/v1/eventbridge/buses') {
      const b = req.body as { name: string; description?: string };
      return send(await client.createEventBus(b.name, b.description), 201);
    }

    const ruleMatch = path.match(/^\/api\/v1\/eventbridge\/buses\/([^/]+)\/rules$/);
    if (req.method === 'POST' && ruleMatch) {
      return send(await client.putRule(req.body as CreateRuleInput), 201);
    }

    const healthMatch = path.match(/^\/api\/v1\/eventbridge\/rules\/([^/]+)\/targets\/([^/]+)\/health$/);
    if (req.method === 'POST' && healthMatch) {
      const b = req.body as { healthy: boolean };
      return send(await client.setTargetHealth(healthMatch[1] as RuleId, healthMatch[2] as TargetId, b.healthy));
    }

    const pubMatch = path.match(/^\/api\/v1\/eventbridge\/buses\/([^/]+)\/events$/);
    if (req.method === 'POST' && pubMatch) {
      return send(await client.putEvent(req.body as PutEventInput), 201);
    }

    if (req.method === 'POST' && path === '/api/v1/pipes') {
      return send(await client.createPipe(req.body as CreatePipeInput), 201);
    }

    const pollMatch = path.match(/^\/api\/v1\/pipes\/([^/]+)\/poll$/);
    if (req.method === 'POST' && pollMatch) {
      return send(await client.pollPipe(pollMatch[1] as PipeId));
    }

    const arcMatch = path.match(/^\/api\/v1\/eventbridge\/buses\/([^/]+)\/archives$/);
    if (req.method === 'POST' && arcMatch) {
      const b = req.body as { name: string; retentionDays: number; filterPattern?: EventPattern };
      return send(await client.createArchive(arcMatch[1] as EventBusName, b.name, b.retentionDays, b.filterPattern), 201);
    }

    const repMatch = path.match(/^\/api\/v1\/eventbridge\/archives\/([^/]+)\/replay$/);
    if (req.method === 'POST' && repMatch) {
      const b = req.body as { startTime: IsoTimestamp; endTime: IsoTimestamp };
      return send(await client.replayArchive(repMatch[1] as ArchiveId, b.startTime, b.endTime));
    }

    if (req.method === 'GET' && path === '/api/v1/deliveries/receipts') {
      return { status: 200, body: { receipts: await client.listDeliveryReceipts() } };
    }

    if (req.method === 'GET' && path === '/api/v1/deliveries/dlq') {
      const dlqName = parsed.searchParams.get('dlqName') ?? undefined;
      return { status: 200, body: { entries: await client.listDlqEntries(dlqName) } };
    }

    return { status: 404, body: { error: { code: 'NOT_FOUND', message: 'Route not found.' } } };
  };
}
