import type { EventBusName, StreamName } from './primitives.js';
import type { EventPattern, RetryPolicy } from './entities.js';
import { DomainError, err, ok, type Result } from './result.js';

const RESOURCE_NAME_REGEX = /^[a-zA-Z0-9._-]{1,128}$/;

export function parseStreamName(raw: string): Result<StreamName> {
  const value = raw.trim();
  if (!RESOURCE_NAME_REGEX.test(value)) {
    return err(new DomainError('VALIDATION_ERROR', `Invalid Kinesis stream name "${raw}".`));
  }
  return ok(value as StreamName);
}

export function parseEventBusName(raw: string): Result<EventBusName> {
  const value = raw.trim();
  if (!RESOURCE_NAME_REGEX.test(value)) {
    return err(new DomainError('VALIDATION_ERROR', `Invalid EventBridge bus name "${raw}".`));
  }
  return ok(value as EventBusName);
}

export function validateShardCount(shardCount: number): Result<void> {
  if (!Number.isInteger(shardCount) || shardCount < 1 || shardCount > 64) {
    return err(new DomainError('VALIDATION_ERROR', 'Shard count must be an integer between 1 and 64.'));
  }
  return ok(undefined);
}

export function validatePartitionKey(partitionKey: string): Result<string> {
  const trimmed = partitionKey.trim();
  if (!trimmed || trimmed.length > 256) {
    return err(new DomainError('VALIDATION_ERROR', 'Partition key must be between 1 and 256 characters.'));
  }
  return ok(trimmed);
}

export function validateRetryPolicy(policy?: RetryPolicy): Result<void> {
  if (!policy) return ok(undefined);
  if (!Number.isInteger(policy.maxRetryAttempts) || policy.maxRetryAttempts < 0 || policy.maxRetryAttempts > 185) {
    return err(new DomainError('VALIDATION_ERROR', 'maxRetryAttempts must be an integer between 0 and 185.'));
  }
  if (!Number.isFinite(policy.maxEventAgeSeconds) || policy.maxEventAgeSeconds < 60) {
    return err(new DomainError('VALIDATION_ERROR', 'maxEventAgeSeconds must be at least 60 seconds.'));
  }
  if (!Number.isFinite(policy.baseBackoffSeconds) || policy.baseBackoffSeconds <= 0) {
    return err(new DomainError('VALIDATION_ERROR', 'baseBackoffSeconds must be positive.'));
  }
  return ok(undefined);
}

export function validateEventPattern(pattern: EventPattern): Result<void> {
  if (!pattern || typeof pattern !== 'object' || Object.keys(pattern).length === 0) {
    return err(new DomainError('VALIDATION_ERROR', 'EventBridge rule pattern must specify at least one matcher field.'));
  }
  return ok(undefined);
}
