import type { EventEnvelope } from '@streambridge/core';

export interface OrderingViolation {
  readonly partitionKey: string;
  readonly previousSeq: number;
  readonly currentSeq: number;
}

export function verifyPerPartitionKeyOrdering(
  deliveredEvents: readonly EventEnvelope[],
  sequenceField = 'orderSeq'
): readonly OrderingViolation[] {
  const lastSeenByKey = new Map<string, number>();
  const violations: OrderingViolation[] = [];

  for (const event of deliveredEvents) {
    const kinesisMeta = event.detail['_kinesis'] as { partitionKey?: string } | undefined;
    const key = kinesisMeta?.partitionKey;
    const seq = event.detail[sequenceField];
    if (!key || typeof seq !== 'number') continue;

    const prev = lastSeenByKey.get(key);
    if (prev !== undefined && seq < prev) {
      violations.push({ partitionKey: key, previousSeq: prev, currentSeq: seq });
    }
    lastSeenByKey.set(key, seq);
  }

  return violations;
}
