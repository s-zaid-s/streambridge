declare const brand: unique symbol;
export type Brand<T, Name extends string> = T & { readonly [brand]: Name };

export type StreamName = Brand<string, 'StreamName'>;
export type ShardId = Brand<string, 'ShardId'>;
export type SequenceNumber = Brand<string, 'SequenceNumber'>;
export type ConsumerId = Brand<string, 'ConsumerId'>;
export type EventBusName = Brand<string, 'EventBusName'>;
export type RuleId = Brand<string, 'RuleId'>;
export type TargetId = Brand<string, 'TargetId'>;
export type PipeId = Brand<string, 'PipeId'>;
export type ArchiveId = Brand<string, 'ArchiveId'>;
export type ReplayId = Brand<string, 'ReplayId'>;
export type EventId = Brand<string, 'EventId'>;
export type DlqEntryId = Brand<string, 'DlqEntryId'>;
export type IsoTimestamp = Brand<string, 'IsoTimestamp'>;

export type ShardStatus = 'OPEN' | 'CLOSED';
export type IteratorType = 'TRIM_HORIZON' | 'LATEST' | 'AT_SEQUENCE_NUMBER' | 'AFTER_SEQUENCE_NUMBER' | 'AT_TIMESTAMP';
export type TargetKind = 'BUS' | 'STREAM' | 'WEBHOOK_SIM' | 'DLQ';
export type ReplayStatus = 'RUNNING' | 'COMPLETED' | 'CANCELLED';
