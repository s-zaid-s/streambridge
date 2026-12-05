# StreamBridge — Offline-First AWS Kinesis & EventBridge Streaming Fabric

**StreamBridge** is a backend TypeScript monorepo implementing an AWS Kinesis Data Streams and EventBridge control plane, Pipes connector, content-based routing engine, Archive/Replay system, and deterministic chaos harness—100% testable offline.

## Workspaces

- `@streambridge/core` — Domain models for Kinesis streams/shards/records, EventBridge buses/rules/patterns, Pipes, Archives, Replays, and DLQ entries.
- `@streambridge/ports` — Segregated repository, `IUnitOfWork`, `IPatternMatcher`, `IClock`, and `IStreamBridgeClient` interfaces.
- `@streambridge/kinesis-engine` — Hash-key partitioning, dynamic shard splitting & adjacent shard merging, lineage ordering, and shard iterators.
- `@streambridge/eventbridge-engine` — Content-based EventBridge pattern matching (`prefix`, `suffix`, `anything-but`, `numeric`, `exists`) and JSONPath `InputTransformer`.
- `@streambridge/pipe-engine` — Lineage-safe Kinesis-to-EventBridge Pipe batch planner and per-partition-key ordering verifier.
- `@streambridge/storage-offline` — Transactional `InMemoryFabricStore`, `ManualClock`, and `OfflineNetworkGuard`.
- `@streambridge/fabric-services` — Application services (`KinesisStreamService`, `EventBridgeBusService`, `EventBridgePipeService`).
- `@streambridge/client` — Dual-mode SDK (`createOfflineStreamBridgeClient` and `StreamBridgeHttpClient`).
- `apps/fabric-api` — In-process REST API router and Node HTTP server.
- `apps/fabric-chaos` — Seeded PRNG shard-split and target-outage chaos verification runner.
