# SOLID Principles in StreamBridge

- **SRP:** Shard topology (`kinesis-engine`), pattern matching (`eventbridge-engine`), lineage-safe pipe batching (`pipe-engine`), and domain services each own a single responsibility.
- **OCP:** Custom `IPatternMatcher`, target dispatchers, and storage adapters plug in via `@streambridge/ports` without modifying services.
- **LSP:** `createOfflineStreamBridgeClient()` and `StreamBridgeHttpClient` honour the exact same `IStreamBridgeClient` interface.
- **ISP:** Persistence is segregated into 8 focused repository ports under `@streambridge/ports`.
- **DIP:** All services and API routes depend strictly on `@streambridge/ports` and `@streambridge/core`.
