# Offline Testing Guide

1. `OfflineNetworkGuard` blocks outbound `fetch` calls during every offline test and chaos simulation.
2. `InMemoryFabricStore` executes multi-repository mutations atomically with snapshot rollback.
3. `ManualClock` drives record arrival timestamps, retry windows, and archive replay bounds deterministically.
4. `apps/fabric-api` runs in-process without opening network sockets.
