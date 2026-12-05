import { describe, expect, it } from 'vitest';
import { runDeterministicFabricChaos } from './chaos-runner.js';

describe('StreamBridge Deterministic Chaos Suite', () => {
  it('preserves strict per-partition ordering across live shard splits and loses zero events during target outages', async () => {
    const runA = await runDeterministicFabricChaos(2026, 120);
    const runB = await runDeterministicFabricChaos(2026, 120);

    expect(runA).toEqual(runB);
    expect(runA.shardSplitsExecuted).toBe(2);
    expect(runA.orderingViolationCount).toBe(0);
    expect(runA.totalDlqQuarantined).toBeGreaterThan(0);
    expect(runA.zeroEventsLost).toBe(true);
  });
});
