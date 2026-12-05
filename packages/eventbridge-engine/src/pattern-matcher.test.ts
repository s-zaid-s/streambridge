import { describe, expect, it } from 'vitest';
import type { EventBusName, EventEnvelope, EventId, EventPattern, IsoTimestamp } from '@streambridge/core';
import { applyInputTransformer } from './input-transformer.js';
import { EventBridgePatternMatcher } from './pattern-matcher.js';

describe('EventBridge Pattern Matcher & Input Transformer', () => {
  const matcher = new EventBridgePatternMatcher();
  const sampleEvent: EventEnvelope = {
    id: 'evt_1' as EventId,
    busName: 'orders-bus' as EventBusName,
    source: 'com.shop.payments',
    detailType: 'OrderPaid',
    detail: {
      currency: 'GBP',
      amountPence: 14500,
      region: 'uk-north-1',
      couponCode: 'SPRING20',
    },
    resources: [],
    time: '2026-12-04T15:00:00.000Z' as IsoTimestamp,
  };

  it('evaluates nested prefix, suffix, numeric range, exists, and anything-but rules accurately', () => {
    const pattern: EventPattern = {
      source: [{ prefix: 'com.shop.' }],
      'detail-type': ['OrderPaid'],
      detail: {
        currency: [{ 'anything-but': ['USD', 'JPY'] }],
        amountPence: [{ numeric: ['>=', 10000, '<', 50000] }],
        region: [{ suffix: '-1' }],
        couponCode: [{ exists: true }],
      },
    };
    expect(matcher.matches(sampleEvent, pattern)).toBe(true);

    const nonMatch: EventPattern = {
      detail: { amountPence: [{ numeric: ['>', 20000] }] },
    };
    expect(matcher.matches(sampleEvent, nonMatch)).toBe(false);
  });

  it('transforms event payloads using InputTransformer path mappings', () => {
    const rendered = applyInputTransformer(sampleEvent, {
      inputPathsMap: { amount: '$.detail.amountPence', currency: '$.detail.currency' },
      template: 'Paid <amount> in <currency>',
    });
    expect(rendered).toBe('Paid 14500 in GBP');
  });
});
