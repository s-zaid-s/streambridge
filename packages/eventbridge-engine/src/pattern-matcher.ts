import type { EventEnvelope, EventPattern, NumericComparison, PatternLeafCondition } from '@streambridge/core';
import type { IPatternMatcher } from '@streambridge/ports';

function evaluateNumeric(value: unknown, expr: NumericComparison): boolean {
  if (typeof value !== 'number' || !Number.isFinite(value)) return false;
  for (let i = 0; i < expr.length; i += 2) {
    const op = expr[i];
    const bound = expr[i + 1];
    if (typeof op !== 'string' || typeof bound !== 'number') return false;
    if (op === '=' && !(value === bound)) return false;
    if (op === '>' && !(value > bound)) return false;
    if (op === '>=' && !(value >= bound)) return false;
    if (op === '<' && !(value < bound)) return false;
    if (op === '<=' && !(value <= bound)) return false;
  }
  return true;
}

function matchSingleLeaf(actual: unknown, exists: boolean, condition: PatternLeafCondition): boolean {
  if (condition === null || typeof condition !== 'object') {
    return exists && actual === condition;
  }

  if ('exists' in condition) {
    return condition.exists === exists;
  }

  if (!exists) return false;

  if ('prefix' in condition) {
    return typeof actual === 'string' && actual.startsWith(condition.prefix);
  }
  if ('suffix' in condition) {
    return typeof actual === 'string' && actual.endsWith(condition.suffix);
  }
  if ('numeric' in condition) {
    return evaluateNumeric(actual, condition.numeric);
  }
  if ('anything-but' in condition) {
    const excluded = condition['anything-but'];
    if (Array.isArray(excluded)) {
      return !excluded.includes(actual as string | number);
    }
    return actual !== excluded;
  }

  return false;
}

function matchObjectAgainstPattern(candidate: Record<string, unknown>, pattern: EventPattern): boolean {
  for (const [key, expected] of Object.entries(pattern)) {
    const hasKey = Object.prototype.hasOwnProperty.call(candidate, key);
    const actual = candidate[key];

    if (Array.isArray(expected)) {
      const conditions = expected as readonly PatternLeafCondition[];
      const valuesToTest = Array.isArray(actual) ? actual : [actual];
      const matched = conditions.some((cond) => {
        if (typeof cond === 'object' && cond !== null && 'exists' in cond) {
          return matchSingleLeaf(actual, hasKey, cond);
        }
        return valuesToTest.some((item) => matchSingleLeaf(item, hasKey, cond));
      });
      if (!matched) return false;
      continue;
    }

    if (!hasKey || actual === null || typeof actual !== 'object' || Array.isArray(actual)) {
      return false;
    }
    if (!matchObjectAgainstPattern(actual as Record<string, unknown>, expected as EventPattern)) {
      return false;
    }
  }

  return true;
}

export class EventBridgePatternMatcher implements IPatternMatcher {
  matches(event: EventEnvelope, pattern: EventPattern): boolean {
    const normalized: Record<string, unknown> = {
      id: event.id,
      source: event.source,
      'detail-type': event.detailType,
      detailType: event.detailType,
      detail: event.detail,
      resources: event.resources,
      time: event.time,
    };
    return matchObjectAgainstPattern(normalized, pattern);
  }
}
