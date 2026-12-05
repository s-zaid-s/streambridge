import type { EventEnvelope, EventRule, RuleId } from '@streambridge/core';
import type { IPatternMatcher } from '@streambridge/ports';

export interface RuleMatchSummary {
  readonly matchedRuleIds: readonly RuleId[];
  readonly evaluatedCount: number;
  readonly skippedDisabledCount: number;
}

export class EventRuleEvaluator {
  constructor(private readonly matcher: IPatternMatcher) {}

  evaluateBusRules(event: EventEnvelope, rules: readonly EventRule[]): RuleMatchSummary {
    const matchedRuleIds: RuleId[] = [];
    let evaluatedCount = 0;
    let skippedDisabledCount = 0;

    for (const rule of rules) {
      if (!rule.enabled) {
        skippedDisabledCount += 1;
        continue;
      }
      evaluatedCount += 1;
      if (this.matcher.matches(event, rule.pattern)) {
        matchedRuleIds.push(rule.id);
      }
    }

    return { matchedRuleIds, evaluatedCount, skippedDisabledCount };
  }
}
