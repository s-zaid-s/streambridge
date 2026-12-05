import {
  DomainError, err, ok, parseEventBusName, validateEventPattern, validateRetryPolicy,
  type ArchiveId, type DeadLetterEntry, type DeliveryReceipt, type DlqEntryId,
  type EventArchive, type EventBus, type EventBusName, type EventEnvelope,
  type EventId, type EventPattern, type EventRule, type IEventBus,
  type IsoTimestamp, type ReplayExecution, type ReplayId, type Result,
  type RuleId, type TargetId,
} from '@streambridge/core';
import type {
  CreateRuleInput, IClock, IIdGenerator, IPatternMatcher, IUnitOfWork,
  PublishEventResult, PutEventInput,
} from '@streambridge/ports';
import { applyInputTransformer } from '@streambridge/eventbridge-engine';

export class EventBridgeBusService {
  constructor(
    private readonly uow: IUnitOfWork,
    private readonly matcher: IPatternMatcher,
    private readonly clock: IClock,
    private readonly ids: IIdGenerator,
    private readonly events: IEventBus
  ) {}

  async createEventBus(rawName: string, description = ''): Promise<Result<EventBus>> {
    const nameRes = parseEventBusName(rawName);
    if (!nameRes.ok) return nameRes;

    return this.uow.runInTransaction(async (repos) => {
      if (await repos.buses.findByName(nameRes.value)) {
        return err(new DomainError('CONFLICT', `EventBus "${nameRes.value}" already exists.`));
      }
      const bus: EventBus = {
        name: nameRes.value,
        description: description.trim(),
        createdAt: this.clock.now(),
      };
      await repos.buses.save(bus);
      return ok(bus);
    });
  }

  async putRule(input: CreateRuleInput): Promise<Result<EventRule>> {
    const patRes = validateEventPattern(input.pattern);
    if (!patRes.ok) return patRes;
    for (const target of input.targets) {
      const retryRes = validateRetryPolicy(target.retryPolicy);
      if (!retryRes.ok) return retryRes;
    }

    return this.uow.runInTransaction(async (repos) => {
      const bus = await repos.buses.findByName(input.busName);
      if (!bus) return err(new DomainError('NOT_FOUND', `EventBus "${input.busName}" not found.`));

      const rule: EventRule = {
        id: this.ids.nextId('rule') as RuleId,
        busName: input.busName,
        name: input.name.trim(),
        pattern: input.pattern,
        targets: [...input.targets],
        enabled: true,
        createdAt: this.clock.now(),
      };
      await repos.rules.save(rule);
      return ok(rule);
    });
  }

  async setTargetHealth(ruleId: RuleId, targetId: TargetId, healthy: boolean): Promise<Result<EventRule>> {
    return this.uow.runInTransaction(async (repos) => {
      const rule = await repos.rules.findById(ruleId);
      if (!rule) return err(new DomainError('NOT_FOUND', `Rule "${ruleId}" not found.`));
      const updated: EventRule = {
        ...rule,
        targets: rule.targets.map((t) => (t.id === targetId ? { ...t, healthy } : t)),
      };
      await repos.rules.save(updated);
      return ok(updated);
    });
  }

  async putEvent(input: PutEventInput): Promise<Result<PublishEventResult>> {
    return this.uow.runInTransaction(async (repos) => {
      const bus = await repos.buses.findByName(input.busName);
      if (!bus) return err(new DomainError('NOT_FOUND', `EventBus "${input.busName}" not found.`));

      const now = this.clock.now();
      const event: EventEnvelope = {
        id: this.ids.nextId('evt') as EventId,
        busName: input.busName,
        source: input.source.trim(),
        detailType: input.detailType.trim(),
        detail: { ...input.detail },
        resources: [...(input.resources ?? [])],
        time: now,
        ...(input.replayName ? { replayName: input.replayName } : {}),
      };

      const archives = await repos.archives.listByBus(input.busName);
      for (const archive of archives) {
        if (!archive.filterPattern || this.matcher.matches(event, archive.filterPattern)) {
          await repos.archives.appendEvent(archive.id, event);
        }
      }

      const rules = (await repos.rules.listByBus(input.busName)).filter((r) => r.enabled);
      const matchedRuleIds: RuleId[] = [];
      const receipts: DeliveryReceipt[] = [];
      const dlqEntries: DeadLetterEntry[] = [];

      for (const rule of rules) {
        if (!this.matcher.matches(event, rule.pattern)) continue;
        matchedRuleIds.push(rule.id);

        for (const target of rule.targets) {
          const maxAttempts = target.retryPolicy.maxRetryAttempts + 1;
          const transformedBody = applyInputTransformer(event, target.inputTransformer);

          if (target.healthy) {
            const receipt: DeliveryReceipt = {
              eventId: event.id,
              ruleId: rule.id,
              targetId: target.id,
              destination: target.destination,
              attempts: 1,
              succeeded: true,
              transformedBody,
              deliveredAt: now,
            };
            await repos.deliveries.appendReceipt(receipt);
            receipts.push(receipt);
            this.events.publish({ type: 'TargetDelivered', eventId: event.id, targetId: target.id, attempts: 1, at: now });
          } else {
            const failedReceipt: DeliveryReceipt = {
              eventId: event.id,
              ruleId: rule.id,
              targetId: target.id,
              destination: target.destination,
              attempts: maxAttempts,
              succeeded: false,
              transformedBody,
              errorMessage: `Target "${target.name}" unhealthy after ${maxAttempts} attempt(s).`,
              deliveredAt: now,
            };
            await repos.deliveries.appendReceipt(failedReceipt);
            receipts.push(failedReceipt);

            if (target.dlqName) {
              const dlq: DeadLetterEntry = {
                id: this.ids.nextId('dlq') as DlqEntryId,
                dlqName: target.dlqName,
                event,
                ruleId: rule.id,
                targetId: target.id,
                attempts: maxAttempts,
                failureReason: failedReceipt.errorMessage!,
                quarantinedAt: now,
              };
              await repos.deliveries.appendDlq(dlq);
              dlqEntries.push(dlq);
              this.events.publish({ type: 'DeadLetterQueued', dlqEntryId: dlq.id, eventId: event.id, dlqName: dlq.dlqName, at: now });
            }
          }
        }
      }

      this.events.publish({
        type: 'EventPublished',
        busName: input.busName,
        eventId: event.id,
        matchedRuleCount: matchedRuleIds.length,
        at: now,
      });

      return ok({ event, matchedRuleIds, receipts, dlqEntries });
    });
  }

  async createArchive(
    busName: EventBusName,
    name: string,
    retentionDays: number,
    filterPattern?: EventPattern
  ): Promise<Result<EventArchive>> {
    if (retentionDays < 0) {
      return err(new DomainError('VALIDATION_ERROR', 'Archive retentionDays cannot be negative.'));
    }
    return this.uow.runInTransaction(async (repos) => {
      if (!(await repos.buses.findByName(busName))) {
        return err(new DomainError('NOT_FOUND', `EventBus "${busName}" not found.`));
      }
      const archive: EventArchive = {
        id: this.ids.nextId('arc') as ArchiveId,
        name: name.trim(),
        busName,
        ...(filterPattern ? { filterPattern } : {}),
        retentionDays,
        createdAt: this.clock.now(),
      };
      await repos.archives.save(archive);
      return ok(archive);
    });
  }

  async replayArchive(
    archiveId: ArchiveId,
    startTime: IsoTimestamp,
    endTime: IsoTimestamp
  ): Promise<Result<ReplayExecution>> {
    const startMs = Date.parse(startTime);
    const endMs = Date.parse(endTime);
    if (endMs < startMs) {
      return err(new DomainError('VALIDATION_ERROR', 'Replay endTime must be after startTime.'));
    }

    const archive = await this.uow.runInTransaction((repos) => repos.archives.findById(archiveId));
    if (!archive) return err(new DomainError('NOT_FOUND', `Archive "${archiveId}" not found.`));

    const archivedEvents = await this.uow.runInTransaction((repos) => repos.archives.listEvents(archiveId));
    const inWindow = archivedEvents.filter((e) => {
      const ms = Date.parse(e.time);
      return ms >= startMs && ms <= endMs;
    });

    const replayId = this.ids.nextId('rpl') as ReplayId;
    const startedAt = this.clock.now();

    for (const evt of inWindow) {
      await this.putEvent({
        busName: archive.busName,
        source: evt.source,
        detailType: evt.detailType,
        detail: evt.detail,
        resources: evt.resources,
        replayName: replayId,
      });
    }

    const completedAt = this.clock.now();
    const execution: ReplayExecution = {
      id: replayId,
      archiveId,
      busName: archive.busName,
      startTime,
      endTime,
      replayedCount: inWindow.length,
      status: 'COMPLETED',
      startedAt,
      completedAt,
    };

    await this.uow.runInTransaction((repos) => repos.archives.saveReplay(execution));
    this.events.publish({ type: 'ArchiveReplayed', replayId, archiveId, replayedCount: inWindow.length, at: completedAt });
    return ok(execution);
  }
}
