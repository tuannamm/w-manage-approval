import { Inject } from '@nestjs/common';
import { CommandHandler, type ICommandHandler } from '@nestjs/cqrs';
import { findApprovalBlockIssues } from '@lib-infrastructure/core';
import type { ConsumedEnvelope } from '@lib-infrastructure/events';
import { NonRetryableError } from '@lib-infrastructure/rabbitmq';
import {
  APPROVAL_CLOCK,
  APPROVAL_EVENT_PUBLISHER,
  APPROVAL_ID_GENERATOR,
  APPROVAL_REQUEST_REPOSITORY,
  APPROVAL_SCOPE_REPOSITORY,
  AUTHORIZATION_CHECKER,
} from '../../bootstrap/tokens';
import { APPROVAL_DECIDE_PERMISSION } from '../../domain/models/approval-request';
import {
  buildApprovalRequestRecord,
  canActorSelfApprove,
  resolveEffectiveApprovers,
  shouldApplyReassign,
} from '../../domain/policies/approval.policy';
import type {
  ApprovalClockPort,
  ApprovalEventPublisherPort,
  ApprovalIdGeneratorPort,
  ApprovalRequestRepositoryPort,
  ApprovalScopeRepositoryPort,
  AuthorizationCheckerPort,
} from '../ports/approval.ports';

export class IngestApprovalCommand {
  constructor(
    readonly envelope: ConsumedEnvelope<Record<string, unknown>>,
  ) {}
}

@CommandHandler(IngestApprovalCommand)
export class IngestApprovalHandler
  implements ICommandHandler<IngestApprovalCommand, void>
{
  constructor(
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
    @Inject(APPROVAL_SCOPE_REPOSITORY)
    private readonly scopes: ApprovalScopeRepositoryPort,
    @Inject(AUTHORIZATION_CHECKER)
    private readonly authz: AuthorizationCheckerPort,
    @Inject(APPROVAL_EVENT_PUBLISHER)
    private readonly events: ApprovalEventPublisherPort,
    @Inject(APPROVAL_CLOCK)
    private readonly clock: ApprovalClockPort,
    @Inject(APPROVAL_ID_GENERATOR)
    private readonly ids: ApprovalIdGeneratorPort,
  ) {}

  async execute(command: IngestApprovalCommand): Promise<void> {
    const { envelope } = command;
    if (envelope.approval === undefined) {
      return;
    }

    const issues = findApprovalBlockIssues(envelope.approval);
    if (issues.length > 0) {
      throw new NonRetryableError(
        `invalid-approval: ${issues.join(', ')}`,
      );
    }

    const occurredAt = new Date(envelope.occurredAt);
    if (Number.isNaN(occurredAt.getTime())) {
      throw new NonRetryableError('invalid-occurred-at');
    }

    const approval = envelope.approval;
    if (approval.intent === 'reassign') {
      const existingScope = await this.scopes.lockAndFindByProjectId(
        approval.scope.projectId,
      );
      if (!shouldApplyReassign(occurredAt, existingScope)) {
        return;
      }
      await this.scopes.upsert({
        _id: approval.scope.projectId,
        approvers: [...approval.approvers],
        occurredAt,
      });
      await this.requests.reassignPendingByScope({
        projectId: approval.scope.projectId,
        approvers: [...approval.approvers],
        approversAt: occurredAt,
        updatedAt: this.clock.now(),
      });
      return;
    }

    const existingPending = await this.requests.findPendingBySubject(
      approval.subject.type,
      approval.subject.id,
    );
    if (existingPending) {
      return;
    }

    const scopeRecord = approval.scope
      ? await this.scopes.lockAndFindByProjectId(approval.scope.projectId)
      : null;
    const { approvers, approversAt } = resolveEffectiveApprovers(
      approval.approvers,
      occurredAt,
      scopeRecord,
    );

    let hasDecidePermission = false;
    if (
      envelope.actor.type === 'user' &&
      !approvers.includes(envelope.actor.id)
    ) {
      hasDecidePermission = await this.authz.hasPermission(
        envelope.actor.id,
        APPROVAL_DECIDE_PERMISSION,
      );
    }

    const autoApprove = canActorSelfApprove(
      envelope.actor,
      approvers,
      hasDecidePermission,
    );
    const now = this.clock.now();
    const record = buildApprovalRequestRecord({
      id: this.ids.next(),
      subject: approval.subject,
      scope: approval.scope,
      requestedBy: envelope.actor,
      sourceEventId: envelope.id,
      source: envelope.source,
      approvers,
      approversAt,
      autoApprove,
      now,
    });

    await this.requests.insert(record);

    if (record.status === 'approved' && record.decision) {
      this.events.publishApproved({
        requestId: record._id,
        subject: record.subject,
        ...(record.scope !== undefined ? { scope: record.scope } : {}),
        requestedBy: record.requestedBy,
        decidedBy: record.decision.by,
        auto: true,
      });
    }
  }
}
