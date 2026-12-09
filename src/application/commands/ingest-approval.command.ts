import { Inject } from '@nestjs/common';
import { CommandHandler, type ICommandHandler } from '@nestjs/cqrs';
import type { EventActor } from '@lib-infrastructure/core';
import { NonRetryableError } from '@lib-infrastructure/rabbitmq';
import {
  APPROVAL_CLOCK,
  APPROVAL_EVENT_PUBLISHER,
  APPROVAL_ID_GENERATOR,
  APPROVAL_REQUEST_REPOSITORY,
  APPROVAL_SCOPE_REPOSITORY,
  AUTHORIZATION_CHECKER,
} from '../../bootstrap/tokens';
import {
  APPROVAL_DECIDE_PERMISSION,
  type ApprovalScope,
  type ApprovalSubject,
} from '../../domain/models/approval-request';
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

export type IngestApprovalInput =
  | {
      readonly kind: 'create_request';
      readonly sourceEventId: string;
      readonly source: string;
      readonly actor: EventActor;
      readonly subject: ApprovalSubject;
      readonly scope?: ApprovalScope;
      readonly scopeRevision?: number;
      readonly approvers: readonly string[];
    }
  | {
      readonly kind: 'reassign_approvers';
      readonly scope: ApprovalScope;
      readonly scopeRevision: number;
      readonly approvers: readonly string[];
    };

function isValidScopeRevision(value: unknown): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= 1;
}

export class IngestApprovalCommand {
  constructor(readonly input: IngestApprovalInput) {}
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
    const { input } = command;

    if (input.kind === 'reassign_approvers') {
      if (!isValidScopeRevision(input.scopeRevision)) {
        throw new NonRetryableError('invalid-scope-revision');
      }
      const existingScope = await this.scopes.lockAndFindByProjectId(
        input.scope.projectId,
      );
      if (!shouldApplyReassign(input.scopeRevision, existingScope)) {
        return;
      }
      await this.scopes.upsert({
        _id: input.scope.projectId,
        approvers: [...input.approvers],
        revision: input.scopeRevision,
      });
      await this.requests.reassignPendingByScope({
        projectId: input.scope.projectId,
        approvers: [...input.approvers],
        approversRevision: input.scopeRevision,
        updatedAt: this.clock.now(),
      });
      return;
    }

    if (input.scope !== undefined && !isValidScopeRevision(input.scopeRevision)) {
      throw new NonRetryableError('invalid-scope-revision');
    }
    if (input.scope === undefined && input.scopeRevision !== undefined) {
      throw new NonRetryableError('invalid-scope-revision');
    }

    const existingPending = await this.requests.findPendingBySubject(
      input.subject.type,
      input.subject.id,
    );
    if (existingPending) {
      return;
    }

    let approvers: string[];
    let approversRevision: number | undefined;
    if (input.scope !== undefined) {
      const scopeRecord = await this.scopes.lockAndFindByProjectId(
        input.scope.projectId,
      );
      const resolved = resolveEffectiveApprovers(
        input.approvers,
        input.scopeRevision!,
        scopeRecord,
      );
      approvers = resolved.approvers;
      approversRevision = resolved.approversRevision;
    } else {
      approvers = [...input.approvers];
      approversRevision = undefined;
    }

    let hasDecidePermission = false;
    if (input.actor.type === 'user' && !approvers.includes(input.actor.id)) {
      hasDecidePermission = await this.authz.hasPermission(
        input.actor.id,
        APPROVAL_DECIDE_PERMISSION,
      );
    }

    const autoApprove = canActorSelfApprove(
      input.actor,
      approvers,
      hasDecidePermission,
    );
    const now = this.clock.now();
    const record = buildApprovalRequestRecord({
      id: this.ids.next(),
      subject: input.subject,
      scope: input.scope,
      requestedBy: input.actor,
      sourceEventId: input.sourceEventId,
      source: input.source,
      approvers,
      approversRevision,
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
    } else if (record.status === 'pending') {
      this.events.publishCreated({
        requestId: record._id,
        subject: record.subject,
        ...(record.scope !== undefined ? { scope: record.scope } : {}),
        requestedBy: record.requestedBy,
        approvers: [...record.approvers],
      });
    }
  }
}
