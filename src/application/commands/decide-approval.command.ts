import { Inject } from '@nestjs/common';
import { CommandHandler, type ICommandHandler } from '@nestjs/cqrs';
import { UnitOfWork } from '@lib-infrastructure/database';
import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import {
  APPROVAL_CLOCK,
  APPROVAL_EVENT_PUBLISHER,
  APPROVAL_PRECHECK,
  APPROVAL_REQUEST_REPOSITORY,
} from '../../bootstrap/tokens';
import type {
  ApprovalDecision,
  ApprovalRequestView,
} from '../../domain/models/approval-request';
import {
  canDecideApproval,
  canViewApproval,
  normalizeDecisionNote,
  toApprovalRequestView,
} from '../../domain/policies/approval.policy';
import { ApplicationError } from '../errors/application-error';
import type {
  ApprovalClockPort,
  ApprovalEventPublisherPort,
  ApprovalPrecheckPort,
  ApprovalRequestRepositoryPort,
  TransactionRunnerPort,
} from '../ports/approval.ports';

export class ApproveApprovalCommand {
  constructor(
    readonly actor: GatewayActor,
    readonly id: string,
    readonly note?: string,
  ) {}
}

export class RejectApprovalCommand {
  constructor(
    readonly actor: GatewayActor,
    readonly id: string,
    readonly note: string,
  ) {}
}

async function decideApproval(params: {
  decision: 'approved' | 'rejected';
  actor: GatewayActor;
  id: string;
  rawNote: unknown;
  uow: TransactionRunnerPort;
  requests: ApprovalRequestRepositoryPort;
  events: ApprovalEventPublisherPort;
  clock: ApprovalClockPort;
  precheck: ApprovalPrecheckPort;
}): Promise<ApprovalRequestView> {
  const noteCheck = normalizeDecisionNote(params.decision, params.rawNote);
  if (!noteCheck.ok) {
    throw new ApplicationError('VALIDATION_ERROR', noteCheck.message, {
      fields: ['note'],
    });
  }

  return params.uow.run(async () => {
    const existing = await params.requests.findById(params.id);
    if (!existing) {
      throw new ApplicationError(
        'APPROVAL_NOT_FOUND',
        'Approval request not found',
      );
    }

    if (!canDecideApproval(params.actor, existing)) {
      if (!canViewApproval(params.actor, existing)) {
        throw new ApplicationError(
          'APPROVAL_NOT_FOUND',
          'Approval request not found',
        );
      }
      throw new ApplicationError(
        'FORBIDDEN',
        'You are not allowed to decide this approval request',
      );
    }

    if (existing.status !== 'pending') {
      throw new ApplicationError(
        'ALREADY_DECIDED',
        'Approval request has already been decided',
      );
    }

    // Approve only: configurable pre-approval check, after the permission
    // check and before anything is committed. The callee is idempotent per
    // requestId, so a losing concurrent decider's call is a no-op for it.
    if (params.decision === 'approved') {
      const outcome = await params.precheck.check({
        requestId: existing._id,
        subject: { type: existing.subject.type, id: existing.subject.id },
        deciderId: params.actor.userId,
      });
      if (outcome.kind === 'denied') {
        throw new ApplicationError(
          'APPROVAL_PRECHECK_REJECTED',
          'Approval pre-check rejected the request',
          {
            reason: outcome.reason,
            ...(outcome.details !== undefined
              ? { details: outcome.details }
              : {}),
          },
        );
      }
    }

    const now = params.clock.now();
    const decisionObj: ApprovalDecision = {
      by: params.actor.userId,
      at: now,
      ...(noteCheck.note !== undefined ? { note: noteCheck.note } : {}),
      auto: false,
    };

    const updated = await params.requests.decideIfPending({
      id: existing._id,
      expectedVersion: existing.version,
      status: params.decision,
      decision: decisionObj,
      updatedAt: now,
    });

    if (!updated) {
      throw new ApplicationError(
        'ALREADY_DECIDED',
        'Approval request has already been decided',
      );
    }

    if (params.decision === 'approved') {
      params.events.publishApproved({
        requestId: updated._id,
        subject: updated.subject,
        ...(updated.scope !== undefined ? { scope: updated.scope } : {}),
        requestedBy: updated.requestedBy,
        decidedBy: params.actor.userId,
        ...(noteCheck.note !== undefined ? { note: noteCheck.note } : {}),
        auto: false,
      });
    } else {
      params.events.publishRejected({
        requestId: updated._id,
        subject: updated.subject,
        ...(updated.scope !== undefined ? { scope: updated.scope } : {}),
        requestedBy: updated.requestedBy,
        decidedBy: params.actor.userId,
        note: noteCheck.note!,
        auto: false,
      });
    }

    return toApprovalRequestView(updated);
  });
}

@CommandHandler(ApproveApprovalCommand)
export class ApproveApprovalHandler
  implements ICommandHandler<ApproveApprovalCommand, ApprovalRequestView>
{
  constructor(
    private readonly uow: UnitOfWork,
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
    @Inject(APPROVAL_EVENT_PUBLISHER)
    private readonly events: ApprovalEventPublisherPort,
    @Inject(APPROVAL_CLOCK)
    private readonly clock: ApprovalClockPort,
    @Inject(APPROVAL_PRECHECK)
    private readonly precheck: ApprovalPrecheckPort,
  ) {}

  execute(command: ApproveApprovalCommand): Promise<ApprovalRequestView> {
    return decideApproval({
      decision: 'approved',
      actor: command.actor,
      id: command.id,
      rawNote: command.note,
      uow: this.uow,
      requests: this.requests,
      events: this.events,
      clock: this.clock,
      precheck: this.precheck,
    });
  }
}

@CommandHandler(RejectApprovalCommand)
export class RejectApprovalHandler
  implements ICommandHandler<RejectApprovalCommand, ApprovalRequestView>
{
  constructor(
    private readonly uow: UnitOfWork,
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
    @Inject(APPROVAL_EVENT_PUBLISHER)
    private readonly events: ApprovalEventPublisherPort,
    @Inject(APPROVAL_CLOCK)
    private readonly clock: ApprovalClockPort,
    @Inject(APPROVAL_PRECHECK)
    private readonly precheck: ApprovalPrecheckPort,
  ) {}

  execute(command: RejectApprovalCommand): Promise<ApprovalRequestView> {
    return decideApproval({
      decision: 'rejected',
      actor: command.actor,
      id: command.id,
      rawNote: command.note,
      uow: this.uow,
      requests: this.requests,
      events: this.events,
      clock: this.clock,
      precheck: this.precheck,
    });
  }
}
