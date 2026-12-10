import { Inject } from '@nestjs/common';
import { QueryHandler, type IQueryHandler } from '@nestjs/cqrs';
import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import type { Page } from '@lib-infrastructure/pagination';
import type { ApprovalConfig } from '../../bootstrap/config';
import {
  APPROVAL_CONFIG,
  APPROVAL_REQUEST_REPOSITORY,
} from '../../bootstrap/tokens';
import {
  APPROVAL_DECIDE_PERMISSION,
  type ApprovalRequestStatusView,
  type ApprovalRequestView,
  type PendingApprovalRequestView,
} from '../../domain/models/approval-request';
import {
  canReadAllApprovals,
  canViewApproval,
  toApprovalRequestView,
  toPendingApprovalRequestView,
} from '../../domain/policies/approval.policy';
import { ApplicationError } from '../errors/application-error';
import type {
  ApprovalListFilter,
  ApprovalRequestRepositoryPort,
  PendingApprovalListFilter,
} from '../ports/approval.ports';

export class ListInboxApprovalsQuery {
  constructor(
    readonly actor: GatewayActor,
    readonly filter: ApprovalListFilter,
  ) {}
}

export class ListMineApprovalsQuery {
  constructor(
    readonly actor: GatewayActor,
    readonly filter: ApprovalListFilter,
  ) {}
}

export class ListAllApprovalsQuery {
  constructor(
    readonly actor: GatewayActor,
    readonly filter: ApprovalListFilter,
  ) {}
}

export class GetApprovalQuery {
  constructor(
    readonly actor: GatewayActor,
    readonly id: string,
  ) {}
}

export class GetApprovalStatusQuery {
  constructor(
    readonly actor: GatewayActor,
    readonly requestId: string,
  ) {}
}

export class ListPendingApprovalsQuery {
  constructor(
    readonly actor: GatewayActor,
    readonly filter: PendingApprovalListFilter,
  ) {}
}

@QueryHandler(ListInboxApprovalsQuery)
export class ListInboxApprovalsHandler implements IQueryHandler<
  ListInboxApprovalsQuery,
  Page<ApprovalRequestView>
> {
  constructor(
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
  ) {}

  async execute(
    query: ListInboxApprovalsQuery,
  ): Promise<Page<ApprovalRequestView>> {
    const page = await this.requests.list(
      {
        kind: 'inbox',
        actorId: query.actor.userId,
        canDecideAll: query.actor.permissions.has(APPROVAL_DECIDE_PERMISSION),
      },
      query.filter,
    );
    return { ...page, items: page.items.map(toApprovalRequestView) };
  }
}

@QueryHandler(ListMineApprovalsQuery)
export class ListMineApprovalsHandler implements IQueryHandler<
  ListMineApprovalsQuery,
  Page<ApprovalRequestView>
> {
  constructor(
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
  ) {}

  async execute(
    query: ListMineApprovalsQuery,
  ): Promise<Page<ApprovalRequestView>> {
    const page = await this.requests.list(
      {
        kind: 'mine',
        actorId: query.actor.userId,
      },
      query.filter,
    );
    return { ...page, items: page.items.map(toApprovalRequestView) };
  }
}

@QueryHandler(ListAllApprovalsQuery)
export class ListAllApprovalsHandler implements IQueryHandler<
  ListAllApprovalsQuery,
  Page<ApprovalRequestView>
> {
  constructor(
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
  ) {}

  async execute(
    query: ListAllApprovalsQuery,
  ): Promise<Page<ApprovalRequestView>> {
    if (!canReadAllApprovals(query.actor)) {
      throw new ApplicationError(
        'FORBIDDEN',
        'Insufficient permissions to view all approval requests',
      );
    }
    const page = await this.requests.list({ kind: 'all' }, query.filter);
    return { ...page, items: page.items.map(toApprovalRequestView) };
  }
}

@QueryHandler(GetApprovalQuery)
export class GetApprovalHandler implements IQueryHandler<
  GetApprovalQuery,
  ApprovalRequestView
> {
  constructor(
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
  ) {}

  async execute(query: GetApprovalQuery): Promise<ApprovalRequestView> {
    const existing = await this.requests.findById(query.id);
    if (!existing || !canViewApproval(query.actor, existing)) {
      throw new ApplicationError(
        'APPROVAL_NOT_FOUND',
        'Approval request not found',
      );
    }
    return toApprovalRequestView(existing);
  }
}

@QueryHandler(GetApprovalStatusQuery)
export class GetApprovalStatusHandler implements IQueryHandler<
  GetApprovalStatusQuery,
  ApprovalRequestStatusView
> {
  constructor(
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
    @Inject(APPROVAL_CONFIG)
    private readonly config: Pick<ApprovalConfig, 'statusCallers'>,
  ) {}

  async execute(
    query: GetApprovalStatusQuery,
  ): Promise<ApprovalRequestStatusView> {
    if (!this.config.statusCallers.has(query.actor.userId)) {
      throw new ApplicationError(
        'FORBIDDEN',
        'Caller is not allowed to query approval request status',
      );
    }
    const requestId = query.requestId.trim();
    if (!requestId || requestId.length > 200) {
      throw new ApplicationError('VALIDATION_ERROR', 'requestId is required', {
        fields: ['requestId'],
      });
    }
    const existing = await this.requests.findById(requestId);
    return { status: existing ? existing.status : 'not_found' };
  }
}

@QueryHandler(ListPendingApprovalsQuery)
export class ListPendingApprovalsHandler implements IQueryHandler<
  ListPendingApprovalsQuery,
  Page<PendingApprovalRequestView>
> {
  constructor(
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
    @Inject(APPROVAL_CONFIG)
    private readonly config: Pick<ApprovalConfig, 'pendingCallers'>,
  ) {}

  async execute(
    query: ListPendingApprovalsQuery,
  ): Promise<Page<PendingApprovalRequestView>> {
    if (!this.config.pendingCallers.has(query.actor.userId)) {
      throw new ApplicationError(
        'FORBIDDEN',
        'Caller is not allowed to list pending approval requests',
      );
    }
    const page = await this.requests.listPending(query.filter);
    return { ...page, items: page.items.map(toPendingApprovalRequestView) };
  }
}
