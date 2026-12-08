import { Inject } from '@nestjs/common';
import { QueryHandler, type IQueryHandler } from '@nestjs/cqrs';
import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import type { Page } from '@lib-infrastructure/pagination';
import { APPROVAL_REQUEST_REPOSITORY } from '../../bootstrap/tokens';
import {
  APPROVAL_DECIDE_PERMISSION,
  type ApprovalRequestView,
} from '../../domain/models/approval-request';
import {
  canReadAllApprovals,
  canViewApproval,
  toApprovalRequestView,
} from '../../domain/policies/approval.policy';
import { ApplicationError } from '../errors/application-error';
import type {
  ApprovalListFilter,
  ApprovalRequestRepositoryPort,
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

@QueryHandler(ListInboxApprovalsQuery)
export class ListInboxApprovalsHandler
  implements IQueryHandler<ListInboxApprovalsQuery, Page<ApprovalRequestView>>
{
  constructor(
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
  ) {}

  execute(query: ListInboxApprovalsQuery): Promise<Page<ApprovalRequestView>> {
    return this.requests.list(
      {
        kind: 'inbox',
        actorId: query.actor.userId,
        canDecideAll: query.actor.permissions.has(APPROVAL_DECIDE_PERMISSION),
      },
      query.filter,
    );
  }
}

@QueryHandler(ListMineApprovalsQuery)
export class ListMineApprovalsHandler
  implements IQueryHandler<ListMineApprovalsQuery, Page<ApprovalRequestView>>
{
  constructor(
    @Inject(APPROVAL_REQUEST_REPOSITORY)
    private readonly requests: ApprovalRequestRepositoryPort,
  ) {}

  execute(query: ListMineApprovalsQuery): Promise<Page<ApprovalRequestView>> {
    return this.requests.list(
      {
        kind: 'mine',
        actorId: query.actor.userId,
      },
      query.filter,
    );
  }
}

@QueryHandler(ListAllApprovalsQuery)
export class ListAllApprovalsHandler
  implements IQueryHandler<ListAllApprovalsQuery, Page<ApprovalRequestView>>
{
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
    return this.requests.list({ kind: 'all' }, query.filter);
  }
}

@QueryHandler(GetApprovalQuery)
export class GetApprovalHandler
  implements IQueryHandler<GetApprovalQuery, ApprovalRequestView>
{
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
