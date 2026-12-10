import { Controller, UseFilters } from '@nestjs/common';
import { CommandBus, QueryBus } from '@nestjs/cqrs';
import { MessagePattern, Payload } from '@nestjs/microservices';
import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import {
  CurrentActor,
  RequestId,
} from '@lib-infrastructure/gateway-rpc/worker';
import type { Page } from '@lib-infrastructure/pagination';
import {
  ApproveApprovalCommand,
  RejectApprovalCommand,
} from '../../application/commands/decide-approval.command';
import {
  GetApprovalQuery,
  GetApprovalStatusQuery,
  ListAllApprovalsQuery,
  ListInboxApprovalsQuery,
  ListMineApprovalsQuery,
  ListPendingApprovalsQuery,
} from '../../application/queries/approval.queries';
import type {
  ApprovalRequestStatusView,
  ApprovalRequestView,
  PendingApprovalRequestView,
} from '../../domain/models/approval-request';
import {
  ApproveApprovalInput,
  GetApprovalInput,
  ListApprovalsInput,
  ListPendingApprovalsInput,
  RejectApprovalInput,
} from './dto/approval.inputs';
import { ApprovalErrorFilter } from './filters/approval-error.filter';

@Controller()
@UseFilters(ApprovalErrorFilter)
export class ApprovalRpcController {
  constructor(
    private readonly commandBus: CommandBus,
    private readonly queryBus: QueryBus,
  ) {}

  @MessagePattern('approval.inbox.list')
  listInbox(
    @Payload() input: ListApprovalsInput,
    @CurrentActor() actor: GatewayActor,
  ): Promise<Page<ApprovalRequestView>> {
    return this.queryBus.execute(new ListInboxApprovalsQuery(actor, input));
  }

  @MessagePattern('approval.mine.list')
  listMine(
    @Payload() input: ListApprovalsInput,
    @CurrentActor() actor: GatewayActor,
  ): Promise<Page<ApprovalRequestView>> {
    return this.queryBus.execute(new ListMineApprovalsQuery(actor, input));
  }

  @MessagePattern('approval.list')
  listAll(
    @Payload() input: ListApprovalsInput,
    @CurrentActor() actor: GatewayActor,
  ): Promise<Page<ApprovalRequestView>> {
    return this.queryBus.execute(new ListAllApprovalsQuery(actor, input));
  }

  @MessagePattern('approval.get')
  get(
    @Payload() input: GetApprovalInput,
    @CurrentActor() actor: GatewayActor,
  ): Promise<ApprovalRequestView> {
    return this.queryBus.execute(new GetApprovalQuery(actor, input.id));
  }

  /**
   * Internal status lookup for system actors only (no gateway route).
   * Remains generic across all approval subject types.
   */
  @MessagePattern('approval.requests.status')
  status(
    @CurrentActor() actor: GatewayActor,
    @RequestId() requestId: string | undefined,
  ): Promise<ApprovalRequestStatusView> {
    return this.queryBus.execute(
      new GetApprovalStatusQuery(actor, requestId ?? ''),
    );
  }

  /**
   * Internal pending request list for system callers only (no gateway route).
   * Remains generic across all approval subject types.
   */
  @MessagePattern('approval.requests.listPending')
  listPending(
    @Payload() input: ListPendingApprovalsInput,
    @CurrentActor() actor: GatewayActor,
  ): Promise<Page<PendingApprovalRequestView>> {
    return this.queryBus.execute(new ListPendingApprovalsQuery(actor, input));
  }

  @MessagePattern('approval.approve')
  approve(
    @Payload() input: ApproveApprovalInput,
    @CurrentActor() actor: GatewayActor,
  ): Promise<ApprovalRequestView> {
    return this.commandBus.execute(
      new ApproveApprovalCommand(actor, input.id, input.note),
    );
  }

  @MessagePattern('approval.reject')
  reject(
    @Payload() input: RejectApprovalInput,
    @CurrentActor() actor: GatewayActor,
  ): Promise<ApprovalRequestView> {
    return this.commandBus.execute(
      new RejectApprovalCommand(actor, input.id, input.note),
    );
  }
}
