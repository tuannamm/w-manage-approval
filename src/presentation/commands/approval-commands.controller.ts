import { Controller } from '@nestjs/common';
import { CommandBus } from '@nestjs/cqrs';
import { Payload } from '@nestjs/microservices';
import {
  ConsumedCommand,
  type ConsumedCommandEnvelope,
} from '@lib-infrastructure/events';
import { IngestApprovalCommand } from '../../application/commands/ingest-approval.command';
import {
  CreateApprovalRequestData,
  ReassignApproversData,
} from './dto/approval-commands.dto';

export const CREATE_APPROVAL_REQUEST_COMMAND = 'approval.create_request';
export const REASSIGN_APPROVERS_COMMAND = 'approval.reassign_approvers';

@Controller()
export class ApprovalCommandsController {
  constructor(private readonly commandBus: CommandBus) {}

  @ConsumedCommand({
    pattern: CREATE_APPROVAL_REQUEST_COMMAND,
    version: 1,
    data: CreateApprovalRequestData,
  })
  async createRequest(
    @Payload() envelope: ConsumedCommandEnvelope<CreateApprovalRequestData>,
  ): Promise<void> {
    const { data } = envelope;
    await this.commandBus.execute(
      new IngestApprovalCommand({
        kind: 'create_request',
        sourceEventId: envelope.id,
        source: envelope.source,
        actor: {
          type: envelope.actor.type,
          id: envelope.actor.id,
        },
        subject: {
          type: data.subject.type,
          id: data.subject.id,
          label: data.subject.label,
        },
        ...(data.scope !== undefined
          ? {
              scope: {
                projectId: data.scope.projectId,
                label: data.scope.label,
              },
              scopeRevision: data.scopeRevision,
            }
          : {}),
        approvers: [...data.approvers],
      }),
    );
  }

  @ConsumedCommand({
    pattern: REASSIGN_APPROVERS_COMMAND,
    version: 1,
    data: ReassignApproversData,
  })
  async reassignApprovers(
    @Payload() envelope: ConsumedCommandEnvelope<ReassignApproversData>,
  ): Promise<void> {
    const { data } = envelope;
    await this.commandBus.execute(
      new IngestApprovalCommand({
        kind: 'reassign_approvers',
        scope: {
          projectId: data.scope.projectId,
          label: data.scope.label,
        },
        scopeRevision: data.scopeRevision,
        approvers: [...data.approvers],
      }),
    );
  }
}
