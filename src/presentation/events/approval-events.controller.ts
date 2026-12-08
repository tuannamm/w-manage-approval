import { Controller } from '@nestjs/common';
import { CommandBus } from '@nestjs/cqrs';
import { Payload } from '@nestjs/microservices';
import {
  ConsumedAnyEvent,
  type ConsumedEnvelope,
} from '@lib-infrastructure/events';
import { IngestApprovalCommand } from '../../application/commands/ingest-approval.command';

@Controller()
export class ApprovalEventsController {
  constructor(private readonly commandBus: CommandBus) {}

  @ConsumedAnyEvent()
  async handle(
    @Payload() envelope: ConsumedEnvelope<Record<string, unknown>>,
  ): Promise<void> {
    await this.commandBus.execute(new IngestApprovalCommand(envelope));
  }
}
