import { Injectable } from '@nestjs/common';
import { EventBus } from '@nestjs/cqrs';
import { BaseEvent, IntegrationEvent } from '@lib-infrastructure/events';
import { Type } from 'class-transformer';
import {
  IsBoolean,
  IsDefined,
  IsIn,
  IsOptional,
  IsString,
  Matches,
  MaxLength,
  ValidateNested,
} from 'class-validator';
import type {
  ApprovalApprovedPayload,
  ApprovalEventPublisherPort,
  ApprovalRejectedPayload,
} from '../../application/ports/approval.ports';
import { MAX_DECISION_NOTE_LENGTH } from '../../domain/models/approval-request';

export class ApprovalSubjectDto {
  @IsString()
  @Matches(/\S/)
  type!: string;

  @IsString()
  @Matches(/\S/)
  id!: string;

  @IsString()
  @Matches(/\S/)
  @MaxLength(200)
  label!: string;
}

export class ApprovalScopeDto {
  @IsString()
  @Matches(/\S/)
  projectId!: string;

  @IsString()
  @Matches(/\S/)
  @MaxLength(200)
  label!: string;
}

export class ApprovalActorDto {
  @IsIn(['user', 'system'])
  type!: 'user' | 'system';

  @IsString()
  @Matches(/\S/)
  id!: string;
}

export class ApprovalRequestApprovedData implements ApprovalApprovedPayload {
  @IsString()
  @Matches(/\S/)
  requestId!: string;

  @IsDefined()
  @ValidateNested()
  @Type(() => ApprovalSubjectDto)
  subject!: ApprovalSubjectDto;

  @IsOptional()
  @ValidateNested()
  @Type(() => ApprovalScopeDto)
  scope?: ApprovalScopeDto;

  @IsDefined()
  @ValidateNested()
  @Type(() => ApprovalActorDto)
  requestedBy!: ApprovalActorDto;

  @IsString()
  @Matches(/\S/)
  decidedBy!: string;

  @IsOptional()
  @IsString()
  @MaxLength(MAX_DECISION_NOTE_LENGTH)
  note?: string;

  @IsBoolean()
  auto!: boolean;
}

export class ApprovalRequestRejectedData implements ApprovalRejectedPayload {
  @IsString()
  @Matches(/\S/)
  requestId!: string;

  @IsDefined()
  @ValidateNested()
  @Type(() => ApprovalSubjectDto)
  subject!: ApprovalSubjectDto;

  @IsOptional()
  @ValidateNested()
  @Type(() => ApprovalScopeDto)
  scope?: ApprovalScopeDto;

  @IsDefined()
  @ValidateNested()
  @Type(() => ApprovalActorDto)
  requestedBy!: ApprovalActorDto;

  @IsString()
  @Matches(/\S/)
  decidedBy!: string;

  @IsString()
  @Matches(/\S/)
  @MaxLength(MAX_DECISION_NOTE_LENGTH)
  note!: string;
}

@IntegrationEvent({
  type: 'approval_request',
  action: 'approved',
  version: 1,
  data: ApprovalRequestApprovedData,
  activity: (d: ApprovalRequestApprovedData) => ({
    target: {
      type: d.subject.type,
      id: d.subject.id,
      label: d.subject.label,
    },
    ...(d.scope !== undefined
      ? {
          scope: {
            projectId: d.scope.projectId,
            label: d.scope.label,
          },
        }
      : {}),
  }),
})
export class ApprovalRequestApprovedEvent extends BaseEvent<ApprovalRequestApprovedData> {}

@IntegrationEvent({
  type: 'approval_request',
  action: 'rejected',
  version: 1,
  data: ApprovalRequestRejectedData,
  activity: (d: ApprovalRequestRejectedData) => ({
    target: {
      type: d.subject.type,
      id: d.subject.id,
      label: d.subject.label,
    },
    ...(d.scope !== undefined
      ? {
          scope: {
            projectId: d.scope.projectId,
            label: d.scope.label,
          },
        }
      : {}),
  }),
})
export class ApprovalRequestRejectedEvent extends BaseEvent<ApprovalRequestRejectedData> {}

@Injectable()
export class OutboxApprovalEventPublisher
  implements ApprovalEventPublisherPort
{
  constructor(private readonly eventBus: EventBus) {}

  publishApproved(payload: ApprovalApprovedPayload): void {
    this.eventBus.publish(new ApprovalRequestApprovedEvent(payload));
  }

  publishRejected(payload: ApprovalRejectedPayload): void {
    this.eventBus.publish(new ApprovalRequestRejectedEvent(payload));
  }
}
