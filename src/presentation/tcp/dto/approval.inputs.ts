import { Transform } from 'class-transformer';
import { IsIn, IsString, MaxLength, MinLength } from 'class-validator';
import {
  CursorPageQuery,
  IsNonBlank,
  IsUuidV4,
  OptionalField,
} from '@lib-infrastructure/gateway-rpc/worker';
import {
  approvalListSpec,
  pendingApprovalListSpec,
} from '../../../bootstrap/list-specs';
import {
  MAX_DECISION_NOTE_LENGTH,
  type ApprovalStatus,
} from '../../../domain/models/approval-request';

const trimString = ({ value }: { value: unknown }) =>
  typeof value === 'string' ? value.trim() : value;

export class ListApprovalsInput extends CursorPageQuery(approvalListSpec) {
  @OptionalField()
  @IsIn(['desc'])
  declare order: 'desc';

  @OptionalField()
  @IsIn(['pending', 'approved', 'rejected'])
  declare status?: ApprovalStatus;

  @OptionalField()
  @IsString()
  @IsNonBlank()
  declare subjectType?: string;

  @OptionalField()
  @IsString()
  @IsNonBlank()
  declare projectId?: string;
}

export class ListPendingApprovalsInput extends CursorPageQuery(
  pendingApprovalListSpec,
) {
  @OptionalField()
  @IsIn(['desc'])
  declare order: 'desc';

  @OptionalField()
  @IsString()
  @IsNonBlank()
  declare subjectType?: string;
}

export class GetApprovalInput {
  @IsUuidV4()
  id!: string;
}

export class ApproveApprovalInput {
  @IsUuidV4()
  id!: string;

  @OptionalField()
  @Transform(trimString)
  @IsString()
  @MaxLength(MAX_DECISION_NOTE_LENGTH)
  note?: string;
}

export class RejectApprovalInput {
  @IsUuidV4()
  id!: string;

  @Transform(trimString)
  @IsString()
  @MinLength(1)
  @MaxLength(MAX_DECISION_NOTE_LENGTH)
  @IsNonBlank()
  note!: string;
}
