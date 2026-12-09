import { Type } from 'class-transformer';
import {
  ArrayMaxSize,
  ArrayUnique,
  IsArray,
  IsDefined,
  IsInt,
  IsObject,
  IsString,
  Matches,
  MaxLength,
  Min,
  ValidateIf,
  ValidateNested,
  registerDecorator,
  type ValidationArguments,
} from 'class-validator';
import {
  MAX_APPROVAL_APPROVERS,
  MAX_APPROVAL_LABEL_LENGTH,
} from '../../../domain/models/approval-request';

export function IsScopeRevisionForScope(): PropertyDecorator {
  return (target, propertyKey) => {
    registerDecorator({
      name: 'isScopeRevisionForScope',
      target: target.constructor,
      propertyName: String(propertyKey),
      validator: {
        validate(value: unknown, args: ValidationArguments): boolean {
          const obj = args.object as { scope?: unknown };
          if (obj.scope === undefined) {
            return value === undefined;
          }
          return (
            typeof value === 'number' && Number.isInteger(value) && value >= 1
          );
        },
        defaultMessage(args: ValidationArguments): string {
          const obj = args.object as { scope?: unknown };
          if (obj.scope === undefined) {
            return 'scopeRevision must be omitted when scope is absent';
          }
          return 'scopeRevision must be an integer >= 1 when scope is present';
        },
      },
    });
  };
}

export class ApprovalCommandSubjectDto {
  @IsString()
  @Matches(/\S/)
  type!: string;

  @IsString()
  @Matches(/\S/)
  id!: string;

  @IsString()
  @Matches(/\S/)
  @MaxLength(MAX_APPROVAL_LABEL_LENGTH)
  label!: string;
}

export class ApprovalCommandScopeDto {
  @IsString()
  @Matches(/\S/)
  projectId!: string;

  @IsString()
  @Matches(/\S/)
  @MaxLength(MAX_APPROVAL_LABEL_LENGTH)
  label!: string;
}

export class CreateApprovalRequestData {
  @IsDefined()
  @IsObject()
  @ValidateNested()
  @Type(() => ApprovalCommandSubjectDto)
  subject!: ApprovalCommandSubjectDto;

  @ValidateIf((_object, value) => value !== undefined)
  @IsObject()
  @ValidateNested()
  @Type(() => ApprovalCommandScopeDto)
  scope?: ApprovalCommandScopeDto;

  @IsScopeRevisionForScope()
  scopeRevision?: number;

  @IsArray()
  @ArrayMaxSize(MAX_APPROVAL_APPROVERS)
  @ArrayUnique()
  @IsString({ each: true })
  @Matches(/\S/, { each: true })
  approvers!: string[];
}

export class ReassignApproversData {
  @IsDefined()
  @IsObject()
  @ValidateNested()
  @Type(() => ApprovalCommandScopeDto)
  scope!: ApprovalCommandScopeDto;

  @IsInt()
  @Min(1)
  scopeRevision!: number;

  @IsArray()
  @ArrayMaxSize(MAX_APPROVAL_APPROVERS)
  @ArrayUnique()
  @IsString({ each: true })
  @Matches(/\S/, { each: true })
  approvers!: string[];
}
