import { Entity, Field } from '@lib-infrastructure/database';
import { Schema } from 'mongoose';
import type {
  ApprovalDecision,
  ApprovalScope,
  ApprovalStatus,
  ApprovalSubject,
  EventActor,
} from '../../../domain/models/approval-request';

@Entity({
  versionKey: false,
  autoIndex: false,
  bufferCommands: true,
})
export class ApprovalRequestPersistenceEntity {
  @Field({ type: String, required: true })
  _id!: string;
  @Field({ type: Schema.Types.Mixed, required: true })
  subject!: ApprovalSubject;
  @Field({ type: Schema.Types.Mixed, required: false })
  scope?: ApprovalScope;
  @Field({ type: Schema.Types.Mixed, required: true })
  requestedBy!: EventActor;
  @Field({ type: String, required: true })
  sourceEventId!: string;
  @Field({ type: String, required: true })
  source!: string;
  @Field({ type: [String], required: true })
  approvers!: string[];
  @Field({ type: Number, required: false })
  approversRevision?: number;
  @Field({
    type: String,
    enum: ['pending', 'approved', 'rejected'],
    required: true,
  })
  status!: ApprovalStatus;
  @Field({ type: Schema.Types.Mixed, required: false })
  decision?: ApprovalDecision;
  @Field({ type: Date, required: true })
  createdAt!: Date;
  @Field({ type: Date, required: true })
  updatedAt!: Date;
  @Field({ type: Number, required: true })
  version!: number;
}

@Entity({ versionKey: false, autoIndex: false, bufferCommands: true })
export class ApprovalScopePersistenceEntity {
  @Field({ type: String, required: true })
  _id!: string;
  @Field({ type: [String], required: false })
  approvers?: string[];
  @Field({ type: Number, required: false })
  revision?: number;
  @Field({ type: Number, required: false })
  lockSeq?: number;
}
