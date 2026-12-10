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
  indexes: [
    {
      fields: { createdAt: -1, _id: -1 },
      options: { name: 'approval_created_at_desc' },
    },
    {
      fields: { status: 1, createdAt: -1, _id: -1 },
      options: { name: 'approval_status_created_at_desc' },
    },
    {
      fields: { status: 1, 'subject.type': 1, createdAt: -1, _id: -1 },
      options: { name: 'approval_status_subject_type_created_at_desc' },
    },
    {
      fields: { approvers: 1, status: 1, createdAt: -1, _id: -1 },
      options: { name: 'approval_approvers_status_created_at_desc' },
    },
    {
      fields: { 'requestedBy.id': 1, createdAt: -1, _id: -1 },
      options: { name: 'approval_requested_by_created_at_desc' },
    },
    {
      fields: { 'scope.projectId': 1, status: 1, createdAt: -1, _id: -1 },
      options: { name: 'approval_scope_project_status_created_at_desc' },
    },
    {
      fields: { 'subject.type': 1, 'subject.id': 1, status: 1 },
      options: { name: 'approval_subject_status' },
    },
    {
      fields: { 'subject.type': 1, 'subject.id': 1 },
      options: {
        name: 'approval_subject_pending_unique',
        unique: true,
        partialFilterExpression: { status: 'pending' },
      },
    },
  ],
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
