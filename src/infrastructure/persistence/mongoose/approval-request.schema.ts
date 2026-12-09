import { Schema } from 'mongoose';

export function createApprovalRequestSchema(collection: string): Schema {
  return new Schema(
    {
      _id: { type: String, required: true },
      subject: { type: Schema.Types.Mixed, required: true },
      scope: { type: Schema.Types.Mixed, required: false },
      requestedBy: { type: Schema.Types.Mixed, required: true },
      sourceEventId: { type: String, required: true },
      source: { type: String, required: true },
      approvers: { type: [String], required: true },
      approversRevision: { type: Number, required: false },
      status: {
        type: String,
        enum: ['pending', 'approved', 'rejected'],
        required: true,
      },
      decision: { type: Schema.Types.Mixed, required: false },
      createdAt: { type: Date, required: true },
      updatedAt: { type: Date, required: true },
      version: { type: Number, required: true },
    },
    {
      collection,
      versionKey: false,
      autoIndex: false,
    },
  );
}

export function createApprovalScopeSchema(collection: string): Schema {
  return new Schema(
    {
      _id: { type: String, required: true },
      approvers: { type: [String], required: false },
      revision: { type: Number, required: false },
      lockSeq: { type: Number, required: false },
    },
    {
      collection,
      versionKey: false,
      autoIndex: false,
    },
  );
}
