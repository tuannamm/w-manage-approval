import type { Connection, Model } from 'mongoose';
import type { UnitOfWork } from '@lib-infrastructure/database';
import type { ApprovalScopeRepositoryPort } from '../../../application/ports/approval.ports';
import type { ApprovalScopeApproversRecord } from '../../../domain/models/approval-request';
import { createApprovalScopeSchema } from './approval-request.schema';

interface StoredScopeDocument {
  _id: string;
  approvers?: string[];
  revision?: number;
  lockSeq?: number;
}

function toScopeRecord(
  doc: StoredScopeDocument | null,
): ApprovalScopeApproversRecord | null {
  if (
    !doc ||
    !Array.isArray(doc.approvers) ||
    typeof doc.revision !== 'number' ||
    !Number.isInteger(doc.revision) ||
    doc.revision < 1
  ) {
    return null;
  }
  return {
    _id: doc._id,
    approvers: doc.approvers,
    revision: doc.revision,
  };
}

function isDuplicateKeyError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const candidate = error as { code?: unknown; codeName?: unknown };
  return candidate.code === 11000 || candidate.codeName === 'DuplicateKey';
}

function asTransientWriteConflict(error: unknown): Error {
  const conflict = new Error('Concurrent scope upsert conflict', {
    cause: error,
  }) as Error & { errorLabels: string[] };
  conflict.name = 'ScopeWriteConflictError';
  conflict.errorLabels = ['TransientTransactionError'];
  return conflict;
}

export class MongoApprovalScopeRepository
  implements ApprovalScopeRepositoryPort
{
  private readonly model: Model<ApprovalScopeApproversRecord>;

  constructor(
    connection: Connection,
    collectionName: string,
    private readonly uow?: Pick<UnitOfWork, 'currentSession'>,
  ) {
    const modelName = `ApprovalScope_${collectionName}`;
    this.model =
      (connection.models[modelName] as
        | Model<ApprovalScopeApproversRecord>
        | undefined) ??
      connection.model<ApprovalScopeApproversRecord>(
        modelName,
        createApprovalScopeSchema(collectionName),
        collectionName,
      );
  }

  async findByProjectId(
    projectId: string,
  ): Promise<ApprovalScopeApproversRecord | null> {
    const doc = await this.model
      .findOne({ _id: projectId })
      .session(this.uow?.currentSession() ?? null)
      .lean()
      .exec();
    return toScopeRecord(doc as unknown as StoredScopeDocument | null);
  }

  async lockAndFindByProjectId(
    projectId: string,
  ): Promise<ApprovalScopeApproversRecord | null> {
    const session = this.uow?.currentSession();
    try {
      const doc = await this.model.collection.findOneAndUpdate(
        { _id: projectId as any },
        { $inc: { lockSeq: 1 } },
        {
          upsert: true,
          returnDocument: 'after',
          session,
        },
      );
      return toScopeRecord(doc as unknown as StoredScopeDocument | null);
    } catch (error) {
      if (session && isDuplicateKeyError(error)) {
        throw asTransientWriteConflict(error);
      }
      throw error;
    }
  }

  async upsert(record: ApprovalScopeApproversRecord): Promise<void> {
    const session = this.uow?.currentSession();
    try {
      await this.model.collection.updateOne(
        { _id: record._id as any },
        {
          $set: {
            approvers: [...record.approvers],
            revision: record.revision,
          },
          $inc: { lockSeq: 1 },
        },
        {
          upsert: true,
          session,
        },
      );
    } catch (error) {
      if (session && isDuplicateKeyError(error)) {
        throw asTransientWriteConflict(error);
      }
      throw error;
    }
  }
}
