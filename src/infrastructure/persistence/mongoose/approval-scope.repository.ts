import type { UnitOfWork } from '@lib-infrastructure/database';
import type { ApprovalScopeRepositoryPort } from '../../../application/ports/approval.ports';
import type { ApprovalScopeApprovers } from '../../../domain/models/approval-request.aggregate';
import { ApprovalScopeMapper } from './approval.mapper';
import { ApprovalScopePersistenceRepository } from './approval-persistence.repository';
import type { ApprovalScopePersistenceEntity } from './approval-request-persistence.entity';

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

export class MongoApprovalScopeRepository implements ApprovalScopeRepositoryPort {
  constructor(
    private readonly persistence: ApprovalScopePersistenceRepository,
    private readonly uow?: Pick<UnitOfWork, 'currentSession'>,
  ) {}

  private get model() {
    return this.persistence.getModel();
  }

  async findByProjectId(
    projectId: string,
  ): Promise<ApprovalScopeApprovers | null> {
    const doc = await this.model
      .findOne({ _id: projectId })
      .session(this.uow?.currentSession() ?? null)
      .lean()
      .exec();
    return ApprovalScopeMapper.toDomain(
      doc as ApprovalScopePersistenceEntity | null,
    );
  }

  async lockAndFindByProjectId(
    projectId: string,
  ): Promise<ApprovalScopeApprovers | null> {
    const session = this.uow?.currentSession();
    // The write lock serializes scope revision resolution with request creation in the transaction.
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
      return ApprovalScopeMapper.toDomain(
        doc as ApprovalScopePersistenceEntity | null,
      );
    } catch (error) {
      if (session && isDuplicateKeyError(error)) {
        throw asTransientWriteConflict(error);
      }
      throw error;
    }
  }

  async upsert(record: ApprovalScopeApprovers): Promise<void> {
    const session = this.uow?.currentSession();
    const stored = ApprovalScopeMapper.toPersistence(record);
    // The caller holds the scope write lock; transaction retry preserves monotonic revisions.
    try {
      await this.model.collection.updateOne(
        { _id: stored._id as any },
        {
          $set: {
            approvers: [...stored.approvers!],
            revision: stored.revision,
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
