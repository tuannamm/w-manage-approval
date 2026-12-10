import { paginate, type UnitOfWork } from '@lib-infrastructure/database';
import { PaginationError, type Page } from '@lib-infrastructure/pagination';
import type {
  ApprovalListFilter,
  ApprovalListScope,
  ApprovalRequestRepositoryPort,
  DecideIfPendingParams,
  ReassignPendingParams,
} from '../../../application/ports/approval.ports';
import { approvalListSpec } from '../../../bootstrap/list-specs';
import type { ApprovalRequest } from '../../../domain/models/approval-request.aggregate';
import { ApprovalRequestMapper } from './approval.mapper';
import { ApprovalRequestPersistenceRepository } from './approval-persistence.repository';
import type { ApprovalRequestPersistenceEntity } from './approval-request-persistence.entity';

export class MongoApprovalRequestRepository implements ApprovalRequestRepositoryPort {
  constructor(
    private readonly persistence: ApprovalRequestPersistenceRepository,
    private readonly uow?: Pick<UnitOfWork, 'currentSession'>,
  ) {}

  private get model() {
    return this.persistence.getModel();
  }

  getModel() {
    return this.model;
  }

  async findById(id: string): Promise<ApprovalRequest | null> {
    const doc = await this.model
      .findOne({ _id: id })
      .session(this.uow?.currentSession() ?? null)
      .lean()
      .exec();
    return doc ? ApprovalRequestMapper.toDomain(doc) : null;
  }

  async findPendingBySubject(
    subjectType: string,
    subjectId: string,
  ): Promise<ApprovalRequest | null> {
    const doc = await this.model
      .findOne({
        'subject.type': subjectType,
        'subject.id': subjectId,
        status: 'pending',
      })
      .session(this.uow?.currentSession() ?? null)
      .lean()
      .exec();
    return doc ? ApprovalRequestMapper.toDomain(doc) : null;
  }

  async insert(record: ApprovalRequest): Promise<void> {
    // The partial unique index enforces one pending request per subject across concurrent ingests.
    await this.model.collection.insertOne(
      ApprovalRequestMapper.toPersistence(record) as any,
      {
        session: this.uow?.currentSession(),
      },
    );
  }

  async decideIfPending(
    params: DecideIfPendingParams,
  ): Promise<ApprovalRequest | null> {
    // The pending/version compare-and-set enforces single decision under concurrent writers.
    const updated = await this.model
      .findOneAndUpdate(
        {
          _id: params.id,
          status: 'pending',
          version: params.expectedVersion,
        },
        {
          $set: {
            status: params.status,
            decision: params.decision,
            updatedAt: params.updatedAt,
          },
          $inc: { version: 1 },
        },
        {
          returnDocument: 'after',
          session: this.uow?.currentSession(),
        },
      )
      .lean()
      .exec();
    return updated ? ApprovalRequestMapper.toDomain(updated) : null;
  }

  async reassignPendingByScope(params: ReassignPendingParams): Promise<number> {
    // This atomic guard enforces pending-only, strictly newer revisions and increments version once.
    const result = await this.model.collection.updateMany(
      {
        'scope.projectId': params.projectId,
        status: 'pending',
        approversRevision: { $lt: params.approversRevision },
      },
      {
        $set: {
          approvers: [...params.approvers],
          approversRevision: params.approversRevision,
          updatedAt: params.updatedAt,
        },
        $inc: { version: 1 },
      },
      {
        session: this.uow?.currentSession(),
      },
    );
    return result.modifiedCount;
  }

  async list(
    scope: ApprovalListScope,
    filter: ApprovalListFilter,
  ): Promise<Page<ApprovalRequest>> {
    if (filter.order !== undefined && filter.order !== 'desc') {
      throw new PaginationError(
        'INVALID_SORT',
        'Only descending createdAt order is supported',
      );
    }

    let baseScope: Record<string, unknown> | undefined;
    let routeScope: Record<string, unknown>;

    if (scope.kind === 'inbox') {
      routeScope = { route: 'inbox' };
      baseScope = scope.canDecideAll
        ? { status: 'pending' }
        : { status: 'pending', approvers: scope.actorId };
    } else if (scope.kind === 'mine') {
      routeScope = { route: 'mine' };
      baseScope = {
        'requestedBy.id': scope.actorId,
        'requestedBy.type': 'user',
      };
    } else {
      routeScope = { route: 'all' };
      baseScope = undefined;
    }

    const mongoFilter: Record<string, unknown> = {};
    if (filter.status !== undefined) {
      mongoFilter.status = filter.status;
    }
    if (filter.subjectType !== undefined) {
      mongoFilter['subject.type'] = filter.subjectType;
    }
    if (filter.projectId !== undefined) {
      mongoFilter['scope.projectId'] = filter.projectId;
    }

    return paginate<ApprovalRequest, ApprovalRequestPersistenceEntity>(
      this.model,
      {
        spec: approvalListSpec,
        request: {
          sort: filter.sort,
          order: filter.order,
          limit: filter.limit,
          cursor: filter.cursor,
          anchor: filter.anchor,
        },
        baseScope,
        filter: mongoFilter,
        routeScope,
        map: ApprovalRequestMapper.toDomain,
      },
    );
  }
}
