import type { Connection, Model } from 'mongoose';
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
import type {
  ApprovalRequestRecord,
  ApprovalRequestView,
} from '../../../domain/models/approval-request';
import { toApprovalRequestView } from '../../../domain/policies/approval.policy';
import { createApprovalRequestSchema } from './approval-request.schema';

export class MongoApprovalRequestRepository
  implements ApprovalRequestRepositoryPort
{
  private readonly model: Model<ApprovalRequestRecord>;

  constructor(
    connection: Connection,
    collectionName: string,
    private readonly uow?: Pick<UnitOfWork, 'currentSession'>,
  ) {
    const modelName = `ApprovalRequest_${collectionName}`;
    this.model =
      (connection.models[modelName] as
        | Model<ApprovalRequestRecord>
        | undefined) ??
      connection.model<ApprovalRequestRecord>(
        modelName,
        createApprovalRequestSchema(collectionName),
        collectionName,
      );
  }

  getModel(): Model<ApprovalRequestRecord> {
    return this.model;
  }

  async ensureIndexes(): Promise<void> {
    const collection = this.model.collection;
    await Promise.all([
      collection.createIndex(
        { createdAt: -1, _id: -1 },
        { name: 'approval_created_at_desc' },
      ),
      collection.createIndex(
        { status: 1, createdAt: -1, _id: -1 },
        { name: 'approval_status_created_at_desc' },
      ),
      collection.createIndex(
        { approvers: 1, status: 1, createdAt: -1, _id: -1 },
        { name: 'approval_approvers_status_created_at_desc' },
      ),
      collection.createIndex(
        { 'requestedBy.id': 1, createdAt: -1, _id: -1 },
        { name: 'approval_requested_by_created_at_desc' },
      ),
      collection.createIndex(
        { 'scope.projectId': 1, status: 1, createdAt: -1, _id: -1 },
        { name: 'approval_scope_project_status_created_at_desc' },
      ),
      collection.createIndex(
        { 'subject.type': 1, 'subject.id': 1, status: 1 },
        { name: 'approval_subject_status' },
      ),
      collection.createIndex(
        { 'subject.type': 1, 'subject.id': 1 },
        {
          name: 'approval_subject_pending_unique',
          unique: true,
          partialFilterExpression: { status: 'pending' },
        },
      ),
    ]);
  }

  async findById(id: string): Promise<ApprovalRequestRecord | null> {
    const doc = await this.model
      .findOne({ _id: id })
      .session(this.uow?.currentSession() ?? null)
      .lean()
      .exec();
    return (doc as ApprovalRequestRecord | null) ?? null;
  }

  async findPendingBySubject(
    subjectType: string,
    subjectId: string,
  ): Promise<ApprovalRequestRecord | null> {
    const doc = await this.model
      .findOne({
        'subject.type': subjectType,
        'subject.id': subjectId,
        status: 'pending',
      })
      .session(this.uow?.currentSession() ?? null)
      .lean()
      .exec();
    return (doc as ApprovalRequestRecord | null) ?? null;
  }

  async insert(record: ApprovalRequestRecord): Promise<void> {
    await this.model.collection.insertOne(record as any, {
      session: this.uow?.currentSession(),
    });
  }

  async decideIfPending(
    params: DecideIfPendingParams,
  ): Promise<ApprovalRequestRecord | null> {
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
    return (updated as ApprovalRequestRecord | null) ?? null;
  }

  async reassignPendingByScope(
    params: ReassignPendingParams,
  ): Promise<number> {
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
  ): Promise<Page<ApprovalRequestView>> {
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

    return paginate<ApprovalRequestView, ApprovalRequestRecord>(this.model, {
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
      map: toApprovalRequestView,
    });
  }
}
