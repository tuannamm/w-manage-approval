import {
  ApprovalRequest,
  ApprovalScopeApprovers,
} from '../../../domain/models/approval-request.aggregate';
import type { ApprovalRequestState } from '../../../domain/models/approval-request';
import type {
  ApprovalRequestPersistenceEntity,
  ApprovalScopePersistenceEntity,
} from './approval-request-persistence.entity';

export class ApprovalRequestMapper {
  static toDomain(doc: ApprovalRequestPersistenceEntity): ApprovalRequest {
    // Select known fields so MongoDB metadata never enters the aggregate.
    const state: ApprovalRequestState = {
      id: doc._id,
      subject: doc.subject,
      ...(doc.scope !== undefined ? { scope: doc.scope } : {}),
      requestedBy: doc.requestedBy,
      sourceEventId: doc.sourceEventId,
      source: doc.source,
      approvers: doc.approvers,
      ...(doc.approversRevision !== undefined
        ? { approversRevision: doc.approversRevision }
        : {}),
      status: doc.status,
      ...(doc.decision !== undefined ? { decision: doc.decision } : {}),
      createdAt: doc.createdAt,
      updatedAt: doc.updatedAt,
      version: doc.version,
    };
    return ApprovalRequest.reconstitute(state);
  }

  static toPersistence(
    request: ApprovalRequest,
  ): ApprovalRequestPersistenceEntity {
    const { id, ...state } = request.snapshot();
    return { _id: id, ...state };
  }
}

export class ApprovalScopeMapper {
  static toDomain(
    doc: ApprovalScopePersistenceEntity | null,
  ): ApprovalScopeApprovers | null {
    if (
      !doc ||
      !Array.isArray(doc.approvers) ||
      !ApprovalScopeApprovers.isValidRevision(doc.revision)
    )
      return null;
    return ApprovalScopeApprovers.reconstitute({
      id: doc._id,
      approvers: doc.approvers,
      revision: doc.revision,
    });
  }
  static toPersistence(
    scope: ApprovalScopeApprovers,
  ): ApprovalScopePersistenceEntity {
    return {
      _id: scope.id,
      approvers: scope.approvers,
      revision: scope.revision,
    };
  }
}
