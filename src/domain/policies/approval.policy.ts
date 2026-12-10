import {
  type EventActor,
  type ApprovalActor,
  APPROVAL_DECIDE_PERMISSION,
  APPROVAL_READ_ALL_PERMISSION,
  MAX_DECISION_NOTE_LENGTH,
  type ApprovalRequestState,
  type ApprovalRequestView,
  type ApprovalScope,
  type ApprovalScopeApproversState,
  type ApprovalSubject,
  type PendingApprovalRequestView,
} from '../models/approval-request';

export function resolveEffectiveApprovers(
  requestApprovers: readonly string[],
  requestRevision: number,
  scopeRecord: ApprovalScopeApproversState | null,
): { approvers: string[]; approversRevision: number } {
  if (scopeRecord && scopeRecord.revision > requestRevision) {
    return {
      approvers: [...scopeRecord.approvers],
      approversRevision: scopeRecord.revision,
    };
  }
  return {
    approvers: [...requestApprovers],
    approversRevision: requestRevision,
  };
}

export function shouldApplyReassign(
  incomingRevision: number,
  existingScope: ApprovalScopeApproversState | null,
): boolean {
  if (!existingScope) return true;
  return incomingRevision > existingScope.revision;
}

export function canActorSelfApprove(
  actor: EventActor,
  approvers: readonly string[],
  hasDecidePermission: boolean,
): boolean {
  if (actor.type !== 'user') return false;
  return approvers.includes(actor.id) || hasDecidePermission;
}

export function buildApprovalRequestState(params: {
  id: string;
  subject: ApprovalSubject;
  scope?: ApprovalScope;
  requestedBy: EventActor;
  sourceEventId: string;
  source: string;
  approvers: readonly string[];
  approversRevision?: number;
  autoApprove: boolean;
  now: Date;
}): ApprovalRequestState {
  const autoApproved = params.autoApprove && params.requestedBy.type === 'user';
  return {
    id: params.id,
    subject: {
      type: params.subject.type,
      id: params.subject.id,
      label: params.subject.label,
    },
    ...(params.scope !== undefined
      ? {
          scope: {
            projectId: params.scope.projectId,
            label: params.scope.label,
          },
        }
      : {}),
    requestedBy: {
      type: params.requestedBy.type,
      id: params.requestedBy.id,
    },
    sourceEventId: params.sourceEventId,
    source: params.source,
    approvers: [...params.approvers],
    ...(params.approversRevision !== undefined
      ? { approversRevision: params.approversRevision }
      : {}),
    status: autoApproved ? 'approved' : 'pending',
    ...(autoApproved
      ? {
          decision: {
            by: params.requestedBy.id,
            at: params.now,
            auto: true,
          },
        }
      : {}),
    createdAt: params.now,
    updatedAt: params.now,
    version: 1,
  };
}

export function canDecideApproval(
  actor: ApprovalActor,
  request: Pick<ApprovalRequestState, 'approvers'>,
): boolean {
  return (
    actor.permissions.has(APPROVAL_DECIDE_PERMISSION) ||
    request.approvers.includes(actor.userId)
  );
}

export function canReadAllApprovals(actor: ApprovalActor): boolean {
  return actor.permissions.has(APPROVAL_READ_ALL_PERMISSION);
}

export function canViewApproval(
  actor: ApprovalActor,
  request: Pick<ApprovalRequestState, 'requestedBy' | 'approvers'>,
): boolean {
  if (
    request.requestedBy.type === 'user' &&
    request.requestedBy.id === actor.userId
  ) {
    return true;
  }
  return (
    request.approvers.includes(actor.userId) ||
    actor.permissions.has(APPROVAL_DECIDE_PERMISSION) ||
    actor.permissions.has(APPROVAL_READ_ALL_PERMISSION)
  );
}

export type NoteValidationResult =
  | { readonly ok: true; readonly note?: string }
  | { readonly ok: false; readonly message: string };

export function normalizeDecisionNote(
  decision: 'approved' | 'rejected',
  rawNote: unknown,
): NoteValidationResult {
  if (rawNote === undefined) {
    if (decision === 'rejected') {
      return { ok: false, message: 'Rejection note is required' };
    }
    return { ok: true, note: undefined };
  }
  if (typeof rawNote !== 'string') {
    return { ok: false, message: 'Decision note must be a string' };
  }
  const trimmed = rawNote.trim();
  if (trimmed.length > MAX_DECISION_NOTE_LENGTH) {
    return {
      ok: false,
      message: `Decision note must not exceed ${MAX_DECISION_NOTE_LENGTH} characters`,
    };
  }
  if (decision === 'rejected' && trimmed.length === 0) {
    return { ok: false, message: 'Rejection note must not be empty' };
  }
  return { ok: true, note: trimmed.length > 0 ? trimmed : undefined };
}

function toIso(value: Date | string): string {
  return value instanceof Date
    ? value.toISOString()
    : new Date(value).toISOString();
}

export function toApprovalRequestView(
  doc: ApprovalRequestState,
): ApprovalRequestView {
  return {
    id: doc.id,
    subject: {
      type: doc.subject.type,
      id: doc.subject.id,
      label: doc.subject.label,
    },
    ...(doc.scope !== undefined
      ? {
          scope: {
            projectId: doc.scope.projectId,
            label: doc.scope.label,
          },
        }
      : {}),
    requestedBy: {
      type: doc.requestedBy.type,
      id: doc.requestedBy.id,
    },
    sourceEventId: doc.sourceEventId,
    source: doc.source,
    approvers: [...doc.approvers],
    ...(doc.approversRevision !== undefined
      ? { approversRevision: doc.approversRevision }
      : {}),
    status: doc.status,
    ...(doc.decision !== undefined
      ? {
          decision: {
            by: doc.decision.by,
            at: toIso(doc.decision.at),
            ...(doc.decision.note !== undefined
              ? { note: doc.decision.note }
              : {}),
            auto: doc.decision.auto,
          },
        }
      : {}),
    createdAt: toIso(doc.createdAt),
    updatedAt: toIso(doc.updatedAt),
    version: doc.version,
  };
}

export function toPendingApprovalRequestView(
  doc: ApprovalRequestState,
): PendingApprovalRequestView {
  return {
    id: doc.id,
    subject: {
      type: doc.subject.type,
      id: doc.subject.id,
      label: doc.subject.label,
    },
    ...(doc.scope !== undefined
      ? {
          scope: {
            projectId: doc.scope.projectId,
            label: doc.scope.label,
          },
        }
      : {}),
    approvers: [...doc.approvers],
    createdAt: toIso(doc.createdAt),
  };
}
