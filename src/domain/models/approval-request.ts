export interface EventActor {
  readonly type: 'user' | 'system';
  readonly id: string;
}

export interface ApprovalActor {
  readonly userId: string;
  readonly permissions: ReadonlySet<string>;
}

export const APPROVAL_DECIDE_PERMISSION = 'approvals:decide';
export const APPROVAL_READ_ALL_PERMISSION = 'approvals:read-all';
export const MAX_DECISION_NOTE_LENGTH = 1000;
export const MAX_APPROVAL_LABEL_LENGTH = 200;
export const MAX_APPROVAL_APPROVERS = 50;

export type ApprovalStatus = 'pending' | 'approved' | 'rejected';

export type ApprovalRequestStatus = ApprovalStatus | 'not_found';

export interface ApprovalRequestStatusView {
  readonly status: ApprovalRequestStatus;
}

export interface PendingApprovalRequestView {
  readonly id: string;
  readonly subject: ApprovalSubject;
  readonly scope?: ApprovalScope;
  readonly approvers: string[];
  readonly createdAt: string;
}

export interface ApprovalSubject {
  readonly type: string;
  readonly id: string;
  readonly label: string;
}

export interface ApprovalScope {
  readonly projectId: string;
  readonly label: string;
}

export interface ApprovalDecision {
  readonly by: string;
  readonly at: Date;
  readonly note?: string;
  readonly auto: boolean;
}

export interface ApprovalRequestState {
  readonly id: string;
  readonly subject: ApprovalSubject;
  readonly scope?: ApprovalScope;
  readonly requestedBy: EventActor;
  readonly sourceEventId: string;
  readonly source: string;
  readonly approvers: string[];
  readonly approversRevision?: number;
  readonly status: ApprovalStatus;
  readonly decision?: ApprovalDecision;
  readonly createdAt: Date;
  readonly updatedAt: Date;
  readonly version: number;
}

export interface ApprovalDecisionView {
  readonly by: string;
  readonly at: string;
  readonly note?: string;
  readonly auto: boolean;
}

export interface ApprovalRequestView {
  readonly id: string;
  readonly subject: ApprovalSubject;
  readonly scope?: ApprovalScope;
  readonly requestedBy: EventActor;
  readonly sourceEventId: string;
  readonly source: string;
  readonly approvers: string[];
  readonly approversRevision?: number;
  readonly status: ApprovalStatus;
  readonly decision?: ApprovalDecisionView;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly version: number;
}

export interface ApprovalScopeApproversState {
  readonly id: string;
  readonly approvers: string[];
  readonly revision: number;
}
