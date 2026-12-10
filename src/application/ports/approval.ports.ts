import type {
  ApprovalRequest,
  ApprovalScopeApprovers,
} from '../../domain/models/approval-request.aggregate';
import type { EventActor } from '@lib-infrastructure/core';
import type { Page } from '@lib-infrastructure/pagination';
import type {
  ApprovalDecision,
  ApprovalScope,
  ApprovalStatus,
  ApprovalSubject,
} from '../../domain/models/approval-request';

export type ApprovalListScope =
  | {
      readonly kind: 'inbox';
      readonly actorId: string;
      readonly canDecideAll: boolean;
    }
  | {
      readonly kind: 'mine';
      readonly actorId: string;
    }
  | {
      readonly kind: 'all';
    };

export interface ApprovalListFilter {
  readonly sort?: string;
  readonly order?: 'asc' | 'desc';
  readonly limit?: number;
  readonly cursor?: string;
  readonly anchor?: string;
  readonly status?: ApprovalStatus;
  readonly subjectType?: string;
  readonly projectId?: string;
}

export interface PendingApprovalListFilter {
  readonly sort?: string;
  readonly order?: 'asc' | 'desc';
  readonly limit?: number;
  readonly cursor?: string;
  readonly anchor?: string;
  readonly subjectType?: string;
}

export interface DecideIfPendingParams {
  readonly id: string;
  readonly expectedVersion: number;
  readonly status: 'approved' | 'rejected';
  readonly decision: ApprovalDecision;
  readonly updatedAt: Date;
}

export interface ReassignPendingParams {
  readonly projectId: string;
  readonly approvers: readonly string[];
  readonly approversRevision: number;
  readonly updatedAt: Date;
}

export interface ApprovalRequestRepositoryPort {
  findById(id: string): Promise<ApprovalRequest | null>;
  findPendingBySubject(
    subjectType: string,
    subjectId: string,
  ): Promise<ApprovalRequest | null>;
  insert(record: ApprovalRequest): Promise<void>;
  decideIfPending(
    params: DecideIfPendingParams,
  ): Promise<ApprovalRequest | null>;
  reassignPendingByScope(params: ReassignPendingParams): Promise<number>;
  list(
    scope: ApprovalListScope,
    filter: ApprovalListFilter,
  ): Promise<Page<ApprovalRequest>>;
  listPending(
    filter: PendingApprovalListFilter,
  ): Promise<Page<ApprovalRequest>>;
}

export interface ApprovalScopeRepositoryPort {
  findByProjectId(projectId: string): Promise<ApprovalScopeApprovers | null>;
  lockAndFindByProjectId(
    projectId: string,
  ): Promise<ApprovalScopeApprovers | null>;
  upsert(record: ApprovalScopeApprovers): Promise<void>;
}

export interface AuthorizationCheckerPort {
  hasPermission(userId: string, permission: string): Promise<boolean>;
}

export interface ApprovalPrecheckInput {
  readonly requestId: string;
  readonly subject: { readonly type: string; readonly id: string };
  readonly deciderId: string;
}

export type ApprovalPrecheckOutcome =
  | { readonly kind: 'skipped' }
  | { readonly kind: 'allowed' }
  | {
      readonly kind: 'denied';
      readonly reason: string;
      readonly details?: Record<string, unknown>;
    };

/**
 * Optional pre-approval check. Implementations must throw
 * ApplicationError('DEPENDENCY_UNAVAILABLE') when the outcome is unknown.
 */
export interface ApprovalPrecheckPort {
  check(input: ApprovalPrecheckInput): Promise<ApprovalPrecheckOutcome>;
}

export interface ApprovalCreatedPayload {
  readonly requestId: string;
  readonly subject: ApprovalSubject;
  readonly scope?: ApprovalScope;
  readonly requestedBy: EventActor;
  readonly approvers: readonly string[];
}

export interface ApprovalApprovedPayload {
  readonly requestId: string;
  readonly subject: ApprovalSubject;
  readonly scope?: ApprovalScope;
  readonly requestedBy: EventActor;
  readonly decidedBy: string;
  readonly note?: string;
  readonly auto: boolean;
}

export interface ApprovalRejectedPayload {
  readonly requestId: string;
  readonly subject: ApprovalSubject;
  readonly scope?: ApprovalScope;
  readonly requestedBy: EventActor;
  readonly decidedBy: string;
  readonly note: string;
  readonly auto: boolean;
}

export interface ApprovalEventPublisherPort {
  publishCreated(payload: ApprovalCreatedPayload): void;
  publishApproved(payload: ApprovalApprovedPayload): void;
  publishRejected(payload: ApprovalRejectedPayload): void;
}

export interface ApprovalClockPort {
  now(): Date;
}

export interface ApprovalIdGeneratorPort {
  next(): string;
}

export interface TransactionRunnerPort {
  run<T>(fn: () => Promise<T>): Promise<T>;
}
