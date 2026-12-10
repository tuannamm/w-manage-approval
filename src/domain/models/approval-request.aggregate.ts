import type {
  ApprovalActor,
  ApprovalDecision,
  ApprovalRequestState,
  ApprovalScopeApproversState,
} from './approval-request';
import {
  buildApprovalRequestState,
  canActorSelfApprove,
  canDecideApproval,
  canViewApproval,
  normalizeDecisionNote,
  resolveEffectiveApprovers,
} from '../policies/approval.policy';

export class ApprovalDomainError extends Error {
  constructor(
    readonly code:
      | 'INVALID_SCOPE_REVISION'
      | 'VALIDATION_ERROR'
      | 'APPROVAL_NOT_FOUND'
      | 'FORBIDDEN'
      | 'ALREADY_DECIDED',
    message: string,
    readonly details?: unknown,
  ) {
    super(message);
    this.name = 'ApprovalDomainError';
  }
}

export class ApprovalRequest {
  #state: ApprovalRequestState;

  private constructor(state: ApprovalRequestState) {
    this.#state = structuredClone(state);
  }

  static assertScopeRevision(scope: unknown, revision: unknown): void {
    if (
      scope !== undefined
        ? !ApprovalScopeApprovers.isValidRevision(revision)
        : revision !== undefined
    ) {
      throw new ApprovalDomainError(
        'INVALID_SCOPE_REVISION',
        'invalid-scope-revision',
      );
    }
  }

  static create(
    params: Omit<
      Parameters<typeof buildApprovalRequestState>[0],
      'autoApprove'
    > & {
      hasDecidePermission: boolean;
      scopeApprovers?: ApprovalScopeApprovers | null;
    },
  ): ApprovalRequest {
    ApprovalRequest.assertScopeRevision(params.scope, params.approversRevision);
    const effective =
      params.scope !== undefined
        ? resolveEffectiveApprovers(
            params.approvers,
            params.approversRevision!,
            params.scopeApprovers ?? null,
          )
        : { approvers: [...params.approvers], approversRevision: undefined };
    return new ApprovalRequest(
      buildApprovalRequestState({
        ...params,
        ...effective,
        autoApprove: canActorSelfApprove(
          params.requestedBy,
          effective.approvers,
          params.hasDecidePermission,
        ),
      }),
    );
  }

  /** Reconstitution preserves historical documents without applying new creation rules. */
  static reconstitute(state: ApprovalRequestState): ApprovalRequest {
    return new ApprovalRequest(state);
  }

  get id(): string {
    return this.#state.id;
  }
  get subject() {
    return structuredClone(this.#state.subject);
  }
  get scope() {
    return structuredClone(this.#state.scope);
  }
  get requestedBy() {
    return structuredClone(this.#state.requestedBy);
  }
  get sourceEventId() {
    return this.#state.sourceEventId;
  }
  get source() {
    return this.#state.source;
  }
  get approvers() {
    return [...this.#state.approvers];
  }
  get approversRevision() {
    return this.#state.approversRevision;
  }
  get status() {
    return this.#state.status;
  }
  get decision() {
    return structuredClone(this.#state.decision);
  }
  get createdAt() {
    return new Date(this.#state.createdAt);
  }
  get updatedAt() {
    return new Date(this.#state.updatedAt);
  }
  get version() {
    return this.#state.version;
  }

  snapshot(): ApprovalRequestState {
    return structuredClone(this.#state);
  }

  assertCanDecide(actor: ApprovalActor): void {
    if (!canDecideApproval(actor, this)) {
      if (!canViewApproval(actor, this)) {
        throw new ApprovalDomainError(
          'APPROVAL_NOT_FOUND',
          'Approval request not found',
        );
      }
      throw new ApprovalDomainError(
        'FORBIDDEN',
        'You are not allowed to decide this approval request',
      );
    }
    if (this.status !== 'pending') {
      throw new ApprovalDomainError(
        'ALREADY_DECIDED',
        'Approval request has already been decided',
      );
    }
  }

  decide(
    actor: ApprovalActor,
    status: 'approved' | 'rejected',
    rawNote: unknown,
    now: Date,
  ): void {
    const note = normalizeDecisionNote(status, rawNote);
    if (!note.ok) {
      throw new ApprovalDomainError('VALIDATION_ERROR', note.message, {
        fields: ['note'],
      });
    }
    this.assertCanDecide(actor);
    const decision: ApprovalDecision = {
      by: actor.userId,
      at: new Date(now),
      ...(note.note !== undefined ? { note: note.note } : {}),
      auto: false,
    };
    this.#state = {
      ...this.#state,
      status,
      decision,
      updatedAt: new Date(now),
      version: this.version + 1,
    };
  }

  reassignApprovers(
    approvers: readonly string[],
    revision: number,
    now: Date,
  ): boolean {
    // Matches the adapter's $lt guard, including historical requests without a revision.
    if (
      this.status !== 'pending' ||
      this.approversRevision === undefined ||
      this.approversRevision >= revision
    )
      return false;
    if (!ApprovalScopeApprovers.isValidRevision(revision)) {
      throw new ApprovalDomainError(
        'INVALID_SCOPE_REVISION',
        'invalid-scope-revision',
      );
    }
    this.#state = {
      ...this.#state,
      approvers: [...approvers],
      approversRevision: revision,
      updatedAt: new Date(now),
      version: this.version + 1,
    };
    return true;
  }
}

export class ApprovalScopeApprovers {
  #state: ApprovalScopeApproversState;

  private constructor(state: ApprovalScopeApproversState) {
    this.#state = structuredClone(state);
  }
  static isValidRevision(value: unknown): value is number {
    return typeof value === 'number' && Number.isInteger(value) && value >= 1;
  }
  static create(
    id: string,
    approvers: readonly string[],
    revision: number,
  ): ApprovalScopeApprovers {
    if (!this.isValidRevision(revision)) {
      throw new ApprovalDomainError(
        'INVALID_SCOPE_REVISION',
        'invalid-scope-revision',
      );
    }
    return new ApprovalScopeApprovers({
      id,
      approvers: [...approvers],
      revision,
    });
  }
  static reconstitute(
    state: ApprovalScopeApproversState,
  ): ApprovalScopeApprovers {
    return new ApprovalScopeApprovers(state);
  }
  get id() {
    return this.#state.id;
  }
  get approvers() {
    return [...this.#state.approvers];
  }
  get revision() {
    return this.#state.revision;
  }
  snapshot(): ApprovalScopeApproversState {
    return structuredClone(this.#state);
  }
  reassign(approvers: readonly string[], revision: number): boolean {
    if (!ApprovalScopeApprovers.isValidRevision(revision)) {
      throw new ApprovalDomainError(
        'INVALID_SCOPE_REVISION',
        'invalid-scope-revision',
      );
    }
    if (revision <= this.revision) return false;
    this.#state = { id: this.id, approvers: [...approvers], revision };
    return true;
  }
}
