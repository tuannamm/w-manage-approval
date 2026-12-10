import { ApprovalDomainError } from '../../domain/models/approval-request.aggregate';

export type ApplicationErrorCode =
  | 'VALIDATION_ERROR'
  | 'FORBIDDEN'
  | 'APPROVAL_NOT_FOUND'
  | 'ALREADY_DECIDED'
  | 'APPROVAL_PRECHECK_REJECTED'
  | 'DEPENDENCY_UNAVAILABLE';

export class ApplicationError extends Error {
  constructor(
    readonly code: ApplicationErrorCode,
    message: string,
    readonly details?: unknown,
  ) {
    super(message);
    this.name = 'ApplicationError';
  }
}

/** Preserve the application's public error boundary while aggregates own decision rules. */
export function fromApprovalDomain<T>(action: () => T): T {
  try {
    return action();
  } catch (error) {
    if (
      error instanceof ApprovalDomainError &&
      error.code !== 'INVALID_SCOPE_REVISION'
    ) {
      throw new ApplicationError(error.code, error.message, error.details);
    }
    throw error;
  }
}
