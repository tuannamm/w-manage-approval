export type ApplicationErrorCode =
  | 'VALIDATION_ERROR'
  | 'FORBIDDEN'
  | 'APPROVAL_NOT_FOUND'
  | 'ALREADY_DECIDED'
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
