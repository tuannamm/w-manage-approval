import { DatabaseError } from '@lib-infrastructure/database';
import { ApplicationError } from '../../../application/errors/application-error';
import { mapApprovalError } from './approval-error.filter';

describe('mapApprovalError', () => {
  it.each([
    ['VALIDATION_ERROR', 400],
    ['FORBIDDEN', 403],
    ['APPROVAL_NOT_FOUND', 404],
    ['ALREADY_DECIDED', 409],
    ['APPROVAL_PRECHECK_REJECTED', 409],
    ['DEPENDENCY_UNAVAILABLE', 503],
  ] as const)('maps ApplicationError %s to HTTP %d', (code, statusCode) => {
    const mapped = mapApprovalError(
      new ApplicationError(code, 'msg', { field: 'note' }),
    );
    expect(mapped).toEqual({
      statusCode,
      code,
      message: 'msg',
      details: { field: 'note' },
    });
  });

  it('maps DatabaseError to 503 and leaves unknown errors undefined', () => {
    expect(mapApprovalError(new DatabaseError('db down'))).toEqual({
      statusCode: 503,
      code: 'DEPENDENCY_UNAVAILABLE',
      message: 'db down',
    });
    expect(mapApprovalError(new Error('unexpected'))).toBeUndefined();
  });
});
