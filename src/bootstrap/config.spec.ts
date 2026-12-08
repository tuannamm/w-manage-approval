import { resolveApprovalConfig } from './config';

describe('resolveApprovalConfig', () => {
  it('returns default values when env vars are omitted', () => {
    expect(resolveApprovalConfig({})).toEqual({
      approvalCollection: 'approval_requests',
      approvalScopeCollection: 'approval_scope_approvers',
      rabbitmqQueue: 'w-manage-approval',
      rabbitmqExchange: 'pm.events',
      registryUrl: 'http://localhost:8500',
    });
  });

  it('trims custom non-empty values', () => {
    expect(
      resolveApprovalConfig({
        APPROVAL_COLLECTION: ' custom_approvals ',
        APPROVAL_SCOPE_COLLECTION: ' custom_scopes ',
        RABBITMQ_QUEUE: ' custom.queue ',
        RABBITMQ_EXCHANGE: ' custom.events ',
        REGISTRY_URL: ' http://127.0.0.1:8501 ',
      }),
    ).toEqual({
      approvalCollection: 'custom_approvals',
      approvalScopeCollection: 'custom_scopes',
      rabbitmqQueue: 'custom.queue',
      rabbitmqExchange: 'custom.events',
      registryUrl: 'http://127.0.0.1:8501',
    });
  });

  it.each([
    'APPROVAL_COLLECTION',
    'APPROVAL_SCOPE_COLLECTION',
    'RABBITMQ_QUEUE',
    'RABBITMQ_EXCHANGE',
    'REGISTRY_URL',
  ])('throws when %s is blank', (key) => {
    expect(() => resolveApprovalConfig({ [key]: '   ' })).toThrow(
      `${key} must be a non-empty string`,
    );
  });
});
