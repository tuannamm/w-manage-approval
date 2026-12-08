export interface ApprovalConfig {
  readonly approvalCollection: string;
  readonly approvalScopeCollection: string;
  readonly rabbitmqQueue: string;
  readonly rabbitmqExchange: string;
  readonly registryUrl: string;
}

function readNonEmpty(
  env: Record<string, string | undefined>,
  key: string,
  fallback: string,
): string {
  const raw = env[key];
  if (raw === undefined) return fallback;
  const trimmed = raw.trim();
  if (!trimmed) {
    throw new Error(`${key} must be a non-empty string`);
  }
  return trimmed;
}

export function resolveApprovalConfig(
  env: Record<string, string | undefined> = process.env,
): ApprovalConfig {
  return {
    approvalCollection: readNonEmpty(
      env,
      'APPROVAL_COLLECTION',
      'approval_requests',
    ),
    approvalScopeCollection: readNonEmpty(
      env,
      'APPROVAL_SCOPE_COLLECTION',
      'approval_scope_approvers',
    ),
    rabbitmqQueue: readNonEmpty(env, 'RABBITMQ_QUEUE', 'w-manage-approval'),
    rabbitmqExchange: readNonEmpty(env, 'RABBITMQ_EXCHANGE', 'pm.events'),
    registryUrl: readNonEmpty(env, 'REGISTRY_URL', 'http://localhost:8500'),
  };
}
