import { readFileSync } from 'node:fs';
import { resolve as resolvePath } from 'node:path';

export interface PrecheckRule {
  readonly service: string;
  readonly pattern: string;
  /** Per-attempt RPC timeout. */
  readonly timeoutMs: number;
  /** Extra attempts after the first one, transient failures only. */
  readonly retries: number;
}

export const DEFAULT_PRECHECK_TIMEOUT_MS = 5000;
export const MAX_PRECHECK_TIMEOUT_MS = 30_000;
export const DEFAULT_PRECHECK_RETRIES = 1;
export const MAX_PRECHECK_RETRIES = 3;
const MAX_PRECHECK_RULES = 100;
const MAX_PRECHECK_FILE_BYTES = 64 * 1024;
const MAX_CALLERS = 100;
const MAX_CALLER_LENGTH = 200;
const RULE_KEYS = new Set(['service', 'pattern', 'timeoutMs', 'retries']);

export interface ApprovalConfig {
  /** subject.type -> pre-approval check RPC. Empty when not configured. */
  readonly precheckRules: ReadonlyMap<string, PrecheckRule>;
  /** Identities authorized to call internal `approval.requests.status`. Empty = none. */
  readonly statusCallers: ReadonlySet<string>;
  /** Identities authorized to call internal `approval.requests.listPending`. Empty = none. */
  readonly pendingCallers: ReadonlySet<string>;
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
    precheckRules: loadPrecheckRules(env),
    statusCallers: parseStatusCallers(env.APPROVAL_STATUS_CALLERS),
    pendingCallers: parsePendingCallers(env.APPROVAL_PENDING_CALLERS),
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

function boundedString(value: unknown, where: string): string {
  if (typeof value !== 'string' || !value.trim() || value.length > 200) {
    throw new Error(`${where} must be a non-empty string up to 200 chars`);
  }
  return value.trim();
}

function boundedInt(
  value: unknown,
  where: string,
  min: number,
  max: number,
  fallback: number,
): number {
  if (value === undefined) return fallback;
  if (!Number.isInteger(value) || (value as number) < min || (value as number) > max) {
    throw new Error(`${where} must be an integer between ${min} and ${max}`);
  }
  return value as number;
}

/**
 * Validates the pre-approval check config document:
 * `{ "<subject.type>": { "service", "pattern", "timeoutMs"?, "retries"? } }`.
 * Throws on any unknown key or malformed value (fail fast at startup).
 */
export function parsePrecheckRules(
  document: unknown,
  source = 'precheck config',
): ReadonlyMap<string, PrecheckRule> {
  if (!document || typeof document !== 'object' || Array.isArray(document)) {
    throw new Error(`${source} must be a JSON object keyed by subject type`);
  }
  const entries = Object.entries(document as Record<string, unknown>);
  if (entries.length > MAX_PRECHECK_RULES) {
    throw new Error(`${source} has more than ${MAX_PRECHECK_RULES} entries`);
  }
  const rules = new Map<string, PrecheckRule>();
  for (const [type, raw] of entries) {
    const where = `${source}["${type}"]`;
    if (!type.trim() || type !== type.trim() || type.length > 100) {
      throw new Error(`${source} has an invalid subject type key`);
    }
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
      throw new Error(`${where} must be an object`);
    }
    const entry = raw as Record<string, unknown>;
    for (const key of Object.keys(entry)) {
      if (!RULE_KEYS.has(key)) {
        throw new Error(`${where} has unknown key "${key}"`);
      }
    }
    rules.set(type, {
      service: boundedString(entry.service, `${where}.service`),
      pattern: boundedString(entry.pattern, `${where}.pattern`),
      timeoutMs: boundedInt(
        entry.timeoutMs,
        `${where}.timeoutMs`,
        1,
        MAX_PRECHECK_TIMEOUT_MS,
        DEFAULT_PRECHECK_TIMEOUT_MS,
      ),
      retries: boundedInt(
        entry.retries,
        `${where}.retries`,
        0,
        MAX_PRECHECK_RETRIES,
        DEFAULT_PRECHECK_RETRIES,
      ),
    });
  }
  return rules;
}

function loadPrecheckRules(
  env: Record<string, string | undefined>,
): ReadonlyMap<string, PrecheckRule> {
  const raw = env.APPROVAL_PRECHECK_CONFIG;
  if (raw === undefined) return new Map();
  const path = raw.trim();
  if (!path) throw new Error('APPROVAL_PRECHECK_CONFIG must be a non-empty string');
  let text: string;
  try {
    text = readFileSync(resolvePath(path), 'utf8');
  } catch {
    throw new Error(`APPROVAL_PRECHECK_CONFIG file cannot be read: ${path}`);
  }
  if (Buffer.byteLength(text) > MAX_PRECHECK_FILE_BYTES) {
    throw new Error('APPROVAL_PRECHECK_CONFIG file is too large');
  }
  let document: unknown;
  try {
    document = JSON.parse(text);
  } catch {
    throw new Error(`APPROVAL_PRECHECK_CONFIG is not valid JSON: ${path}`);
  }
  return parsePrecheckRules(document, 'APPROVAL_PRECHECK_CONFIG');
}

export function parseCallerAllowlist(
  raw: string | undefined,
  envKey: string,
): ReadonlySet<string> {
  if (raw === undefined || raw.trim() === '') return new Set();
  const entries = raw.split(',').map((item) => item.trim());
  if (entries.length > MAX_CALLERS) {
    throw new Error(
      `${envKey} cannot list more than ${MAX_CALLERS} callers`,
    );
  }
  const callers = new Set<string>();
  for (const caller of entries) {
    if (!caller || /\s/.test(caller) || caller.length > MAX_CALLER_LENGTH) {
      throw new Error(
        `${envKey} contains an invalid caller identity`,
      );
    }
    callers.add(caller);
  }
  return callers;
}

export function parseStatusCallers(
  raw: string | undefined,
): ReadonlySet<string> {
  return parseCallerAllowlist(raw, 'APPROVAL_STATUS_CALLERS');
}

export function parsePendingCallers(
  raw: string | undefined,
): ReadonlySet<string> {
  return parseCallerAllowlist(raw, 'APPROVAL_PENDING_CALLERS');
}
