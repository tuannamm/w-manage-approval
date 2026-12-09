import { Injectable, type OnModuleDestroy } from '@nestjs/common';
import {
  ServiceRpcClient,
  ServiceRpcError,
} from '@org/service-discovery-client';
import { ApplicationError } from '../../application/errors/application-error';
import type {
  ApprovalPrecheckInput,
  ApprovalPrecheckOutcome,
  ApprovalPrecheckPort,
} from '../../application/ports/approval.ports';
import type { PrecheckRule } from '../../bootstrap/config';

export const PRECHECK_SYSTEM_ACTOR = {
  sub: 'system:w-manage-approval',
  iss: 'w-manage-approval',
  permissions: [] as string[],
} as const;

export const FALLBACK_DENY_REASON = 'PRECHECK_DENIED';
const REASON_PATTERN = /^[A-Z][A-Z0-9_]{0,63}$/;
const KEY_PATTERN = /^[A-Za-z][A-Za-z0-9_]{0,39}$/;
const TOKEN_PATTERN = /^[A-Za-z0-9_.:-]{1,64}$/;
const MAX_DETAILS_BYTES = 2048;
const MAX_DETAILS_ENTRIES = 20;
const MAX_DETAILS_DEPTH = 3;
const RETRY_BACKOFF_MS = 100;

interface PrecheckRpc {
  send<TReq, TRes>(
    service: string,
    pattern: string,
    data: TReq,
  ): Promise<TRes>;
  close(): void;
}

export interface PrecheckDeps {
  readonly createRpc?: (rule: PrecheckRule) => PrecheckRpc;
  readonly sleep?: (ms: number) => Promise<void>;
}

function sanitizeValue(value: unknown, depth: number): unknown {
  if (value === null || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : undefined;
  // Identifier-like tokens only: no free text crosses the boundary.
  if (typeof value === 'string') return TOKEN_PATTERN.test(value) ? value : undefined;
  if (depth >= MAX_DETAILS_DEPTH) return undefined;
  if (Array.isArray(value)) {
    return value
      .slice(0, MAX_DETAILS_ENTRIES)
      .map((v) => sanitizeValue(v, depth + 1))
      .filter((v) => v !== undefined);
  }
  if (typeof value === 'object') return sanitizeObject(value, depth + 1);
  return undefined;
}

function sanitizeObject(
  value: object,
  depth: number,
): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  let count = 0;
  for (const [key, raw] of Object.entries(value)) {
    if (count >= MAX_DETAILS_ENTRIES) break;
    if (!KEY_PATTERN.test(key)) continue;
    const clean = sanitizeValue(raw, depth);
    if (clean === undefined) continue;
    out[key] = clean;
    count++;
  }
  return out;
}

/** Bounded, free-text-free copy of callee details; undefined when unusable. */
export function sanitizeDetails(
  details: unknown,
): Record<string, unknown> | undefined {
  if (!details || typeof details !== 'object' || Array.isArray(details)) {
    return undefined;
  }
  const clean = sanitizeObject(details, 0);
  if (Object.keys(clean).length === 0) return undefined;
  if (Buffer.byteLength(JSON.stringify(clean)) > MAX_DETAILS_BYTES) {
    return undefined;
  }
  return clean;
}

const TRANSIENT_CODES = new Set([
  'SERVICE_NOT_FOUND',
  'RESOLVE_TIMEOUT',
  'RPC_TIMEOUT',
  'DISCOVERY_UNAVAILABLE',
  'RPC_UNAVAILABLE',
]);

function isTransient(error: unknown): boolean {
  return error instanceof ServiceRpcError && TRANSIENT_CODES.has(error.code);
}

function unavailable(): ApplicationError {
  return new ApplicationError(
    'DEPENDENCY_UNAVAILABLE',
    'Approval pre-check is temporarily unavailable; retry later',
    { retryable: true },
  );
}

/**
 * Generic pre-approval check over service RPC. Knows nothing about the
 * subject domain: behaviour is driven entirely by the configured rules.
 * The callee must be idempotent per requestId, so retries (and a second
 * decider racing on the same request) are safe.
 */
@Injectable()
export class ServiceApprovalPrecheck
  implements ApprovalPrecheckPort, OnModuleDestroy
{
  private readonly clients = new Map<string, PrecheckRpc>();
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly createRpc: (rule: PrecheckRule) => PrecheckRpc;

  constructor(
    registryUrl: string,
    private readonly rules: ReadonlyMap<string, PrecheckRule>,
    deps: PrecheckDeps = {},
  ) {
    this.sleep =
      deps.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
    this.createRpc =
      deps.createRpc ??
      ((rule) =>
        new ServiceRpcClient({
          registryUrl,
          rpcTimeoutMs: rule.timeoutMs,
          resolveTimeoutMs: Math.min(rule.timeoutMs, 2000),
        }));
  }

  async check(input: ApprovalPrecheckInput): Promise<ApprovalPrecheckOutcome> {
    const rule = this.rules.get(input.subject.type);
    if (!rule) return { kind: 'skipped' };

    const key = input.subject.type;
    let client = this.clients.get(key);
    if (!client) {
      client = this.createRpc(rule);
      this.clients.set(key, client);
    }

    const payload = {
      requestId: input.requestId,
      subject: { type: input.subject.type, id: input.subject.id },
      deciderId: input.deciderId,
      user: PRECHECK_SYSTEM_ACTOR,
    };

    let response: unknown;
    for (let attempt = 0; ; attempt++) {
      try {
        response = await client.send<typeof payload, unknown>(
          rule.service,
          rule.pattern,
          payload,
        );
        break;
      } catch (error) {
        if (!isTransient(error) || attempt >= rule.retries) {
          throw unavailable();
        }
        await this.sleep(RETRY_BACKOFF_MS * (attempt + 1));
      }
    }

    const result = response as
      | { allowed?: unknown; reason?: unknown; details?: unknown }
      | null
      | undefined;
    if (!result || typeof result !== 'object' || typeof result.allowed !== 'boolean') {
      throw unavailable();
    }
    if (result.allowed) return { kind: 'allowed' };

    const reason =
      typeof result.reason === 'string' && REASON_PATTERN.test(result.reason)
        ? result.reason
        : FALLBACK_DENY_REASON;
    const details = sanitizeDetails(result.details);
    return {
      kind: 'denied',
      reason,
      ...(details !== undefined ? { details } : {}),
    };
  }

  onModuleDestroy(): void {
    for (const client of this.clients.values()) client.close();
    this.clients.clear();
  }
}
