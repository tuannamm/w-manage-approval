import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  parsePendingCallers,
  parsePrecheckRules,
  parseStatusCallers,
  resolveApprovalConfig,
} from './config';

describe('resolveApprovalConfig', () => {
  it('returns default values when env vars are omitted', () => {
    expect(resolveApprovalConfig({})).toEqual({
      precheckRules: new Map(),
      statusCallers: new Set(),
      pendingCallers: new Set(),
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
        APPROVAL_STATUS_CALLERS: ' system:svc-a, system:svc-b ',
        APPROVAL_PENDING_CALLERS: ' system:w-dashboard, system:reader ',
      }),
    ).toEqual({
      precheckRules: new Map(),
      statusCallers: new Set(['system:svc-a', 'system:svc-b']),
      pendingCallers: new Set(['system:w-dashboard', 'system:reader']),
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

  it('parses APPROVAL_STATUS_CALLERS allowlist and rejects malformed entries', () => {
    expect(parseStatusCallers(undefined)).toEqual(new Set());
    expect(parseStatusCallers('   ')).toEqual(new Set());
    expect(parseStatusCallers(' svc-a , svc-b , svc-a ')).toEqual(
      new Set(['svc-a', 'svc-b']),
    );
    expect(() => parseStatusCallers('svc-a,,svc-b')).toThrow(/invalid caller/);
    expect(() => parseStatusCallers('svc a')).toThrow(/invalid caller/);
    expect(() => parseStatusCallers('x'.repeat(201))).toThrow(/invalid caller/);
  });

  it('parses APPROVAL_PENDING_CALLERS allowlist and rejects malformed entries', () => {
    expect(parsePendingCallers(undefined)).toEqual(new Set());
    expect(parsePendingCallers('   ')).toEqual(new Set());
    expect(parsePendingCallers(' system:w-dashboard , svc-b , system:w-dashboard ')).toEqual(
      new Set(['system:w-dashboard', 'svc-b']),
    );
    expect(() => parsePendingCallers('svc-a,,svc-b')).toThrow(
      /APPROVAL_PENDING_CALLERS/,
    );
    expect(() => parsePendingCallers('svc a')).toThrow(/APPROVAL_PENDING_CALLERS/);
  });
});

describe('precheck config', () => {
  const rule = { service: 'w-x', pattern: 'x.check' };

  it('applies defaults and accepts overrides', () => {
    const rules = parsePrecheckRules({
      a: rule,
      b: { ...rule, timeoutMs: 1500, retries: 0 },
    });
    expect(rules.get('a')).toEqual({
      ...rule,
      timeoutMs: 5000,
      retries: 1,
    });
    expect(rules.get('b')).toEqual({ ...rule, timeoutMs: 1500, retries: 0 });
    expect(rules.get('missing')).toBeUndefined();
  });

  it.each([
    ['not an object', []],
    ['null', null],
    ['entry not an object', { a: 'x' }],
    ['missing service', { a: { pattern: 'p' } }],
    ['blank pattern', { a: { service: 's', pattern: '  ' } }],
    ['non-string service', { a: { service: 1, pattern: 'p' } }],
    ['unknown key', { a: { ...rule, extra: 1 } }],
    ['timeout zero', { a: { ...rule, timeoutMs: 0 } }],
    ['timeout too large', { a: { ...rule, timeoutMs: 30001 } }],
    ['timeout fractional', { a: { ...rule, timeoutMs: 1.5 } }],
    ['retries too large', { a: { ...rule, retries: 4 } }],
    ['blank type key', { ' ': rule }],
  ])('rejects %s', (_name, doc) => {
    expect(() => parsePrecheckRules(doc)).toThrow();
  });

  it('loads and validates the file from APPROVAL_PRECHECK_CONFIG', () => {
    const dir = mkdtempSync(join(tmpdir(), 'precheck-'));
    const ok = join(dir, 'ok.json');
    writeFileSync(ok, JSON.stringify({ timesheet: rule }));
    const cfg = resolveApprovalConfig({ APPROVAL_PRECHECK_CONFIG: ok });
    expect(cfg.precheckRules.get('timesheet')?.pattern).toBe('x.check');

    const bad = join(dir, 'bad.json');
    writeFileSync(bad, '{nope');
    expect(() => resolveApprovalConfig({ APPROVAL_PRECHECK_CONFIG: bad })).toThrow(
      /not valid JSON/,
    );
    const invalid = join(dir, 'invalid.json');
    writeFileSync(invalid, JSON.stringify({ timesheet: { service: 's' } }));
    expect(() =>
      resolveApprovalConfig({ APPROVAL_PRECHECK_CONFIG: invalid }),
    ).toThrow(/pattern/);
    expect(() =>
      resolveApprovalConfig({ APPROVAL_PRECHECK_CONFIG: join(dir, 'nope.json') }),
    ).toThrow(/cannot be read/);
    expect(() =>
      resolveApprovalConfig({ APPROVAL_PRECHECK_CONFIG: '  ' }),
    ).toThrow(/non-empty/);
  });
});
