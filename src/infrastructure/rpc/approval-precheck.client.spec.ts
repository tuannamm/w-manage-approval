import { ServiceRpcError } from '@org/service-discovery-client';
import type { PrecheckRule } from '../../bootstrap/config';
import {
  FALLBACK_DENY_REASON,
  PRECHECK_SYSTEM_ACTOR,
  ServiceApprovalPrecheck,
  sanitizeDetails,
} from './approval-precheck.client';

const rule: PrecheckRule = {
  service: 'w-x',
  pattern: 'x.check',
  timeoutMs: 1000,
  retries: 1,
};
const input = {
  requestId: 'r-1',
  subject: { type: 'timesheet', id: 'ts-1' },
  deciderId: 'u-1',
};

function make(send: jest.Mock, r: PrecheckRule = rule) {
  const sleep = jest.fn().mockResolvedValue(undefined);
  const close = jest.fn();
  const createRpc = jest.fn(() => ({ send, close }));
  const precheck = new ServiceApprovalPrecheck(
    'http://localhost:1',
    new Map([['timesheet', r]]),
    { createRpc, sleep },
  );
  return { precheck, sleep, close, createRpc };
}

describe('ServiceApprovalPrecheck', () => {
  it('skips types without a rule and never calls RPC', async () => {
    const send = jest.fn();
    const { precheck, createRpc } = make(send);
    await expect(
      precheck.check({ ...input, subject: { type: 'expense', id: 'e' } }),
    ).resolves.toEqual({ kind: 'skipped' });
    expect(send).not.toHaveBeenCalled();
    expect(createRpc).not.toHaveBeenCalled();
  });

  it('sends the contract payload with a system actor and returns allowed', async () => {
    const send = jest.fn().mockResolvedValue({ allowed: true });
    const { precheck } = make(send);
    await expect(precheck.check(input)).resolves.toEqual({ kind: 'allowed' });
    expect(send).toHaveBeenCalledWith('w-x', 'x.check', {
      requestId: 'r-1',
      subject: { type: 'timesheet', id: 'ts-1' },
      deciderId: 'u-1',
      user: PRECHECK_SYSTEM_ACTOR,
    });
  });

  it('returns denied with fixed reason and sanitized details', async () => {
    const send = jest.fn().mockResolvedValue({
      allowed: false,
      reason: 'BUDGET_EXCEEDED',
      details: { overMinutes: 30, note: 'free text with spaces' },
    });
    const { precheck } = make(send);
    await expect(precheck.check(input)).resolves.toEqual({
      kind: 'denied',
      reason: 'BUDGET_EXCEEDED',
      details: { overMinutes: 30 },
    });
  });

  it('replaces a non-code reason with the fallback code', async () => {
    const send = jest
      .fn()
      .mockResolvedValue({ allowed: false, reason: 'you are over budget!' });
    const { precheck } = make(send);
    await expect(precheck.check(input)).resolves.toEqual({
      kind: 'denied',
      reason: FALLBACK_DENY_REASON,
    });
  });

  it('retries transient failures then succeeds', async () => {
    const send = jest
      .fn()
      .mockRejectedValueOnce(new ServiceRpcError('RPC_TIMEOUT', 't'))
      .mockResolvedValueOnce({ allowed: true });
    const { precheck, sleep } = make(send);
    await expect(precheck.check(input)).resolves.toEqual({ kind: 'allowed' });
    expect(send).toHaveBeenCalledTimes(2);
    expect(sleep).toHaveBeenCalledTimes(1);
  });

  it('maps exhausted retries to retryable DEPENDENCY_UNAVAILABLE', async () => {
    const send = jest
      .fn()
      .mockRejectedValue(new ServiceRpcError('RPC_UNAVAILABLE', 'u'));
    const { precheck } = make(send);
    await expect(precheck.check(input)).rejects.toMatchObject({
      code: 'DEPENDENCY_UNAVAILABLE',
      details: { retryable: true },
    });
    expect(send).toHaveBeenCalledTimes(2);
  });

  it('does not retry non-transient errors and honors retries=0', async () => {
    const send = jest.fn().mockRejectedValue(new Error('boom'));
    const { precheck } = make(send);
    await expect(precheck.check(input)).rejects.toMatchObject({
      code: 'DEPENDENCY_UNAVAILABLE',
    });
    expect(send).toHaveBeenCalledTimes(1);

    const send0 = jest
      .fn()
      .mockRejectedValue(new ServiceRpcError('RPC_TIMEOUT', 't'));
    const zero = make(send0, { ...rule, retries: 0 });
    await expect(zero.precheck.check(input)).rejects.toBeDefined();
    expect(send0).toHaveBeenCalledTimes(1);
  });

  it.each([undefined, null, {}, { allowed: 'yes' }])(
    'treats malformed response %p as unavailable',
    async (response) => {
      const send = jest.fn().mockResolvedValue(response);
      const { precheck } = make(send);
      await expect(precheck.check(input)).rejects.toMatchObject({
        code: 'DEPENDENCY_UNAVAILABLE',
      });
    },
  );

  it('closes clients on destroy', async () => {
    const send = jest.fn().mockResolvedValue({ allowed: true });
    const { precheck, close } = make(send);
    await precheck.check(input);
    precheck.onModuleDestroy();
    expect(close).toHaveBeenCalledTimes(1);
  });
});

describe('sanitizeDetails', () => {
  it('drops free text, bad keys, non-objects and oversized payloads', () => {
    expect(sanitizeDetails('x')).toBeUndefined();
    expect(sanitizeDetails([1])).toBeUndefined();
    expect(sanitizeDetails({ 'bad key': 1, msg: 'has spaces' })).toBeUndefined();
    expect(
      sanitizeDetails({
        code: 'OVER_LIMIT',
        n: 5,
        ok: false,
        nested: { a: 1, deep: { b: { c: { d: 1 } } } },
        list: [1, 'a b', 'fine'],
      }),
    ).toEqual({
      code: 'OVER_LIMIT',
      n: 5,
      ok: false,
      nested: { a: 1, deep: { b: {} } },
      list: [1, 'fine'],
    });
    const big = Object.fromEntries(
      Array.from({ length: 20 }, (_, i) => [`k${i}`, Array.from({ length: 5 }, () => 'x'.repeat(64))]),
    );
    expect(sanitizeDetails(big)).toBeUndefined();
  });
});
