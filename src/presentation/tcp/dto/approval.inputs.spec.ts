import 'reflect-metadata';
import {
  findGatewayRpcIssues,
  parseGatewayInput,
} from '@lib-infrastructure/gateway-rpc/worker';
import { ApprovalRpcController } from '../approval-rpc.controller';
import {
  ApproveApprovalInput,
  GetApprovalInput,
  ListApprovalsInput,
  ListPendingApprovalsInput,
  RejectApprovalInput,
} from './approval.inputs';

const VALID_ID = '11111111-1111-4111-8111-111111111111';

describe('approval RPC DTOs', () => {
  it('passes gateway RPC controller validation with zero issues', () => {
    expect(findGatewayRpcIssues([ApprovalRpcController])).toEqual([]);
  });

  describe('ListApprovalsInput', () => {
    it('accepts defaults and valid filters', () => {
      const parsed = parseGatewayInput(ListApprovalsInput, {
        limit: '10',
        status: 'pending',
        subjectType: 'timesheet',
        projectId: 'proj-1',
      });
      expect(parsed.sort).toBe('createdAt');
      expect(parsed.order).toBe('desc');
      expect(parsed.limit).toBe(10);
      expect(parsed.status).toBe('pending');
      expect(parsed.subjectType).toBe('timesheet');
      expect(parsed.projectId).toBe('proj-1');
    });

    it('rejects ascending order, invalid status, blank filters, and cursor+anchor', () => {
      expect(() =>
        parseGatewayInput(ListApprovalsInput, { order: 'asc' }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(ListApprovalsInput, { status: 'draft' }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(ListApprovalsInput, { subjectType: '   ' }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(ListApprovalsInput, { projectId: '' }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(ListApprovalsInput, {
          cursor: 'abc',
          anchor: VALID_ID,
        }),
      ).toThrow();
    });
  });

  describe('GetApprovalInput', () => {
    it('requires UUID v4 id', () => {
      expect(parseGatewayInput(GetApprovalInput, { id: VALID_ID }).id).toBe(
        VALID_ID,
      );
      expect(() =>
        parseGatewayInput(GetApprovalInput, { id: 'not-a-uuid' }),
      ).toThrow();
    });
  });

  describe('ApproveApprovalInput', () => {
    it('allows omitted note, blank note, and trims note up to 1000 chars', () => {
      expect(
        parseGatewayInput(ApproveApprovalInput, { id: VALID_ID }).note,
      ).toBeUndefined();
      expect(
        parseGatewayInput(ApproveApprovalInput, {
          id: VALID_ID,
          note: '  ok  ',
        }).note,
      ).toBe('ok');
      expect(
        parseGatewayInput(ApproveApprovalInput, {
          id: VALID_ID,
          note: `  ${'x'.repeat(1000)}  `,
        }).note,
      ).toHaveLength(1000);
    });

    it('rejects note longer than 1000 chars after trim or non-string note', () => {
      expect(() =>
        parseGatewayInput(ApproveApprovalInput, {
          id: VALID_ID,
          note: 'x'.repeat(1001),
        }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(ApproveApprovalInput, { id: VALID_ID, note: 123 }),
      ).toThrow();
    });
  });

  describe('RejectApprovalInput', () => {
    it('requires non-empty note after trim up to 1000 chars', () => {
      expect(
        parseGatewayInput(RejectApprovalInput, {
          id: VALID_ID,
          note: '  Need details  ',
        }).note,
      ).toBe('Need details');
      expect(
        parseGatewayInput(RejectApprovalInput, {
          id: VALID_ID,
          note: `  ${'y'.repeat(1000)}  `,
        }).note,
      ).toHaveLength(1000);
    });

    it('rejects missing, empty, whitespace-only, or >1000-char note', () => {
      expect(() =>
        parseGatewayInput(RejectApprovalInput, { id: VALID_ID }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(RejectApprovalInput, { id: VALID_ID, note: '' }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(RejectApprovalInput, { id: VALID_ID, note: '   ' }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(RejectApprovalInput, {
          id: VALID_ID,
          note: 'y'.repeat(1001),
        }),
      ).toThrow();
    });
  });

  describe('ListPendingApprovalsInput', () => {
    it('defaults limit to 100 and accepts up to 500 with subjectType and cursor', () => {
      const defaults = parseGatewayInput(ListPendingApprovalsInput, {});
      expect(defaults.sort).toBe('createdAt');
      expect(defaults.order).toBe('desc');
      expect(defaults.limit).toBe(100);
      expect(defaults.subjectType).toBeUndefined();

      const custom = parseGatewayInput(ListPendingApprovalsInput, {
        limit: '500',
        subjectType: 'timesheet',
        cursor: 'abc_123',
      });
      expect(custom.limit).toBe(500);
      expect(custom.subjectType).toBe('timesheet');
      expect(custom.cursor).toBe('abc_123');
    });

    it('rejects out-of-range limit, ascending order, blank subjectType, and unknown fields', () => {
      expect(() =>
        parseGatewayInput(ListPendingApprovalsInput, { limit: 501 }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(ListPendingApprovalsInput, { limit: 0 }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(ListPendingApprovalsInput, { order: 'asc' }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(ListPendingApprovalsInput, { subjectType: '   ' }),
      ).toThrow();
      expect(() =>
        parseGatewayInput(ListPendingApprovalsInput, { status: 'pending' }),
      ).toThrow();
    });
  });
});
