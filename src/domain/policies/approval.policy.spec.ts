import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import {
  APPROVAL_DECIDE_PERMISSION,
  APPROVAL_READ_ALL_PERMISSION,
  MAX_DECISION_NOTE_LENGTH,
} from '../models/approval-request';
import {
  buildApprovalRequestRecord,
  canActorSelfApprove,
  canDecideApproval,
  canReadAllApprovals,
  canViewApproval,
  normalizeDecisionNote,
  resolveEffectiveApprovers,
  shouldApplyReassign,
  toApprovalRequestView,
} from './approval.policy';

const mkActor = (userId: string, ...permissions: string[]): GatewayActor => ({
  userId,
  issuer: 'http://localhost:8081/realms/pm',
  permissions: new Set(permissions),
});

describe('approval domain policies', () => {
  describe('resolveEffectiveApprovers', () => {
    it('uses event approvers when no scope record exists', () => {
      const occurredAt = new Date('2026-12-08T10:00:00.000Z');
      expect(resolveEffectiveApprovers(['pm-1'], occurredAt, null)).toEqual({
        approvers: ['pm-1'],
        approversAt: occurredAt,
      });
    });

    it('uses event approvers when scope record is older or equal', () => {
      const t1 = new Date('2026-12-08T10:00:00.000Z');
      const t2 = new Date('2026-12-08T10:05:00.000Z');
      expect(
        resolveEffectiveApprovers(['pm-2'], t2, {
          _id: 'proj-1',
          approvers: ['pm-1'],
          occurredAt: t1,
        }),
      ).toEqual({ approvers: ['pm-2'], approversAt: t2 });

      expect(
        resolveEffectiveApprovers(['pm-2'], t2, {
          _id: 'proj-1',
          approvers: ['pm-1'],
          occurredAt: t2,
        }),
      ).toEqual({ approvers: ['pm-2'], approversAt: t2 });
    });

    it('uses newer scope record approvers when reassign arrived before older request', () => {
      const olderRequestAt = new Date('2026-12-08T10:00:00.000Z');
      const newerReassignAt = new Date('2026-12-08T10:05:00.000Z');
      expect(
        resolveEffectiveApprovers(['pm-old'], olderRequestAt, {
          _id: 'proj-1',
          approvers: ['pm-new'],
          occurredAt: newerReassignAt,
        }),
      ).toEqual({ approvers: ['pm-new'], approversAt: newerReassignAt });
    });
  });

  describe('shouldApplyReassign', () => {
    it('returns true when no existing scope record exists', () => {
      expect(
        shouldApplyReassign(new Date('2026-12-08T10:00:00.000Z'), null),
      ).toBe(true);
    });

    it('returns true only when incoming occurredAt is strictly newer', () => {
      const existing = {
        _id: 'proj-1',
        approvers: ['pm-1'],
        occurredAt: new Date('2026-12-08T10:00:00.000Z'),
      };
      expect(
        shouldApplyReassign(new Date('2026-12-08T09:59:59.000Z'), existing),
      ).toBe(false);
      expect(
        shouldApplyReassign(new Date('2026-12-08T10:00:00.000Z'), existing),
      ).toBe(false);
      expect(
        shouldApplyReassign(new Date('2026-12-08T10:00:01.000Z'), existing),
      ).toBe(true);
    });
  });

  describe('canActorSelfApprove', () => {
    it('never auto-approves system actors even if listed or granted permission', () => {
      expect(
        canActorSelfApprove({ type: 'system', id: 'w-resource' }, ['w-resource'], true),
      ).toBe(false);
    });

    it('auto-approves user actor in approvers list', () => {
      expect(
        canActorSelfApprove({ type: 'user', id: 'u-pm' }, ['u-pm'], false),
      ).toBe(true);
    });

    it('auto-approves user actor with approvals:decide permission', () => {
      expect(
        canActorSelfApprove({ type: 'user', id: 'u-sm' }, ['u-pm'], true),
      ).toBe(true);
    });

    it('does not auto-approve regular user outside approvers without permission', () => {
      expect(
        canActorSelfApprove({ type: 'user', id: 'u-member' }, ['u-pm'], false),
      ).toBe(false);
    });
  });

  describe('buildApprovalRequestRecord', () => {
    const now = new Date('2026-12-08T10:10:00.000Z');
    const approversAt = new Date('2026-12-08T10:00:00.000Z');

    it('builds a pending request when autoApprove is false', () => {
      const rec = buildApprovalRequestRecord({
        id: 'req-1',
        subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        scope: { projectId: 'proj-1', label: 'Alpha' },
        requestedBy: { type: 'user', id: 'u-1' },
        sourceEventId: 'evt-1',
        source: 'w-resource-management',
        approvers: ['u-pm'],
        approversAt,
        autoApprove: false,
        now,
      });
      expect(rec.status).toBe('pending');
      expect(rec.decision).toBeUndefined();
      expect(rec.version).toBe(1);
    });

    it('builds an auto-approved request for user actor', () => {
      const rec = buildApprovalRequestRecord({
        id: 'req-2',
        subject: { type: 'timesheet', id: 'ts-2', label: 'Week 49' },
        requestedBy: { type: 'user', id: 'u-pm' },
        sourceEventId: 'evt-2',
        source: 'w-resource-management',
        approvers: ['u-pm'],
        approversAt,
        autoApprove: true,
        now,
      });
      expect(rec.status).toBe('approved');
      expect(rec.decision).toEqual({ by: 'u-pm', at: now, auto: true });
      expect(rec.scope).toBeUndefined();
    });

    it('forces pending status if requestedBy is system even if autoApprove=true is passed', () => {
      const rec = buildApprovalRequestRecord({
        id: 'req-3',
        subject: { type: 'timesheet', id: 'ts-3', label: 'Week 49' },
        requestedBy: { type: 'system', id: 'w-cron' },
        sourceEventId: 'evt-3',
        source: 'w-cron',
        approvers: ['u-pm'],
        approversAt,
        autoApprove: true,
        now,
      });
      expect(rec.status).toBe('pending');
      expect(rec.decision).toBeUndefined();
    });
  });

  describe('access checks (view / decide / read-all)', () => {
    const req = {
      requestedBy: { type: 'user' as const, id: 'u-requester' },
      approvers: ['u-pm'],
    };

    it('allows requester, approver, decide, and read-all to view', () => {
      expect(canViewApproval(mkActor('u-requester'), req)).toBe(true);
      expect(canViewApproval(mkActor('u-pm'), req)).toBe(true);
      expect(
        canViewApproval(mkActor('u-sm', APPROVAL_DECIDE_PERMISSION), req),
      ).toBe(true);
      expect(
        canViewApproval(mkActor('u-admin', APPROVAL_READ_ALL_PERMISSION), req),
      ).toBe(true);
      expect(canViewApproval(mkActor('u-outsider'), req)).toBe(false);
    });

    it('does not treat system requester id as matching user actor', () => {
      const sysReq = {
        requestedBy: { type: 'system' as const, id: 'w-cron' },
        approvers: ['u-pm'],
      };
      expect(canViewApproval(mkActor('w-cron'), sysReq)).toBe(false);
    });

    it('allows only approver or approvals:decide to decide (never admin read-all)', () => {
      expect(canDecideApproval(mkActor('u-pm'), req)).toBe(true);
      expect(
        canDecideApproval(mkActor('u-sm', APPROVAL_DECIDE_PERMISSION), req),
      ).toBe(true);
      expect(
        canDecideApproval(mkActor('u-admin', APPROVAL_READ_ALL_PERMISSION), req),
      ).toBe(false);
      expect(canDecideApproval(mkActor('u-requester'), req)).toBe(false);
    });

    it('checks read-all permission', () => {
      expect(
        canReadAllApprovals(mkActor('u-admin', APPROVAL_READ_ALL_PERMISSION)),
      ).toBe(true);
      expect(canReadAllApprovals(mkActor('u-sm', APPROVAL_DECIDE_PERMISSION))).toBe(
        false,
      );
    });
  });

  describe('normalizeDecisionNote', () => {
    it('allows omitted or blank note on approve and trims non-empty note', () => {
      expect(normalizeDecisionNote('approved', undefined)).toEqual({
        ok: true,
        note: undefined,
      });
      expect(normalizeDecisionNote('approved', '   ')).toEqual({
        ok: true,
        note: undefined,
      });
      expect(normalizeDecisionNote('approved', '  LGTM  ')).toEqual({
        ok: true,
        note: 'LGTM',
      });
    });

    it('requires non-empty trimmed note on reject', () => {
      expect(normalizeDecisionNote('rejected', undefined).ok).toBe(false);
      expect(normalizeDecisionNote('rejected', '').ok).toBe(false);
      expect(normalizeDecisionNote('rejected', '   ').ok).toBe(false);
      expect(normalizeDecisionNote('rejected', '  Missing receipt  ')).toEqual({
        ok: true,
        note: 'Missing receipt',
      });
    });

    it('enforces max length 1000 after trim and string type', () => {
      const exact = `  ${'a'.repeat(MAX_DECISION_NOTE_LENGTH)}  `;
      expect(normalizeDecisionNote('rejected', exact)).toEqual({
        ok: true,
        note: 'a'.repeat(MAX_DECISION_NOTE_LENGTH),
      });
      const tooLong = 'a'.repeat(MAX_DECISION_NOTE_LENGTH + 1);
      expect(normalizeDecisionNote('approved', tooLong).ok).toBe(false);
      expect(normalizeDecisionNote('rejected', tooLong).ok).toBe(false);
      expect(normalizeDecisionNote('approved', 123).ok).toBe(false);
    });
  });

  describe('toApprovalRequestView', () => {
    it('serializes _id to id and dates to ISO strings', () => {
      const now = new Date('2026-12-08T10:10:00.000Z');
      const rec = buildApprovalRequestRecord({
        id: 'req-view',
        subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        scope: { projectId: 'proj-1', label: 'Alpha' },
        requestedBy: { type: 'user', id: 'u-pm' },
        sourceEventId: 'evt-1',
        source: 'w-resource-management',
        approvers: ['u-pm'],
        approversAt: now,
        autoApprove: true,
        now,
      });
      expect(toApprovalRequestView(rec)).toEqual({
        id: 'req-view',
        subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        scope: { projectId: 'proj-1', label: 'Alpha' },
        requestedBy: { type: 'user', id: 'u-pm' },
        sourceEventId: 'evt-1',
        source: 'w-resource-management',
        approvers: ['u-pm'],
        approversAt: '2026-12-08T10:10:00.000Z',
        status: 'approved',
        decision: {
          by: 'u-pm',
          at: '2026-12-08T10:10:00.000Z',
          auto: true,
        },
        createdAt: '2026-12-08T10:10:00.000Z',
        updatedAt: '2026-12-08T10:10:00.000Z',
        version: 1,
      });
    });
  });
});
