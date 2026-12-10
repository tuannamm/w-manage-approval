import type { ApprovalActor } from '../models/approval-request';
import {
  APPROVAL_DECIDE_PERMISSION,
  APPROVAL_READ_ALL_PERMISSION,
  MAX_DECISION_NOTE_LENGTH,
} from '../models/approval-request';
import {
  buildApprovalRequestState,
  canActorSelfApprove,
  canDecideApproval,
  canReadAllApprovals,
  canViewApproval,
  normalizeDecisionNote,
  resolveEffectiveApprovers,
  shouldApplyReassign,
  toApprovalRequestView,
  toPendingApprovalRequestView,
} from './approval.policy';

const mkActor = (userId: string, ...permissions: string[]): ApprovalActor => ({
  userId,
  permissions: new Set(permissions),
});

describe('approval domain policies', () => {
  describe('resolveEffectiveApprovers', () => {
    it('uses request approvers and revision when no scope record exists', () => {
      expect(resolveEffectiveApprovers(['pm-1'], 2, null)).toEqual({
        approvers: ['pm-1'],
        approversRevision: 2,
      });
    });

    it('uses request approvers when scope record revision is older or equal', () => {
      expect(
        resolveEffectiveApprovers(['pm-2'], 2, {
          id: 'proj-1',
          approvers: ['pm-1'],
          revision: 1,
        }),
      ).toEqual({ approvers: ['pm-2'], approversRevision: 2 });

      expect(
        resolveEffectiveApprovers(['pm-2'], 2, {
          id: 'proj-1',
          approvers: ['pm-1'],
          revision: 2,
        }),
      ).toEqual({ approvers: ['pm-2'], approversRevision: 2 });
    });

    it('uses higher scope record approvers and revision when reassign arrived before older-revision request', () => {
      expect(
        resolveEffectiveApprovers(['pm-old'], 1, {
          id: 'proj-1',
          approvers: ['pm-new'],
          revision: 3,
        }),
      ).toEqual({ approvers: ['pm-new'], approversRevision: 3 });
    });
  });

  describe('shouldApplyReassign', () => {
    it('returns true when no existing scope record exists', () => {
      expect(shouldApplyReassign(1, null)).toBe(true);
    });

    it('returns true only when incoming revision is strictly greater', () => {
      const existing = {
        id: 'proj-1',
        approvers: ['pm-1'],
        revision: 5,
      };
      expect(shouldApplyReassign(4, existing)).toBe(false);
      expect(shouldApplyReassign(5, existing)).toBe(false);
      expect(shouldApplyReassign(6, existing)).toBe(true);
    });
  });

  describe('canActorSelfApprove', () => {
    it('never auto-approves system actors even if listed or granted permission', () => {
      expect(
        canActorSelfApprove(
          { type: 'system', id: 'w-resource' },
          ['w-resource'],
          true,
        ),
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

  describe('buildApprovalRequestState', () => {
    const now = new Date('2026-12-08T10:10:00.000Z');

    it('builds a pending request when autoApprove is false', () => {
      const rec = buildApprovalRequestState({
        id: 'req-1',
        subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        scope: { projectId: 'proj-1', label: 'Alpha' },
        requestedBy: { type: 'user', id: 'u-1' },
        sourceEventId: 'evt-1',
        source: 'w-resource-management',
        approvers: ['u-pm'],
        approversRevision: 1,
        autoApprove: false,
        now,
      });
      expect(rec.status).toBe('pending');
      expect(rec.decision).toBeUndefined();
      expect(rec.approversRevision).toBe(1);
      expect(rec.version).toBe(1);
    });

    it('builds an auto-approved request for user actor', () => {
      const rec = buildApprovalRequestState({
        id: 'req-2',
        subject: { type: 'timesheet', id: 'ts-2', label: 'Week 49' },
        requestedBy: { type: 'user', id: 'u-pm' },
        sourceEventId: 'evt-2',
        source: 'w-resource-management',
        approvers: ['u-pm'],
        autoApprove: true,
        now,
      });
      expect(rec.status).toBe('approved');
      expect(rec.decision).toEqual({ by: 'u-pm', at: now, auto: true });
      expect(rec.scope).toBeUndefined();
      expect(rec.approversRevision).toBeUndefined();
    });

    it('forces pending status if requestedBy is system even if autoApprove=true is passed', () => {
      const rec = buildApprovalRequestState({
        id: 'req-3',
        subject: { type: 'timesheet', id: 'ts-3', label: 'Week 49' },
        requestedBy: { type: 'system', id: 'w-cron' },
        sourceEventId: 'evt-3',
        source: 'w-cron',
        approvers: ['u-pm'],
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
        canDecideApproval(
          mkActor('u-admin', APPROVAL_READ_ALL_PERMISSION),
          req,
        ),
      ).toBe(false);
      expect(canDecideApproval(mkActor('u-requester'), req)).toBe(false);
    });

    it('checks read-all permission', () => {
      expect(
        canReadAllApprovals(mkActor('u-admin', APPROVAL_READ_ALL_PERMISSION)),
      ).toBe(true);
      expect(
        canReadAllApprovals(mkActor('u-sm', APPROVAL_DECIDE_PERMISSION)),
      ).toBe(false);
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
    it('serializes id to id and dates to ISO strings', () => {
      const now = new Date('2026-12-08T10:10:00.000Z');
      const rec = buildApprovalRequestState({
        id: 'req-view',
        subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        scope: { projectId: 'proj-1', label: 'Alpha' },
        requestedBy: { type: 'user', id: 'u-pm' },
        sourceEventId: 'evt-1',
        source: 'w-resource-management',
        approvers: ['u-pm'],
        approversRevision: 3,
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
        approversRevision: 3,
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

  describe('toPendingApprovalRequestView', () => {
    it('returns only pending-view fields with and without scope', () => {
      const now = new Date('2026-12-08T10:10:00.000Z');
      const withScope = buildApprovalRequestState({
        id: 'req-scoped',
        subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        scope: { projectId: 'proj-1', label: 'Alpha' },
        requestedBy: { type: 'user', id: 'u-member' },
        sourceEventId: 'evt-1',
        source: 'w-resource-management',
        approvers: ['u-pm'],
        approversRevision: 3,
        autoApprove: false,
        now,
      });
      expect(toPendingApprovalRequestView(withScope)).toEqual({
        id: 'req-scoped',
        subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        scope: { projectId: 'proj-1', label: 'Alpha' },
        approvers: ['u-pm'],
        createdAt: '2026-12-08T10:10:00.000Z',
      });

      const withoutScope = buildApprovalRequestState({
        id: 'req-unscoped',
        subject: { type: 'expense', id: 'exp-1', label: 'Travel' },
        requestedBy: { type: 'user', id: 'u-member' },
        sourceEventId: 'evt-2',
        source: 'w-finance',
        approvers: [],
        autoApprove: false,
        now,
      });
      const view = toPendingApprovalRequestView(withoutScope);
      expect(view).toEqual({
        id: 'req-unscoped',
        subject: { type: 'expense', id: 'exp-1', label: 'Travel' },
        approvers: [],
        createdAt: '2026-12-08T10:10:00.000Z',
      });
      expect(Object.hasOwn(view, 'scope')).toBe(false);
    });
  });
});
