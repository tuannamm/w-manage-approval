import {
  ApprovalRequest,
  ApprovalScopeApprovers,
} from './approval-request.aggregate';
import type { ApprovalActor, ApprovalRequestState } from './approval-request';

const now = new Date('2026-12-09T00:00:00.000Z');
const actor: ApprovalActor = { userId: 'reviewer', permissions: new Set() };
const state = (): ApprovalRequestState => ({
  id: 'request',
  subject: { type: 'generic', id: 'subject', label: 'Subject' },
  scope: { projectId: 'scope', label: 'Scope' },
  requestedBy: { type: 'user', id: 'requester' },
  sourceEventId: 'event',
  source: 'producer',
  approvers: ['reviewer'],
  approversRevision: 1,
  status: 'pending',
  createdAt: now,
  updatedAt: now,
  version: 1,
});

describe('ApprovalRequest aggregate', () => {
  it('keeps state private across creation, snapshots, nested fields, arrays and dates', () => {
    const original = state();
    const request = ApprovalRequest.reconstitute(original);
    original.approvers.push('outsider');
    request.approvers.push('outsider');
    request.subject.label = 'changed';
    request.createdAt.setFullYear(2000);
    request.snapshot().approvers.push('outsider');
    expect(request.snapshot()).toEqual(state());
  });

  it('resolves effective approvers before self-approval and never auto-approves a system actor', () => {
    const {
      status: _status,
      version: _version,
      createdAt: _createdAt,
      updatedAt: _updatedAt,
      ...input
    } = state();
    const scope = ApprovalScopeApprovers.create('scope', ['requester'], 3);
    const request = ApprovalRequest.create({
      ...input,
      now,
      hasDecidePermission: false,
      scopeApprovers: scope,
    });
    expect(request.approvers).toEqual(['requester']);
    expect(request.approversRevision).toBe(3);
    expect(request.status).toBe('approved');
    expect(request.decision).toEqual({ by: 'requester', at: now, auto: true });
    expect(
      ApprovalRequest.create({
        ...input,
        requestedBy: { type: 'system', id: 'reviewer' },
        now,
        hasDecidePermission: true,
      }).status,
    ).toBe('pending');
  });

  it('rejects invalid scope revisions while loading historical documents unchanged', () => {
    const {
      status: _status,
      version: _version,
      createdAt: _createdAt,
      updatedAt: _updatedAt,
      ...input
    } = state();
    for (const revision of [undefined, 0, -1, 1.5]) {
      expect(() =>
        ApprovalRequest.create({
          ...input,
          approversRevision: revision,
          now,
          hasDecidePermission: false,
        }),
      ).toThrow('invalid-scope-revision');
    }
    const legacy = { ...state(), approversRevision: undefined };
    expect(ApprovalRequest.reconstitute(legacy).snapshot()).toEqual(legacy);
  });

  it('enforces decision visibility, permission, rejection note and single decision', () => {
    const request = ApprovalRequest.reconstitute(state());
    expect(() =>
      request.assertCanDecide({ userId: 'outsider', permissions: new Set() }),
    ).toThrow('Approval request not found');
    expect(() =>
      request.assertCanDecide({ userId: 'requester', permissions: new Set() }),
    ).toThrow('You are not allowed');
    expect(() => request.decide(actor, 'rejected', '  ', now)).toThrow(
      'Rejection note must not be empty',
    );
    request.decide(actor, 'rejected', '  Please revise  ', now);
    expect(request.status).toBe('rejected');
    expect(request.decision?.note).toBe('Please revise');
    expect(request.version).toBe(2);
    expect(() => request.decide(actor, 'approved', undefined, now)).toThrow(
      'already been decided',
    );
  });

  it('reassigns only pending requests with a defined, older revision', () => {
    const request = ApprovalRequest.reconstitute(state());
    expect(request.reassignApprovers(['new'], 1, now)).toBe(false);
    expect(request.reassignApprovers(['new'], 2, now)).toBe(true);
    expect(request.approvers).toEqual(['new']);
    expect(request.version).toBe(2);
    const legacy = ApprovalRequest.reconstitute({
      ...state(),
      approversRevision: undefined,
    });
    expect(legacy.reassignApprovers(['new'], 2, now)).toBe(false);
    request.decide(
      { userId: 'new', permissions: new Set() },
      'approved',
      undefined,
      now,
    );
    expect(request.reassignApprovers(['later'], 3, now)).toBe(false);
  });
});

describe('ApprovalScopeApprovers', () => {
  it('accepts only strictly increasing positive integer revisions and copies approvers', () => {
    const scope = ApprovalScopeApprovers.create('scope', ['first'], 2);
    expect(scope.reassign(['stale'], 1)).toBe(false);
    expect(scope.reassign(['same'], 2)).toBe(false);
    expect(scope.reassign(['next'], 3)).toBe(true);
    scope.approvers.push('outsider');
    expect(scope.snapshot()).toEqual({
      id: 'scope',
      approvers: ['next'],
      revision: 3,
    });
    expect(() => scope.reassign(['bad'], 0)).toThrow('invalid-scope-revision');
  });
});
