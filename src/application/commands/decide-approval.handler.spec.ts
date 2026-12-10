import { ApprovalRequest } from '../../domain/models/approval-request.aggregate';
import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import {
  APPROVAL_DECIDE_PERMISSION,
  APPROVAL_READ_ALL_PERMISSION,
  type ApprovalRequestState,
} from '../../domain/models/approval-request';
import { ApplicationError } from '../errors/application-error';
import type {
  ApprovalEventPublisherPort,
  ApprovalPrecheckPort,
  ApprovalRequestRepositoryPort,
} from '../ports/approval.ports';
import {
  ApproveApprovalCommand,
  ApproveApprovalHandler,
  RejectApprovalCommand,
  RejectApprovalHandler,
} from './decide-approval.command';

const actor = (userId: string, ...permissions: string[]): GatewayActor => ({
  userId,
  issuer: 'http://localhost:8081/realms/pm',
  permissions: new Set(permissions),
});

function makePending(
  overrides: Partial<ApprovalRequestState> = {},
): ApprovalRequest {
  const ts = new Date('2026-12-08T09:00:00.000Z');
  return ApprovalRequest.reconstitute({
    id: '11111111-1111-4111-8111-111111111111',
    subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
    scope: { projectId: 'proj-1', label: 'Core' },
    requestedBy: { type: 'user', id: 'u-requester' },
    sourceEventId: 'evt-1',
    source: 'w-resource-management',
    approvers: ['u-pm'],
    approversRevision: 1,
    status: 'pending',
    createdAt: ts,
    updatedAt: ts,
    version: 1,
    ...overrides,
  });
}

describe('ApproveApprovalHandler & RejectApprovalHandler', () => {
  const now = new Date('2026-12-08T10:00:00.000Z');
  let uow: { run: jest.Mock };
  let requests: jest.Mocked<ApprovalRequestRepositoryPort>;
  let events: jest.Mocked<ApprovalEventPublisherPort>;
  let precheck: jest.Mocked<ApprovalPrecheckPort>;
  let approveHandler: ApproveApprovalHandler;
  let rejectHandler: RejectApprovalHandler;

  beforeEach(() => {
    uow = { run: jest.fn(async (fn: () => Promise<unknown>) => fn()) };
    requests = {
      findById: jest.fn(),
      findPendingBySubject: jest.fn(),
      insert: jest.fn(),
      decideIfPending: jest.fn(),
      reassignPendingByScope: jest.fn(),
      list: jest.fn(),
      listPending: jest.fn(),
    };
    events = {
      publishCreated: jest.fn(),
      publishApproved: jest.fn(),
      publishRejected: jest.fn(),
    };
    precheck = { check: jest.fn().mockResolvedValue({ kind: 'skipped' }) };
    approveHandler = new ApproveApprovalHandler(
      uow,
      requests,
      events,
      { now: () => now },
      precheck,
    );
    rejectHandler = new RejectApprovalHandler(
      uow,
      requests,
      events,
      { now: () => now },
      precheck,
    );
  });

  it('approves pending request as listed approver and emits approved event in transaction', async () => {
    const pending = makePending();
    requests.findById.mockResolvedValue(pending);
    requests.decideIfPending.mockResolvedValue(
      ApprovalRequest.reconstitute({
        ...pending.snapshot(),
        status: 'approved',
        decision: { by: 'u-pm', at: now, note: 'Looks good', auto: false },
        updatedAt: now,
        version: 2,
      }),
    );

    const view = await approveHandler.execute(
      new ApproveApprovalCommand(actor('u-pm'), pending.id, '  Looks good  '),
    );

    expect(uow.run).toHaveBeenCalledTimes(1);
    expect(view.status).toBe('approved');
    expect(view.decision).toEqual({
      by: 'u-pm',
      at: now.toISOString(),
      note: 'Looks good',
      auto: false,
    });
    expect(events.publishApproved).toHaveBeenCalledWith({
      requestId: pending.id,
      subject: pending.subject,
      scope: pending.scope,
      requestedBy: pending.requestedBy,
      decidedBy: 'u-pm',
      note: 'Looks good',
      auto: false,
    });
  });

  it('approves with approvals:decide permission even when not in approvers list', async () => {
    const pending = makePending();
    requests.findById.mockResolvedValue(pending);
    requests.decideIfPending.mockResolvedValue(
      ApprovalRequest.reconstitute({
        ...pending.snapshot(),
        status: 'approved',
        decision: { by: 'u-sm', at: now, auto: false },
        updatedAt: now,
        version: 2,
      }),
    );

    const view = await approveHandler.execute(
      new ApproveApprovalCommand(
        actor('u-sm', APPROVAL_DECIDE_PERMISSION),
        pending.id,
      ),
    );
    expect(view.status).toBe('approved');
    expect(events.publishApproved).toHaveBeenCalledWith(
      expect.objectContaining({ decidedBy: 'u-sm', auto: false }),
    );
  });

  it('rejects pending request with trimmed non-empty note and emits rejected event', async () => {
    const pending = makePending();
    requests.findById.mockResolvedValue(pending);
    requests.decideIfPending.mockResolvedValue(
      ApprovalRequest.reconstitute({
        ...pending.snapshot(),
        status: 'rejected',
        decision: { by: 'u-pm', at: now, note: 'Fix hours', auto: false },
        updatedAt: now,
        version: 2,
      }),
    );

    const view = await rejectHandler.execute(
      new RejectApprovalCommand(actor('u-pm'), pending.id, '  Fix hours  '),
    );

    expect(view.status).toBe('rejected');
    expect(events.publishRejected).toHaveBeenCalledWith({
      requestId: pending.id,
      subject: pending.subject,
      scope: pending.scope,
      requestedBy: pending.requestedBy,
      decidedBy: 'u-pm',
      note: 'Fix hours',
      auto: false,
    });
    expect(events.publishCreated).not.toHaveBeenCalled();
  });

  it('rejects blank note on reject with VALIDATION_ERROR before opening transaction', async () => {
    await expect(
      rejectHandler.execute(
        new RejectApprovalCommand(actor('u-pm'), makePending().id, '   '),
      ),
    ).rejects.toMatchObject({ code: 'VALIDATION_ERROR' });
    expect(uow.run).not.toHaveBeenCalled();
  });

  it('returns FORBIDDEN for admin with approvals:read-all and for requester', async () => {
    const pending = makePending();
    requests.findById.mockResolvedValue(pending);

    await expect(
      approveHandler.execute(
        new ApproveApprovalCommand(
          actor('u-admin', APPROVAL_READ_ALL_PERMISSION),
          pending.id,
        ),
      ),
    ).rejects.toMatchObject({ code: 'FORBIDDEN' });

    await expect(
      rejectHandler.execute(
        new RejectApprovalCommand(actor('u-requester'), pending.id, 'No'),
      ),
    ).rejects.toMatchObject({ code: 'FORBIDDEN' });
  });

  it('returns APPROVAL_NOT_FOUND for invisible outsider or missing id', async () => {
    const pending = makePending();
    requests.findById
      .mockResolvedValueOnce(pending)
      .mockResolvedValueOnce(null);

    await expect(
      approveHandler.execute(
        new ApproveApprovalCommand(actor('u-outsider'), pending.id),
      ),
    ).rejects.toMatchObject({ code: 'APPROVAL_NOT_FOUND' });

    await expect(
      approveHandler.execute(
        new ApproveApprovalCommand(actor('u-pm'), pending.id),
      ),
    ).rejects.toMatchObject({ code: 'APPROVAL_NOT_FOUND' });
  });

  it('returns ALREADY_DECIDED when status is not pending or conditional update loses race', async () => {
    const decided = makePending({ status: 'approved' });
    requests.findById.mockResolvedValueOnce(decided);

    await expect(
      approveHandler.execute(
        new ApproveApprovalCommand(actor('u-pm'), decided.id),
      ),
    ).rejects.toMatchObject({ code: 'ALREADY_DECIDED' });

    const pending = makePending();
    requests.findById.mockResolvedValueOnce(pending);
    requests.decideIfPending.mockResolvedValueOnce(null);

    await expect(
      approveHandler.execute(
        new ApproveApprovalCommand(actor('u-pm'), pending.id),
      ),
    ).rejects.toMatchObject({ code: 'ALREADY_DECIDED' });
    expect(events.publishApproved).not.toHaveBeenCalled();
  });
  describe('pre-approval check', () => {
    const approvedRecord = (pending: ApprovalRequest) =>
      ApprovalRequest.reconstitute({
        ...pending.snapshot(),
        status: 'approved' as const,
        decision: { by: 'u-pm', at: now, auto: false },
        updatedAt: now,
        version: 2,
      });

    it('runs the check after permission check with decider and subject, then commits', async () => {
      const pending = makePending();
      requests.findById.mockResolvedValue(pending);
      precheck.check.mockResolvedValue({ kind: 'allowed' });
      requests.decideIfPending.mockResolvedValue(approvedRecord(pending));

      await approveHandler.execute(
        new ApproveApprovalCommand(actor('u-pm'), pending.id),
      );

      expect(precheck.check).toHaveBeenCalledWith({
        requestId: pending.id,
        subject: { type: 'timesheet', id: 'ts-1' },
        deciderId: 'u-pm',
      });
      expect(requests.decideIfPending).toHaveBeenCalledTimes(1);
      expect(events.publishApproved).toHaveBeenCalledTimes(1);
    });

    it('409 APPROVAL_PRECHECK_REJECTED passes reason + details and never commits', async () => {
      const pending = makePending();
      requests.findById.mockResolvedValue(pending);
      precheck.check.mockResolvedValue({
        kind: 'denied',
        reason: 'BUDGET_EXCEEDED',
        details: { overMinutes: 30 },
      });

      await expect(
        approveHandler.execute(
          new ApproveApprovalCommand(actor('u-pm'), pending.id),
        ),
      ).rejects.toMatchObject({
        code: 'APPROVAL_PRECHECK_REJECTED',
        details: { reason: 'BUDGET_EXCEEDED', details: { overMinutes: 30 } },
      });
      expect(requests.decideIfPending).not.toHaveBeenCalled();
      expect(events.publishApproved).not.toHaveBeenCalled();
    });

    it('propagates unavailable (503) without committing', async () => {
      const pending = makePending();
      requests.findById.mockResolvedValue(pending);
      precheck.check.mockRejectedValue(
        new ApplicationError('DEPENDENCY_UNAVAILABLE', 'down'),
      );

      await expect(
        approveHandler.execute(
          new ApproveApprovalCommand(actor('u-pm'), pending.id),
        ),
      ).rejects.toMatchObject({ code: 'DEPENDENCY_UNAVAILABLE' });
      expect(requests.decideIfPending).not.toHaveBeenCalled();
    });

    it('does not call the check for forbidden deciders or already decided requests', async () => {
      const pending = makePending();
      requests.findById.mockResolvedValue(pending);
      await expect(
        approveHandler.execute(
          new ApproveApprovalCommand(actor('u-other'), pending.id),
        ),
      ).rejects.toBeDefined();
      requests.findById.mockResolvedValue(makePending({ status: 'approved' }));
      await expect(
        approveHandler.execute(
          new ApproveApprovalCommand(actor('u-pm'), pending.id),
        ),
      ).rejects.toMatchObject({ code: 'ALREADY_DECIDED' });
      expect(precheck.check).not.toHaveBeenCalled();
    });

    it('never calls the check on reject', async () => {
      const pending = makePending();
      requests.findById.mockResolvedValue(pending);
      requests.decideIfPending.mockResolvedValue(
        ApprovalRequest.reconstitute({
          ...approvedRecord(pending).snapshot(),
          status: 'rejected',
          decision: { by: 'u-pm', at: now, note: 'No', auto: false },
        }),
      );

      await rejectHandler.execute(
        new RejectApprovalCommand(actor('u-pm'), pending.id, 'No'),
      );
      expect(precheck.check).not.toHaveBeenCalled();
    });

    it('loser of a concurrent approve gets ALREADY_DECIDED after its (idempotent) check', async () => {
      const pending = makePending();
      requests.findById.mockResolvedValue(pending);
      precheck.check.mockResolvedValue({ kind: 'allowed' });
      requests.decideIfPending.mockResolvedValue(null);

      await expect(
        approveHandler.execute(
          new ApproveApprovalCommand(actor('u-pm'), pending.id),
        ),
      ).rejects.toMatchObject({ code: 'ALREADY_DECIDED' });
      expect(events.publishApproved).not.toHaveBeenCalled();
    });
  });
});
