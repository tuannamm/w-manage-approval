import { ApprovalRequest } from '../../domain/models/approval-request.aggregate';
import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import {
  APPROVAL_DECIDE_PERMISSION,
  APPROVAL_READ_ALL_PERMISSION,
  type ApprovalRequestState,
} from '../../domain/models/approval-request';
import type { ApprovalRequestRepositoryPort } from '../ports/approval.ports';
import {
  GetApprovalHandler,
  GetApprovalQuery,
  GetApprovalStatusHandler,
  GetApprovalStatusQuery,
  ListAllApprovalsHandler,
  ListAllApprovalsQuery,
  ListInboxApprovalsHandler,
  ListInboxApprovalsQuery,
  ListMineApprovalsHandler,
  ListMineApprovalsQuery,
  ListPendingApprovalsHandler,
  ListPendingApprovalsQuery,
} from './approval.queries';

const actor = (userId: string, ...permissions: string[]): GatewayActor => ({
  userId,
  issuer: 'http://localhost:8081/realms/pm',
  permissions: new Set(permissions),
});

const emptyPage = {
  items: [],
  pageInfo: {
    limit: 20,
    hasNext: false,
    hasPrev: false,
    nextCursor: null,
    prevCursor: null,
  },
};

describe('approval query handlers', () => {
  let requests: jest.Mocked<ApprovalRequestRepositoryPort>;

  beforeEach(() => {
    requests = {
      findById: jest.fn(),
      findPendingBySubject: jest.fn(),
      insert: jest.fn(),
      decideIfPending: jest.fn(),
      reassignPendingByScope: jest.fn(),
      list: jest.fn().mockResolvedValue(emptyPage),
      listPending: jest.fn().mockResolvedValue(emptyPage),
    };
  });

  it('passes inbox scope with canDecideAll based on approvals:decide', async () => {
    const handler = new ListInboxApprovalsHandler(requests);

    await handler.execute(
      new ListInboxApprovalsQuery(actor('u-pm'), { subjectType: 'timesheet' }),
    );
    expect(requests.list).toHaveBeenLastCalledWith(
      { kind: 'inbox', actorId: 'u-pm', canDecideAll: false },
      { subjectType: 'timesheet' },
    );

    await handler.execute(
      new ListInboxApprovalsQuery(actor('u-sm', APPROVAL_DECIDE_PERMISSION), {
        projectId: 'proj-1',
      }),
    );
    expect(requests.list).toHaveBeenLastCalledWith(
      { kind: 'inbox', actorId: 'u-sm', canDecideAll: true },
      { projectId: 'proj-1' },
    );
  });

  it('passes mine scope with actorId', async () => {
    const handler = new ListMineApprovalsHandler(requests);
    await handler.execute(
      new ListMineApprovalsQuery(actor('u-member'), { status: 'approved' }),
    );
    expect(requests.list).toHaveBeenCalledWith(
      { kind: 'mine', actorId: 'u-member' },
      { status: 'approved' },
    );
  });

  it('requires approvals:read-all for ListAllApprovalsHandler', async () => {
    const handler = new ListAllApprovalsHandler(requests);

    await expect(
      handler.execute(
        new ListAllApprovalsQuery(
          actor('u-sm', APPROVAL_DECIDE_PERMISSION),
          {},
        ),
      ),
    ).rejects.toMatchObject({ code: 'FORBIDDEN' });

    await handler.execute(
      new ListAllApprovalsQuery(
        actor('u-admin', APPROVAL_READ_ALL_PERMISSION),
        { status: 'rejected' },
      ),
    );
    expect(requests.list).toHaveBeenCalledWith(
      { kind: 'all' },
      { status: 'rejected' },
    );
  });

  it('enforces viewer visibility in GetApprovalHandler', async () => {
    const ts = new Date('2026-12-08T09:00:00.000Z');
    const doc: ApprovalRequestState = {
      id: '11111111-1111-4111-8111-111111111111',
      subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      requestedBy: { type: 'user', id: 'u-requester' },
      sourceEventId: 'evt-1',
      source: 'w-resource-management',
      approvers: ['u-pm'],
      status: 'pending',
      createdAt: ts,
      updatedAt: ts,
      version: 1,
    };
    requests.findById.mockResolvedValue(ApprovalRequest.reconstitute(doc));
    const handler = new GetApprovalHandler(requests);

    expect(
      (
        await handler.execute(
          new GetApprovalQuery(actor('u-requester'), doc.id),
        )
      ).id,
    ).toBe(doc.id);
    expect(
      (await handler.execute(new GetApprovalQuery(actor('u-pm'), doc.id))).id,
    ).toBe(doc.id);
    expect(
      (
        await handler.execute(
          new GetApprovalQuery(
            actor('u-sm', APPROVAL_DECIDE_PERMISSION),
            doc.id,
          ),
        )
      ).id,
    ).toBe(doc.id);
    expect(
      (
        await handler.execute(
          new GetApprovalQuery(
            actor('u-admin', APPROVAL_READ_ALL_PERMISSION),
            doc.id,
          ),
        )
      ).id,
    ).toBe(doc.id);

    await expect(
      handler.execute(new GetApprovalQuery(actor('u-outsider'), doc.id)),
    ).rejects.toMatchObject({ code: 'APPROVAL_NOT_FOUND' });
  });

  it('GetApprovalStatusHandler defaults to denying everyone and enforces configured allowlist', async () => {
    const denyAllHandler = new GetApprovalStatusHandler(requests, {
      statusCallers: new Set(),
    });
    for (const caller of [
      actor('system:w-resource-management'),
      actor('system:unconfigured-service'),
      actor('u-member'),
      actor('u-sm', APPROVAL_DECIDE_PERMISSION),
      actor('u-admin', APPROVAL_READ_ALL_PERMISSION),
    ]) {
      await expect(
        denyAllHandler.execute(new GetApprovalStatusQuery(caller, 'req-1')),
      ).rejects.toMatchObject({ code: 'FORBIDDEN' });
    }

    const handler = new GetApprovalStatusHandler(requests, {
      statusCallers: new Set(['system:caller-a', 'system:caller-b']),
    });
    const allowedActor = actor('system:caller-a');

    for (const unauthorized of [
      actor('u-member'),
      actor('u-sm', APPROVAL_DECIDE_PERMISSION),
      actor('u-admin', APPROVAL_READ_ALL_PERMISSION),
      actor('system:unconfigured-service'),
    ]) {
      await expect(
        handler.execute(new GetApprovalStatusQuery(unauthorized, 'req-1')),
      ).rejects.toMatchObject({ code: 'FORBIDDEN' });
    }

    await expect(
      handler.execute(new GetApprovalStatusQuery(allowedActor, '   ')),
    ).rejects.toMatchObject({ code: 'VALIDATION_ERROR' });

    requests.findById.mockResolvedValueOnce(null);
    await expect(
      handler.execute(new GetApprovalStatusQuery(allowedActor, 'missing-req')),
    ).resolves.toEqual({ status: 'not_found' });

    const ts = new Date('2026-12-08T09:00:00.000Z');
    for (const status of ['pending', 'approved', 'rejected'] as const) {
      requests.findById.mockResolvedValueOnce(
        ApprovalRequest.reconstitute({
          id: `req-${status}`,
          subject: { type: 'arbitrary_subject', id: 's-1', label: 'Any' },
          requestedBy: { type: 'user', id: 'u-1' },
          sourceEventId: 'evt-1',
          source: 'any-service',
          approvers: [],
          status,
          createdAt: ts,
          updatedAt: ts,
          version: 1,
        }),
      );
      await expect(
        handler.execute(
          new GetApprovalStatusQuery(allowedActor, `req-${status}`),
        ),
      ).resolves.toEqual({ status });
    }
  });

  it('ListPendingApprovalsHandler defaults to denying everyone, enforces APPROVAL_PENDING_CALLERS, and maps PendingApprovalRequestView', async () => {
    const denyAllHandler = new ListPendingApprovalsHandler(requests, {
      pendingCallers: new Set(),
    });
    for (const caller of [
      actor('system:w-dashboard'),
      actor('u-member'),
      actor('u-sm', APPROVAL_DECIDE_PERMISSION),
      actor('u-admin', APPROVAL_READ_ALL_PERMISSION),
    ]) {
      await expect(
        denyAllHandler.execute(new ListPendingApprovalsQuery(caller, {})),
      ).rejects.toMatchObject({ code: 'FORBIDDEN' });
    }

    const handler = new ListPendingApprovalsHandler(requests, {
      pendingCallers: new Set(['system:w-dashboard']),
    });
    for (const unauthorized of [
      actor('u-member'),
      actor('u-sm', APPROVAL_DECIDE_PERMISSION),
      actor('u-admin', APPROVAL_READ_ALL_PERMISSION),
      actor('system:other'),
    ]) {
      await expect(
        handler.execute(new ListPendingApprovalsQuery(unauthorized, {})),
      ).rejects.toMatchObject({ code: 'FORBIDDEN' });
    }

    const ts = new Date('2026-12-08T09:00:00.000Z');
    requests.listPending.mockResolvedValueOnce({
      items: [
        ApprovalRequest.reconstitute({
          id: 'req-pending-1',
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
        }),
      ],
      pageInfo: emptyPage.pageInfo,
    });

    const page = await handler.execute(
      new ListPendingApprovalsQuery(actor('system:w-dashboard'), {
        limit: 100,
        subjectType: 'timesheet',
      }),
    );
    expect(requests.listPending).toHaveBeenCalledWith({
      limit: 100,
      subjectType: 'timesheet',
    });
    expect(page).toEqual({
      items: [
        {
          id: 'req-pending-1',
          subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
          scope: { projectId: 'proj-1', label: 'Core' },
          approvers: ['u-pm'],
          createdAt: '2026-12-08T09:00:00.000Z',
        },
      ],
      pageInfo: emptyPage.pageInfo,
    });
  });
});
