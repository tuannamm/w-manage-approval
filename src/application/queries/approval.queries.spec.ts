import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import {
  APPROVAL_DECIDE_PERMISSION,
  APPROVAL_READ_ALL_PERMISSION,
  type ApprovalRequestRecord,
} from '../../domain/models/approval-request';
import type { ApprovalRequestRepositoryPort } from '../ports/approval.ports';
import {
  GetApprovalHandler,
  GetApprovalQuery,
  ListAllApprovalsHandler,
  ListAllApprovalsQuery,
  ListInboxApprovalsHandler,
  ListInboxApprovalsQuery,
  ListMineApprovalsHandler,
  ListMineApprovalsQuery,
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
      new ListInboxApprovalsQuery(
        actor('u-sm', APPROVAL_DECIDE_PERMISSION),
        { projectId: 'proj-1' },
      ),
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
        new ListAllApprovalsQuery(actor('u-sm', APPROVAL_DECIDE_PERMISSION), {}),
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
    const doc: ApprovalRequestRecord = {
      _id: '11111111-1111-4111-8111-111111111111',
      subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      requestedBy: { type: 'user', id: 'u-requester' },
      sourceEventId: 'evt-1',
      source: 'w-resource-management',
      approvers: ['u-pm'],
      approversAt: ts,
      status: 'pending',
      createdAt: ts,
      updatedAt: ts,
      version: 1,
    };
    requests.findById.mockResolvedValue(doc);
    const handler = new GetApprovalHandler(requests);

    expect(
      (await handler.execute(new GetApprovalQuery(actor('u-requester'), doc._id)))
        .id,
    ).toBe(doc._id);
    expect(
      (await handler.execute(new GetApprovalQuery(actor('u-pm'), doc._id))).id,
    ).toBe(doc._id);
    expect(
      (
        await handler.execute(
          new GetApprovalQuery(
            actor('u-sm', APPROVAL_DECIDE_PERMISSION),
            doc._id,
          ),
        )
      ).id,
    ).toBe(doc._id);
    expect(
      (
        await handler.execute(
          new GetApprovalQuery(
            actor('u-admin', APPROVAL_READ_ALL_PERMISSION),
            doc._id,
          ),
        )
      ).id,
    ).toBe(doc._id);

    await expect(
      handler.execute(new GetApprovalQuery(actor('u-outsider'), doc._id)),
    ).rejects.toMatchObject({ code: 'APPROVAL_NOT_FOUND' });
  });
});
