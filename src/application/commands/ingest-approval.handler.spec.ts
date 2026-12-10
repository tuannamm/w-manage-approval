import {
  ApprovalScopeApprovers,
  type ApprovalRequest,
} from '../../domain/models/approval-request.aggregate';
import { NonRetryableError } from '@lib-infrastructure/rabbitmq';
import type {} from '../../domain/models/approval-request';
import type {
  ApprovalApprovedPayload,
  ApprovalEventPublisherPort,
  ApprovalRequestRepositoryPort,
  ApprovalScopeRepositoryPort,
  AuthorizationCheckerPort,
} from '../ports/approval.ports';
import {
  IngestApprovalCommand,
  IngestApprovalHandler,
  type IngestApprovalInput,
} from './ingest-approval.command';

type CreateInput = Extract<IngestApprovalInput, { kind: 'create_request' }>;
type ReassignInput = Extract<
  IngestApprovalInput,
  { kind: 'reassign_approvers' }
>;

function makeCreateInput(overrides: Partial<CreateInput> = {}): CreateInput {
  return {
    kind: 'create_request',
    sourceEventId: 'cmd-1',
    source: 'w-resource-management',
    actor: { type: 'user', id: 'u-member' },
    subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
    approvers: ['u-pm'],
    ...overrides,
  };
}

function makeReassignInput(
  overrides: Partial<ReassignInput> = {},
): ReassignInput {
  return {
    kind: 'reassign_approvers',
    scope: { projectId: 'proj-1', label: 'Core' },
    scopeRevision: 2,
    approvers: ['u-new'],
    ...overrides,
  };
}

describe('IngestApprovalHandler', () => {
  const fixedNow = new Date('2026-12-08T10:05:00.000Z');
  let requests: jest.Mocked<ApprovalRequestRepositoryPort>;
  let scopes: jest.Mocked<ApprovalScopeRepositoryPort>;
  let authz: jest.Mocked<AuthorizationCheckerPort>;
  let events: jest.Mocked<ApprovalEventPublisherPort>;
  let handler: IngestApprovalHandler;
  let idSeq = 0;

  beforeEach(() => {
    idSeq = 0;
    requests = {
      findById: jest.fn(),
      findPendingBySubject: jest.fn().mockResolvedValue(null),
      insert: jest.fn().mockResolvedValue(undefined),
      decideIfPending: jest.fn(),
      reassignPendingByScope: jest.fn().mockResolvedValue(0),
      list: jest.fn(),
      listPending: jest.fn(),
    };
    scopes = {
      findByProjectId: jest.fn().mockResolvedValue(null),
      lockAndFindByProjectId: jest.fn().mockResolvedValue(null),
      upsert: jest.fn().mockResolvedValue(undefined),
    };
    authz = {
      hasPermission: jest.fn().mockResolvedValue(false),
    };
    events = {
      publishCreated: jest.fn(),
      publishApproved: jest.fn(),
      publishRejected: jest.fn(),
    };
    handler = new IngestApprovalHandler(
      requests,
      scopes,
      authz,
      events,
      { now: () => fixedNow },
      { next: () => `req-${++idSeq}` },
    );
  });

  it('throws NonRetryableError when scopeRevision invariants are violated', async () => {
    for (const bad of [
      makeCreateInput({
        scope: { projectId: 'proj-1', label: 'Core' },
      }),
      makeCreateInput({
        scope: { projectId: 'proj-1', label: 'Core' },
        scopeRevision: 0,
      }),
      makeCreateInput({
        scope: { projectId: 'proj-1', label: 'Core' },
        scopeRevision: -1,
      }),
      makeCreateInput({
        scope: { projectId: 'proj-1', label: 'Core' },
        scopeRevision: 1.5,
      }),
      makeCreateInput({
        scopeRevision: 1,
      }),
    ]) {
      await expect(
        handler.execute(new IngestApprovalCommand(bad)),
      ).rejects.toBeInstanceOf(NonRetryableError);
    }

    for (const badRev of [0, -1, 1.5]) {
      await expect(
        handler.execute(
          new IngestApprovalCommand(
            makeReassignInput({ scopeRevision: badRev }),
          ),
        ),
      ).rejects.toBeInstanceOf(NonRetryableError);
    }
  });

  it('ignores request when a pending request already exists for the same subject', async () => {
    requests.findPendingBySubject.mockResolvedValue({
      id: 'existing-req',
    } as ApprovalRequest);

    await handler.execute(new IngestApprovalCommand(makeCreateInput()));

    expect(requests.insert).not.toHaveBeenCalled();
    expect(authz.hasPermission).not.toHaveBeenCalled();
    expect(events.publishCreated).not.toHaveBeenCalled();
    expect(events.publishApproved).not.toHaveBeenCalled();
  });

  it('creates pending request for regular user and checks approvals:decide via RPC', async () => {
    await handler.execute(
      new IngestApprovalCommand(
        makeCreateInput({
          scope: { projectId: 'proj-1', label: 'Core' },
          scopeRevision: 1,
        }),
      ),
    );

    expect(scopes.lockAndFindByProjectId).toHaveBeenCalledWith('proj-1');
    expect(authz.hasPermission).toHaveBeenCalledWith(
      'u-member',
      'approvals:decide',
    );
    expect(requests.insert).toHaveBeenCalledWith(
      expect.objectContaining({
        id: 'req-1',
        status: 'pending',
        approvers: ['u-pm'],
        approversRevision: 1,
        requestedBy: { type: 'user', id: 'u-member' },
        sourceEventId: 'cmd-1',
        source: 'w-resource-management',
        version: 1,
      }),
    );
    expect(events.publishCreated).toHaveBeenCalledWith({
      requestId: 'req-1',
      subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      scope: { projectId: 'proj-1', label: 'Core' },
      requestedBy: { type: 'user', id: 'u-member' },
      approvers: ['u-pm'],
    });
    expect(events.publishApproved).not.toHaveBeenCalled();
  });

  it('checks approvals:decide via RPC when approvers is empty (stays pending if false, auto-approves if true)', async () => {
    await handler.execute(
      new IngestApprovalCommand(
        makeCreateInput({
          subject: { type: 'timesheet', id: 'ts-empty-1', label: 'Week 49' },
          approvers: [],
        }),
      ),
    );

    expect(authz.hasPermission).toHaveBeenCalledWith(
      'u-member',
      'approvals:decide',
    );
    expect(requests.insert).toHaveBeenLastCalledWith(
      expect.objectContaining({
        id: 'req-1',
        status: 'pending',
        approvers: [],
      }),
    );
    expect(events.publishCreated).toHaveBeenCalledTimes(1);
    expect(events.publishCreated).toHaveBeenLastCalledWith({
      requestId: 'req-1',
      subject: { type: 'timesheet', id: 'ts-empty-1', label: 'Week 49' },
      requestedBy: { type: 'user', id: 'u-member' },
      approvers: [],
    });
    expect(events.publishApproved).not.toHaveBeenCalled();

    authz.hasPermission.mockResolvedValueOnce(true);
    await handler.execute(
      new IngestApprovalCommand(
        makeCreateInput({
          actor: { type: 'user', id: 'u-senior' },
          subject: { type: 'timesheet', id: 'ts-empty-2', label: 'Week 50' },
          approvers: [],
        }),
      ),
    );

    expect(authz.hasPermission).toHaveBeenLastCalledWith(
      'u-senior',
      'approvals:decide',
    );
    expect(requests.insert).toHaveBeenLastCalledWith(
      expect.objectContaining({
        id: 'req-2',
        status: 'approved',
        approvers: [],
        decision: { by: 'u-senior', at: fixedNow, auto: true },
      }),
    );
    expect(events.publishCreated).toHaveBeenCalledTimes(1);
    expect(events.publishApproved).toHaveBeenCalledWith({
      requestId: 'req-2',
      subject: { type: 'timesheet', id: 'ts-empty-2', label: 'Week 50' },
      requestedBy: { type: 'user', id: 'u-senior' },
      decidedBy: 'u-senior',
      auto: true,
    });
  });

  it('does not touch scope repository for requests without scope', async () => {
    await handler.execute(
      new IngestApprovalCommand(
        makeCreateInput({
          subject: { type: 'expense', id: 'exp-1', label: 'No scope' },
        }),
      ),
    );

    expect(scopes.lockAndFindByProjectId).not.toHaveBeenCalled();
    expect(scopes.findByProjectId).not.toHaveBeenCalled();
    expect(scopes.upsert).not.toHaveBeenCalled();
    expect(requests.insert).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 'pending',
        approvers: ['u-pm'],
      }),
    );
    expect(events.publishCreated).toHaveBeenCalledWith({
      requestId: 'req-1',
      subject: { type: 'expense', id: 'exp-1', label: 'No scope' },
      requestedBy: { type: 'user', id: 'u-member' },
      approvers: ['u-pm'],
    });
    expect(events.publishCreated.mock.calls[0][0]).not.toHaveProperty('scope');
  });

  it('uses higher revision approval_scope_approvers when reassign arrived before lower-revision request', async () => {
    scopes.lockAndFindByProjectId.mockResolvedValue(
      ApprovalScopeApprovers.reconstitute({
        id: 'proj-1',
        approvers: ['u-pm-new'],
        revision: 3,
      }),
    );

    await handler.execute(
      new IngestApprovalCommand(
        makeCreateInput({
          scope: { projectId: 'proj-1', label: 'Core' },
          scopeRevision: 1,
          approvers: ['u-pm-old'],
        }),
      ),
    );

    expect(requests.insert).toHaveBeenCalledWith(
      expect.objectContaining({
        approvers: ['u-pm-new'],
        approversRevision: 3,
      }),
    );
    expect(events.publishCreated).toHaveBeenCalledWith({
      requestId: 'req-1',
      subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      scope: { projectId: 'proj-1', label: 'Core' },
      requestedBy: { type: 'user', id: 'u-member' },
      approvers: ['u-pm-new'],
    });
  });

  it('auto-approves without calling authz RPC when user actor is in effective approvers', async () => {
    await handler.execute(
      new IngestApprovalCommand(
        makeCreateInput({
          actor: { type: 'user', id: 'u-pm' },
          scope: { projectId: 'proj-1', label: 'Core' },
          scopeRevision: 1,
          approvers: ['u-pm'],
        }),
      ),
    );

    expect(authz.hasPermission).not.toHaveBeenCalled();
    expect(requests.insert).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 'approved',
        decision: { by: 'u-pm', at: fixedNow, auto: true },
      }),
    );
    expect(events.publishCreated).not.toHaveBeenCalled();
    expect(events.publishApproved).toHaveBeenCalledWith({
      requestId: 'req-1',
      subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      scope: { projectId: 'proj-1', label: 'Core' },
      requestedBy: { type: 'user', id: 'u-pm' },
      decidedBy: 'u-pm',
      auto: true,
    } satisfies ApprovalApprovedPayload);
  });

  it('auto-approves when authz RPC confirms user has approvals:decide', async () => {
    authz.hasPermission.mockResolvedValue(true);

    await handler.execute(
      new IngestApprovalCommand(
        makeCreateInput({
          actor: { type: 'user', id: 'u-senior' },
          subject: { type: 'timesheet', id: 'ts-2', label: 'Week 49' },
          approvers: ['u-pm'],
        }),
      ),
    );

    expect(authz.hasPermission).toHaveBeenCalledWith(
      'u-senior',
      'approvals:decide',
    );
    expect(requests.insert).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 'approved',
        decision: { by: 'u-senior', at: fixedNow, auto: true },
      }),
    );
    expect(events.publishCreated).not.toHaveBeenCalled();
    expect(events.publishApproved).toHaveBeenCalledWith({
      requestId: 'req-1',
      subject: { type: 'timesheet', id: 'ts-2', label: 'Week 49' },
      requestedBy: { type: 'user', id: 'u-senior' },
      decidedBy: 'u-senior',
      auto: true,
    });
  });

  it('rethrows transient authz RPC errors as retryable errors (not NonRetryableError)', async () => {
    authz.hasPermission.mockRejectedValue(new Error('RPC_TIMEOUT'));

    const err = await handler
      .execute(
        new IngestApprovalCommand(
          makeCreateInput({
            subject: { type: 'timesheet', id: 'ts-3', label: 'Week 49' },
          }),
        ),
      )
      .catch((e) => e);

    expect(err).toBeInstanceOf(Error);
    expect(err).not.toBeInstanceOf(NonRetryableError);
    expect(requests.insert).not.toHaveBeenCalled();
  });

  it('never auto-approves system actors and does not call authz RPC', async () => {
    await handler.execute(
      new IngestApprovalCommand(
        makeCreateInput({
          actor: { type: 'system', id: 'w-scheduler' },
          subject: { type: 'timesheet', id: 'ts-4', label: 'Week 49' },
          approvers: ['w-scheduler'],
        }),
      ),
    );

    expect(authz.hasPermission).not.toHaveBeenCalled();
    expect(requests.insert).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 'pending',
        requestedBy: { type: 'system', id: 'w-scheduler' },
      }),
    );
    expect(events.publishCreated).toHaveBeenCalledWith({
      requestId: 'req-1',
      subject: { type: 'timesheet', id: 'ts-4', label: 'Week 49' },
      requestedBy: { type: 'system', id: 'w-scheduler' },
      approvers: ['w-scheduler'],
    });
    expect(events.publishApproved).not.toHaveBeenCalled();
  });

  it('applies reassign when revision is strictly greater than stored scope record and updates pending requests', async () => {
    scopes.lockAndFindByProjectId.mockResolvedValue(
      ApprovalScopeApprovers.reconstitute({
        id: 'proj-1',
        approvers: ['u-old'],
        revision: 1,
      }),
    );

    await handler.execute(
      new IngestApprovalCommand(
        makeReassignInput({
          scopeRevision: 2,
          approvers: ['u-new'],
        }),
      ),
    );

    expect(scopes.upsert.mock.calls[0][0].snapshot()).toEqual({
      id: 'proj-1',
      approvers: ['u-new'],
      revision: 2,
    });
    expect(requests.reassignPendingByScope).toHaveBeenCalledWith({
      projectId: 'proj-1',
      approvers: ['u-new'],
      approversRevision: 2,
      updatedAt: fixedNow,
    });
    expect(events.publishCreated).not.toHaveBeenCalled();
  });

  it('ignores stale reassign with revision less than or equal to stored scope record', async () => {
    scopes.lockAndFindByProjectId.mockResolvedValue(
      ApprovalScopeApprovers.reconstitute({
        id: 'proj-1',
        approvers: ['u-new'],
        revision: 3,
      }),
    );

    for (const staleRev of [2, 3]) {
      await handler.execute(
        new IngestApprovalCommand(
          makeReassignInput({
            scopeRevision: staleRev,
            approvers: ['u-stale'],
          }),
        ),
      );
    }

    expect(scopes.upsert).not.toHaveBeenCalled();
    expect(requests.reassignPendingByScope).not.toHaveBeenCalled();
  });
});
