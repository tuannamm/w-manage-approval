import type { ConsumedEnvelope } from '@lib-infrastructure/events';
import { NonRetryableError } from '@lib-infrastructure/rabbitmq';
import type {
  ApprovalRequestRecord,
  ApprovalScopeApproversRecord,
} from '../../domain/models/approval-request';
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
} from './ingest-approval.command';

function makeEnvelope(
  overrides: Partial<ConsumedEnvelope<Record<string, unknown>>> = {},
): ConsumedEnvelope<Record<string, unknown>> {
  return {
    id: 'evt-1',
    type: 'timesheet',
    action: 'submitted',
    version: 1,
    source: 'w-resource-management',
    occurredAt: '2026-12-08T10:00:00.000Z',
    correlationId: 'corr-1',
    actor: { type: 'user', id: 'u-member' },
    data: { timesheetId: 'ts-1' },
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

  it('ignores events without an approval block', async () => {
    await handler.execute(new IngestApprovalCommand(makeEnvelope()));
    expect(requests.findPendingBySubject).not.toHaveBeenCalled();
    expect(requests.insert).not.toHaveBeenCalled();
    expect(scopes.upsert).not.toHaveBeenCalled();
  });

  it('throws NonRetryableError when approval block is malformed', async () => {
    const bad = makeEnvelope({
      approval: {
        intent: 'request',
        subject: { type: 'timesheet', id: '', label: 'Bad' },
        approvers: ['u-pm'],
      },
    });
    await expect(
      handler.execute(new IngestApprovalCommand(bad)),
    ).rejects.toBeInstanceOf(NonRetryableError);
    expect(requests.insert).not.toHaveBeenCalled();
  });

  it('throws NonRetryableError when occurredAt is not a valid date', async () => {
    const bad = makeEnvelope({
      occurredAt: 'not-a-date',
      approval: {
        intent: 'request',
        subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        approvers: ['u-pm'],
      },
    });
    await expect(
      handler.execute(new IngestApprovalCommand(bad)),
    ).rejects.toBeInstanceOf(NonRetryableError);
  });

  it('ignores request when a pending request already exists for the same subject', async () => {
    requests.findPendingBySubject.mockResolvedValue({
      _id: 'existing-req',
    } as ApprovalRequestRecord);

    await handler.execute(
      new IngestApprovalCommand(
        makeEnvelope({
          approval: {
            intent: 'request',
            subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
            approvers: ['u-pm'],
          },
        }),
      ),
    );

    expect(requests.insert).not.toHaveBeenCalled();
    expect(authz.hasPermission).not.toHaveBeenCalled();
    expect(events.publishApproved).not.toHaveBeenCalled();
  });

  it('creates pending request for regular user and checks approvals:decide via RPC', async () => {
    await handler.execute(
      new IngestApprovalCommand(
        makeEnvelope({
          approval: {
            intent: 'request',
            subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
            scope: { projectId: 'proj-1', label: 'Core' },
            approvers: ['u-pm'],
          },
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
        _id: 'req-1',
        status: 'pending',
        approvers: ['u-pm'],
        requestedBy: { type: 'user', id: 'u-member' },
        sourceEventId: 'evt-1',
        source: 'w-resource-management',
        version: 1,
      }),
    );
    expect(events.publishApproved).not.toHaveBeenCalled();
  });

  it('does not touch scope repository for requests without scope', async () => {
    await handler.execute(
      new IngestApprovalCommand(
        makeEnvelope({
          approval: {
            intent: 'request',
            subject: { type: 'expense', id: 'exp-1', label: 'No scope' },
            approvers: ['u-pm'],
          },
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
  });

  it('uses newer approval_scope_approvers when reassign arrived before older request', async () => {
    const newerAt = new Date('2026-12-08T10:15:00.000Z');
    scopes.lockAndFindByProjectId.mockResolvedValue({
      _id: 'proj-1',
      approvers: ['u-pm-new'],
      occurredAt: newerAt,
    } as ApprovalScopeApproversRecord);

    await handler.execute(
      new IngestApprovalCommand(
        makeEnvelope({
          occurredAt: '2026-12-08T10:00:00.000Z',
          approval: {
            intent: 'request',
            subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
            scope: { projectId: 'proj-1', label: 'Core' },
            approvers: ['u-pm-old'],
          },
        }),
      ),
    );

    expect(requests.insert).toHaveBeenCalledWith(
      expect.objectContaining({
        approvers: ['u-pm-new'],
        approversAt: newerAt,
      }),
    );
  });

  it('auto-approves without calling authz RPC when user actor is in effective approvers', async () => {
    await handler.execute(
      new IngestApprovalCommand(
        makeEnvelope({
          actor: { type: 'user', id: 'u-pm' },
          approval: {
            intent: 'request',
            subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
            scope: { projectId: 'proj-1', label: 'Core' },
            approvers: ['u-pm'],
          },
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
        makeEnvelope({
          actor: { type: 'user', id: 'u-senior' },
          approval: {
            intent: 'request',
            subject: { type: 'timesheet', id: 'ts-2', label: 'Week 49' },
            approvers: ['u-pm'],
          },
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
          makeEnvelope({
            approval: {
              intent: 'request',
              subject: { type: 'timesheet', id: 'ts-3', label: 'Week 49' },
              approvers: ['u-pm'],
            },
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
        makeEnvelope({
          actor: { type: 'system', id: 'w-scheduler' },
          approval: {
            intent: 'request',
            subject: { type: 'timesheet', id: 'ts-4', label: 'Week 49' },
            approvers: ['w-scheduler'],
          },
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
    expect(events.publishApproved).not.toHaveBeenCalled();
  });

  it('applies reassign when newer than stored scope record and updates pending requests', async () => {
    scopes.lockAndFindByProjectId.mockResolvedValue({
      _id: 'proj-1',
      approvers: ['u-old'],
      occurredAt: new Date('2026-12-08T09:00:00.000Z'),
    });

    await handler.execute(
      new IngestApprovalCommand(
        makeEnvelope({
          occurredAt: '2026-12-08T10:00:00.000Z',
          approval: {
            intent: 'reassign',
            scope: { projectId: 'proj-1', label: 'Core' },
            approvers: ['u-new'],
          },
        }),
      ),
    );

    expect(scopes.upsert).toHaveBeenCalledWith({
      _id: 'proj-1',
      approvers: ['u-new'],
      occurredAt: new Date('2026-12-08T10:00:00.000Z'),
    });
    expect(requests.reassignPendingByScope).toHaveBeenCalledWith({
      projectId: 'proj-1',
      approvers: ['u-new'],
      approversAt: new Date('2026-12-08T10:00:00.000Z'),
      updatedAt: fixedNow,
    });
  });

  it('ignores stale reassign older than or equal to stored scope record', async () => {
    scopes.lockAndFindByProjectId.mockResolvedValue({
      _id: 'proj-1',
      approvers: ['u-new'],
      occurredAt: new Date('2026-12-08T10:00:00.000Z'),
    });

    await handler.execute(
      new IngestApprovalCommand(
        makeEnvelope({
          occurredAt: '2026-12-08T09:30:00.000Z',
          approval: {
            intent: 'reassign',
            scope: { projectId: 'proj-1', label: 'Core' },
            approvers: ['u-stale'],
          },
        }),
      ),
    );

    expect(scopes.upsert).not.toHaveBeenCalled();
    expect(requests.reassignPendingByScope).not.toHaveBeenCalled();
  });
});
