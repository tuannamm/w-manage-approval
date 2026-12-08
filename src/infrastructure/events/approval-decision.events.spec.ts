import 'reflect-metadata';
import { RequestContext } from '@lib-infrastructure/core';
import { routingKeyOf } from '@lib-infrastructure/events';
import {
  ApprovalRequestApprovedEvent,
  ApprovalRequestRejectedEvent,
} from './approval-decision.events';

describe('Approval decision integration events', () => {
  const prevService = process.env.SERVICE_NAME;

  beforeAll(() => {
    process.env.SERVICE_NAME = 'w-manage-approval';
  });

  afterAll(() => {
    if (prevService === undefined) delete process.env.SERVICE_NAME;
    else process.env.SERVICE_NAME = prevService;
  });

  it('declares expected routing keys and activity blocks', () => {
    expect(routingKeyOf(ApprovalRequestApprovedEvent)).toBe(
      'approval_request.approved',
    );
    expect(routingKeyOf(ApprovalRequestRejectedEvent)).toBe(
      'approval_request.rejected',
    );

    const approved = RequestContext.run(
      {
        requestId: 'corr-123',
        causationId: 'evt-cause',
        actor: { type: 'user', id: 'u-pm' },
      },
      () =>
        new ApprovalRequestApprovedEvent({
          requestId: 'req-1',
          subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
          scope: { projectId: 'proj-1', label: 'Core' },
          requestedBy: { type: 'user', id: 'u-member' },
          decidedBy: 'u-pm',
          note: 'Approved',
          auto: false,
        }),
    );

    expect(approved.correlationId).toBe('corr-123');
    expect(approved.causationId).toBe('evt-cause');
    expect(approved.actor).toEqual({ type: 'user', id: 'u-pm' });
    expect(approved.activity).toEqual({
      target: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      scope: { projectId: 'proj-1', label: 'Core' },
    });

    const rejectedNoScope = new ApprovalRequestRejectedEvent({
      requestId: 'req-2',
      subject: { type: 'expense', id: 'exp-1', label: 'Flight' },
      requestedBy: { type: 'user', id: 'u-member' },
      decidedBy: 'u-pm',
      note: 'Missing receipt',
    });

    expect(rejectedNoScope.activity).toEqual({
      target: { type: 'expense', id: 'exp-1', label: 'Flight' },
    });
  });
});
