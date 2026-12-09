import 'reflect-metadata';
import { RequestContext, findActivityBlockIssues } from '@lib-infrastructure/core';
import { routingKeyOf } from '@lib-infrastructure/events';
import type { EventBus } from '@nestjs/cqrs';
import { plainToInstance } from 'class-transformer';
import { validate } from 'class-validator';
import {
  ApprovalRequestApprovedData,
  ApprovalRequestApprovedEvent,
  ApprovalRequestCreatedData,
  ApprovalRequestCreatedEvent,
  ApprovalRequestRejectedData,
  ApprovalRequestRejectedEvent,
  OutboxApprovalEventPublisher,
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
    expect(routingKeyOf(ApprovalRequestCreatedEvent)).toBe(
      'approval_request.created',
    );
    expect(routingKeyOf(ApprovalRequestApprovedEvent)).toBe(
      'approval_request.approved',
    );
    expect(routingKeyOf(ApprovalRequestRejectedEvent)).toBe(
      'approval_request.rejected',
    );

    const created = RequestContext.run(
      {
        requestId: 'corr-created',
        causationId: 'cmd-cause',
        actor: { type: 'user', id: 'u-member' },
      },
      () =>
        new ApprovalRequestCreatedEvent({
          requestId: 'req-0',
          subject: { type: 'task', id: 'task-1', label: 'Fix race' },
          scope: { projectId: 'proj-1', label: 'Core' },
          requestedBy: { type: 'user', id: 'u-member' },
          approvers: ['u-pm'],
        }),
    );

    expect(created.type).toBe('approval_request');
    expect(created.action).toBe('created');
    expect(created.version).toBe(1);
    expect(created.source).toBe('w-manage-approval');
    expect(created.correlationId).toBe('corr-created');
    expect(created.causationId).toBe('cmd-cause');
    expect(created.actor).toEqual({ type: 'user', id: 'u-member' });
    expect(created.activity).toEqual({
      target: { type: 'task', id: 'task-1', label: 'Fix race' },
      scope: { projectId: 'proj-1', label: 'Core' },
    });
    expect(findActivityBlockIssues(created.activity)).toEqual([]);

    const createdNoScope = new ApprovalRequestCreatedEvent({
      requestId: 'req-0b',
      subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      requestedBy: { type: 'user', id: 'u-member' },
      approvers: [],
    });
    expect(createdNoScope.activity).toEqual({
      target: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
    });
    expect(findActivityBlockIssues(createdNoScope.activity)).toEqual([]);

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
      auto: false,
    });

    expect(rejectedNoScope.activity).toEqual({
      target: { type: 'expense', id: 'exp-1', label: 'Flight' },
    });
    expect(rejectedNoScope.data).toMatchObject({
      requestedBy: { type: 'user', id: 'u-member' },
      auto: false,
    });
  });

  it('validates ApprovalRequestCreatedData and confirms requestedBy + auto on approved/rejected DTOs', async () => {
    const validCreated = {
      requestId: 'req-1',
      subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      scope: { projectId: 'proj-1', label: 'Core' },
      requestedBy: { type: 'user', id: 'u-member' },
      approvers: ['u-pm'],
    };
    expect(
      await validate(plainToInstance(ApprovalRequestCreatedData, validCreated)),
    ).toHaveLength(0);
    expect(
      await validate(
        plainToInstance(ApprovalRequestCreatedData, {
          requestId: 'req-1',
          subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
          requestedBy: { type: 'system', id: 'w-scheduler' },
          approvers: [],
        }),
      ),
    ).toHaveLength(0);

    for (const badCreated of [
      { ...validCreated, requestId: '  ' },
      { ...validCreated, scope: null },
      { ...validCreated, approvers: ['u-pm', 'u-pm'] },
      { ...validCreated, approvers: ['  '] },
      {
        ...validCreated,
        approvers: Array.from({ length: 51 }, (_, i) => `u-${i}`),
      },
      { ...validCreated, requestedBy: { type: 'invalid', id: 'u-1' } },
    ]) {
      expect(
        (
          await validate(
            plainToInstance(ApprovalRequestCreatedData, badCreated),
          )
        ).length,
      ).toBeGreaterThan(0);
    }

    const validApproved = {
      requestId: 'req-1',
      subject: { type: 'task', id: 't-1', label: 'Task' },
      requestedBy: { type: 'user', id: 'u-member' },
      decidedBy: 'u-pm',
      auto: false,
    };
    expect(
      await validate(
        plainToInstance(ApprovalRequestApprovedData, validApproved),
      ),
    ).toHaveLength(0);
    expect(
      (
        await validate(
          plainToInstance(ApprovalRequestApprovedData, {
            ...validApproved,
            auto: undefined,
          }),
        )
      ).length,
    ).toBeGreaterThan(0);

    const validRejected = {
      requestId: 'req-2',
      subject: { type: 'task', id: 't-1', label: 'Task' },
      requestedBy: { type: 'user', id: 'u-member' },
      decidedBy: 'u-pm',
      note: 'Needs rework',
      auto: false,
    };
    expect(
      await validate(
        plainToInstance(ApprovalRequestRejectedData, validRejected),
      ),
    ).toHaveLength(0);
    expect(
      (
        await validate(
          plainToInstance(ApprovalRequestRejectedData, {
            ...validRejected,
            auto: undefined,
          }),
        )
      ).length,
    ).toBeGreaterThan(0);
  });

  it('publishes ApprovalRequestCreatedEvent, ApprovalRequestApprovedEvent, and ApprovalRequestRejectedEvent via EventBus', () => {
    const publish = jest.fn();
    const publisher = new OutboxApprovalEventPublisher({
      publish,
    } as unknown as EventBus);

    publisher.publishCreated({
      requestId: 'req-1',
      subject: { type: 'task', id: 't-1', label: 'Task' },
      requestedBy: { type: 'user', id: 'u-1' },
      approvers: ['u-pm'],
    });
    publisher.publishApproved({
      requestId: 'req-2',
      subject: { type: 'task', id: 't-2', label: 'Task 2' },
      requestedBy: { type: 'user', id: 'u-2' },
      decidedBy: 'u-pm',
      auto: false,
    });
    publisher.publishRejected({
      requestId: 'req-3',
      subject: { type: 'task', id: 't-3', label: 'Task 3' },
      requestedBy: { type: 'user', id: 'u-3' },
      decidedBy: 'u-pm',
      note: 'Fix',
      auto: false,
    });

    expect(publish).toHaveBeenCalledTimes(3);
    expect(publish.mock.calls[0][0]).toBeInstanceOf(
      ApprovalRequestCreatedEvent,
    );
    expect(publish.mock.calls[1][0]).toBeInstanceOf(
      ApprovalRequestApprovedEvent,
    );
    expect(publish.mock.calls[2][0]).toBeInstanceOf(
      ApprovalRequestRejectedEvent,
    );
  });
});
