import { approvalCommandVectors } from '../../../test/helpers/approval-command-vectors';
import 'reflect-metadata';
import { CommandBus } from '@nestjs/cqrs';
import type { ConsumedCommandEnvelope } from '@lib-infrastructure/events';
import {
  COMMAND_EXTRA,
  CONSUMED_COMMAND_EXTRA,
  NonRetryableError,
} from '@lib-infrastructure/rabbitmq';
import { plainToInstance, type ClassConstructor } from 'class-transformer';
import { validateSync } from 'class-validator';
import { IngestApprovalCommand } from '../../application/commands/ingest-approval.command';
import {
  ApprovalCommandsController,
  CREATE_APPROVAL_REQUEST_COMMAND,
  REASSIGN_APPROVERS_COMMAND,
} from './approval-commands.controller';
import {
  CreateApprovalRequestData,
  ReassignApproversData,
} from './dto/approval-commands.dto';

function validateConsumerDto<T extends object>(
  dtoClass: ClassConstructor<T>,
  payload: unknown,
): T {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    throw new NonRetryableError('invalid-data');
  }
  const instance = plainToInstance(dtoClass, payload);
  const errors = validateSync(instance as object, {
    whitelist: true,
    forbidNonWhitelisted: false,
    forbidUnknownValues: true,
  });
  if (errors.length > 0) {
    throw new NonRetryableError('invalid-data');
  }
  return instance;
}

describe('ApprovalCommandsController & command DTOs', () => {
  describe('CreateApprovalRequestData', () => {
    it('accepts full payload, optional scope, undefined scope, empty approvers, and 50 unique approvers while stripping unknown fields', () => {
      const full = validateConsumerDto(CreateApprovalRequestData, {
        subject: {
          type: 'timesheet',
          id: 'ts-1',
          label: 'Week 49',
          extraNested: 'ignored',
        },
        scope: {
          projectId: 'proj-1',
          label: 'Core',
          extraScope: 123,
        },
        scopeRevision: 1,
        approvers: ['u-pm'],
        extraRoot: true,
      });
      expect(full).toBeInstanceOf(CreateApprovalRequestData);
      expect(full.scopeRevision).toBe(1);
      expect(Object.hasOwn(full, 'extraRoot')).toBe(false);
      expect(Object.hasOwn(full.subject, 'extraNested')).toBe(false);
      expect(Object.hasOwn(full.scope!, 'extraScope')).toBe(false);

      const noScope = validateConsumerDto(CreateApprovalRequestData, {
        subject: { type: 'task', id: 't-1', label: 'A'.repeat(200) },
        approvers: [],
      });
      expect(noScope.scope).toBeUndefined();
      expect(noScope.approvers).toEqual([]);

      const undefinedScope = validateConsumerDto(CreateApprovalRequestData, {
        subject: { type: 'task', id: 't-2', label: 'Valid' },
        scope: undefined,
        approvers: Array.from({ length: 50 }, (_, i) => `u-${i}`),
      });
      expect(undefinedScope.scope).toBeUndefined();
      expect(undefinedScope.approvers).toHaveLength(50);
    });

    it('rejects malformed subject, scope, scopeRevision, or approvers', () => {
      const validSubject = { type: 'timesheet', id: 'ts-1', label: 'Week 49' };
      const validScope = { projectId: 'p-1', label: 'Core' };
      const invalidPayloads: unknown[] = [
        null,
        [],
        'str',
        { approvers: ['u-pm'] },
        { subject: null, approvers: ['u-pm'] },
        { subject: [], approvers: ['u-pm'] },
        { subject: [validSubject], approvers: ['u-pm'] },
        { subject: 'timesheet', approvers: ['u-pm'] },
        { subject: { type: '  ', id: 'ts-1', label: 'W' }, approvers: [] },
        { subject: { type: 't', id: '', label: 'W' }, approvers: [] },
        { subject: { type: 't', id: '1', label: '   ' }, approvers: [] },
        {
          subject: { type: 't', id: '1', label: 'a'.repeat(201) },
          approvers: [],
        },
        { subject: validSubject, scope: null, approvers: [] },
        { subject: validSubject, scope: null, scopeRevision: 1, approvers: [] },
        { subject: validSubject, scope: [], approvers: [] },
        {
          subject: validSubject,
          scope: [validScope],
          scopeRevision: 1,
          approvers: [],
        },
        {
          subject: validSubject,
          scope: { projectId: '  ', label: 'Core' },
          scopeRevision: 1,
          approvers: [],
        },
        {
          subject: validSubject,
          scope: { projectId: 'p-1', label: 'b'.repeat(201) },
          scopeRevision: 1,
          approvers: [],
        },
        { subject: validSubject, scope: validScope, approvers: [] },
        {
          subject: validSubject,
          scope: validScope,
          scopeRevision: undefined,
          approvers: [],
        },
        {
          subject: validSubject,
          scope: validScope,
          scopeRevision: null,
          approvers: [],
        },
        {
          subject: validSubject,
          scope: validScope,
          scopeRevision: 0,
          approvers: [],
        },
        {
          subject: validSubject,
          scope: validScope,
          scopeRevision: -1,
          approvers: [],
        },
        {
          subject: validSubject,
          scope: validScope,
          scopeRevision: 1.5,
          approvers: [],
        },
        {
          subject: validSubject,
          scope: validScope,
          scopeRevision: '1',
          approvers: [],
        },
        { subject: validSubject, scopeRevision: 1, approvers: [] },
        {
          subject: validSubject,
          scope: undefined,
          scopeRevision: 1,
          approvers: [],
        },
        { subject: validSubject, scopeRevision: 0, approvers: [] },
        { subject: validSubject, scopeRevision: null, approvers: [] },
        { subject: validSubject },
        { subject: validSubject, approvers: 'u-pm' },
        { subject: validSubject, approvers: ['u-1', 'u-1'] },
        { subject: validSubject, approvers: ['   '] },
        { subject: validSubject, approvers: [123] },
        {
          subject: validSubject,
          approvers: Array.from({ length: 51 }, (_, i) => `u-${i}`),
        },
      ];

      for (const bad of invalidPayloads) {
        expect(() =>
          validateConsumerDto(CreateApprovalRequestData, bad),
        ).toThrow(NonRetryableError);
      }
    });
  });

  describe('ReassignApproversData', () => {
    it('accepts valid scope, scopeRevision >= 1, and up to 50 unique approvers (including empty)', () => {
      const valid = validateConsumerDto(ReassignApproversData, {
        scope: { projectId: 'proj-1', label: 'Core', extra: 1 },
        scopeRevision: 2,
        approvers: ['u-pm-1', 'u-pm-2'],
        extra: 2,
      });
      expect(valid).toBeInstanceOf(ReassignApproversData);
      expect(valid.scopeRevision).toBe(2);
      expect(Object.hasOwn(valid, 'extra')).toBe(false);
      expect(Object.hasOwn(valid.scope, 'extra')).toBe(false);

      const empty = validateConsumerDto(ReassignApproversData, {
        scope: { projectId: 'proj-1', label: 'A'.repeat(200) },
        scopeRevision: 1,
        approvers: [],
      });
      expect(empty.approvers).toEqual([]);
    });

    it('rejects missing/malformed scope, invalid scopeRevision, or invalid approvers', () => {
      const validScope = { projectId: 'proj-1', label: 'Core' };
      const invalidPayloads: unknown[] = [
        { scopeRevision: 1, approvers: ['u-pm'] },
        { scope: null, scopeRevision: 1, approvers: ['u-pm'] },
        { scope: [], scopeRevision: 1, approvers: ['u-pm'] },
        { scope: [validScope], scopeRevision: 1, approvers: ['u-pm'] },
        {
          scope: { projectId: '', label: 'Core' },
          scopeRevision: 1,
          approvers: [],
        },
        {
          scope: { projectId: 'p-1', label: 'x'.repeat(201) },
          scopeRevision: 1,
          approvers: [],
        },
        { scope: validScope, approvers: [] },
        { scope: validScope, scopeRevision: undefined, approvers: [] },
        { scope: validScope, scopeRevision: null, approvers: [] },
        { scope: validScope, scopeRevision: 0, approvers: [] },
        { scope: validScope, scopeRevision: -1, approvers: [] },
        { scope: validScope, scopeRevision: 1.5, approvers: [] },
        { scope: validScope, scopeRevision: '1', approvers: [] },
        { scope: validScope, scopeRevision: 1 },
        { scope: validScope, scopeRevision: 1, approvers: ['u-1', 'u-1'] },
        { scope: validScope, scopeRevision: 1, approvers: [''] },
        {
          scope: validScope,
          scopeRevision: 1,
          approvers: Array.from({ length: 51 }, (_, i) => `u-${i}`),
        },
      ];

      for (const bad of invalidPayloads) {
        expect(() => validateConsumerDto(ReassignApproversData, bad)).toThrow(
          NonRetryableError,
        );
      }
    });
  });

  describe('ApprovalCommandsController', () => {
    it('declares @ConsumedCommand v1 metadata for both commands and forwards mapped inputs to CommandBus', async () => {
      const proto = ApprovalCommandsController.prototype;
      const getConsumedMeta = (fn: object) => {
        const key = Reflect.getMetadataKeys(fn).find(
          (k) =>
            typeof k === 'symbol' && k.description === 'lib:consumed-command',
        );
        return key ? Reflect.getMetadata(key, fn) : undefined;
      };

      expect(
        Reflect.getMetadata('microservices:pattern', proto.createRequest),
      ).toEqual([CREATE_APPROVAL_REQUEST_COMMAND]);
      expect(
        Reflect.getMetadata(
          'microservices:pattern_extras',
          proto.createRequest,
        ),
      ).toMatchObject({
        [COMMAND_EXTRA]: true,
        [CONSUMED_COMMAND_EXTRA]: true,
      });
      expect(getConsumedMeta(proto.createRequest)).toEqual({
        pattern: CREATE_APPROVAL_REQUEST_COMMAND,
        version: 1,
        data: CreateApprovalRequestData,
        command: true,
      });

      expect(
        Reflect.getMetadata('microservices:pattern', proto.reassignApprovers),
      ).toEqual([REASSIGN_APPROVERS_COMMAND]);
      expect(
        Reflect.getMetadata(
          'microservices:pattern_extras',
          proto.reassignApprovers,
        ),
      ).toMatchObject({
        [COMMAND_EXTRA]: true,
        [CONSUMED_COMMAND_EXTRA]: true,
      });
      expect(getConsumedMeta(proto.reassignApprovers)).toEqual({
        pattern: REASSIGN_APPROVERS_COMMAND,
        version: 1,
        data: ReassignApproversData,
        command: true,
      });

      const execute = jest.fn().mockResolvedValue(undefined);
      const controller = new ApprovalCommandsController({
        execute,
      } as unknown as CommandBus);

      const createEnvelope: ConsumedCommandEnvelope<CreateApprovalRequestData> =
        {
          id: '11111111-1111-4111-8111-111111111111',
          pattern: 'approval.create_request',
          version: 1,
          source: 'w-resource-management',
          target: 'w-manage-approval',
          occurredAt: '2026-12-09T10:00:00.000Z',
          correlationId: 'corr-1',
          actor: { type: 'user', id: 'u-requester' },
          data: validateConsumerDto(CreateApprovalRequestData, {
            subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
            scope: { projectId: 'proj-1', label: 'Core' },
            scopeRevision: 1,
            approvers: ['u-pm'],
          }),
        };

      await controller.createRequest(createEnvelope);
      expect(execute).toHaveBeenCalledWith(
        new IngestApprovalCommand({
          kind: 'create_request',
          sourceEventId: '11111111-1111-4111-8111-111111111111',
          source: 'w-resource-management',
          actor: { type: 'user', id: 'u-requester' },
          subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
          scope: { projectId: 'proj-1', label: 'Core' },
          scopeRevision: 1,
          approvers: ['u-pm'],
        }),
      );

      const reassignEnvelope: ConsumedCommandEnvelope<ReassignApproversData> = {
        id: '22222222-2222-4222-8222-222222222222',
        pattern: 'approval.reassign_approvers',
        version: 1,
        source: 'w-resource-management',
        target: 'w-manage-approval',
        occurredAt: '2026-12-09T11:00:00.000Z',
        correlationId: 'corr-2',
        actor: { type: 'user', id: 'u-admin' },
        data: validateConsumerDto(ReassignApproversData, {
          scope: { projectId: 'proj-1', label: 'Core' },
          scopeRevision: 2,
          approvers: ['u-pm-2'],
        }),
      };

      await controller.reassignApprovers(reassignEnvelope);
      expect(execute).toHaveBeenLastCalledWith(
        new IngestApprovalCommand({
          kind: 'reassign_approvers',
          scope: { projectId: 'proj-1', label: 'Core' },
          scopeRevision: 2,
          approvers: ['u-pm-2'],
        }),
      );
    });
  });
});

describe('approval command contract vectors', () => {
  it.each(approvalCommandVectors)(
    '$command: $name',
    ({ command, data, valid }) => {
      const dto: ClassConstructor<object> =
        command === 'create'
          ? CreateApprovalRequestData
          : ReassignApproversData;
      const errors = validateSync(plainToInstance(dto, data), {
        whitelist: true,
        forbidNonWhitelisted: false,
        forbidUnknownValues: true,
      });
      expect(errors.length === 0).toBe(valid);
    },
  );
});
