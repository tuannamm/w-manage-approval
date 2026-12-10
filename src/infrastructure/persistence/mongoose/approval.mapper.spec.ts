import { ApprovalRequestMapper, ApprovalScopeMapper } from './approval.mapper';
import { getEntityDefinition } from '@lib-infrastructure/database';
import {
  ApprovalRequestPersistenceEntity,
  ApprovalScopePersistenceEntity,
} from './approval-request-persistence.entity';

describe('approval persistence mapping', () => {
  it('retains schema options and string identifiers with runtime collection registration', () => {
    for (const entity of [
      ApprovalRequestPersistenceEntity,
      ApprovalScopePersistenceEntity,
    ]) {
      const { schema, collection } = getEntityDefinition(
        entity,
        'configured_collection',
      );
      expect(collection).toBe('configured_collection');
      expect(schema.get('versionKey')).toBe(false);
      expect(schema.get('autoIndex')).toBe(false);
      expect(schema.get('bufferCommands')).toBe(true);
      expect(schema.path('_id').instance).toBe('String');
      expect(schema.path('approvers').instance).toBe('Array');
    }
  });

  it('round-trips historical string identifiers, missing revision, decision and timestamps without adding fields', () => {
    const now = new Date('2026-12-09T00:00:00.000Z');
    const stored: ApprovalRequestPersistenceEntity = {
      _id: 'existing-string-id',
      subject: { type: 'generic', id: 'subject', label: 'Subject' },
      requestedBy: { type: 'user', id: 'requester' },
      sourceEventId: 'event',
      source: 'producer',
      approvers: [],
      status: 'approved',
      decision: { by: 'reviewer', at: now, note: 'Historical', auto: false },
      createdAt: now,
      updatedAt: now,
      version: 2,
    };
    const request = ApprovalRequestMapper.toDomain(stored);
    expect(request.id).toBe(stored._id);
    expect(request).not.toHaveProperty('_id');
    expect(ApprovalRequestMapper.toPersistence(request)).toEqual(stored);
    expect(ApprovalRequestMapper.toPersistence(request)).not.toHaveProperty(
      'id',
    );
  });

  it('ignores lock-only scope documents and preserves valid scope data', () => {
    expect(
      ApprovalScopeMapper.toDomain({ _id: 'scope', lockSeq: 1 }),
    ).toBeNull();
    for (const revision of [0, -1, 1.5]) {
      expect(
        ApprovalScopeMapper.toDomain({
          _id: 'scope',
          approvers: ['reviewer'],
          revision,
        }),
      ).toBeNull();
    }
    const stored = { _id: 'scope', approvers: ['reviewer'], revision: 3 };
    const scope = ApprovalScopeMapper.toDomain({ ...stored, lockSeq: 8 });
    expect(ApprovalScopeMapper.toPersistence(scope!)).toEqual(stored);
  });
});
