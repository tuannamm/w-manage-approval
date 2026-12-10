import { defineListSpec } from '@lib-infrastructure/pagination';

export const approvalListSpec = defineListSpec({
  name: 'approvals',
  sortable: {
    createdAt: { field: 'createdAt', type: 'date' },
  },
  defaultSort: { by: 'createdAt', order: 'desc' },
  limit: { default: 20, max: 100 },
  filters: ['status', 'subjectType', 'projectId'],
  indexedShapes: [[], ['status'], ['projectId', 'status']],
});

export const pendingApprovalListSpec = defineListSpec({
  name: 'approvals-pending',
  sortable: {
    createdAt: { field: 'createdAt', type: 'date' },
  },
  defaultSort: { by: 'createdAt', order: 'desc' },
  limit: { default: 100, max: 500 },
  filters: ['subjectType'],
  indexedShapes: [[], ['subjectType']],
});
