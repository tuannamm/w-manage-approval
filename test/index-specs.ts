import type { TestIndexSpec } from '@lib-infrastructure/jest-preset/test-infra';

/**
 * Indexes this service's suites rely on (unique, query-plan). The service creates none at runtime;
 * production gets them from w-index-generator, so tests create them in their own setup.
 */
export const MANAGE_APPROVAL_TEST_INDEXES: readonly TestIndexSpec[] = [
  {
    collection: 'approval_requests',
    keys: {
      createdAt: -1,
      _id: -1
    },
    options: {
      name: 'approval_created_at_desc'
    }
  },
  {
    collection: 'approval_requests',
    keys: {
      status: 1,
      createdAt: -1,
      _id: -1
    },
    options: {
      name: 'approval_status_created_at_desc'
    }
  },
  {
    collection: 'approval_requests',
    keys: {
      status: 1,
      'subject.type': 1,
      createdAt: -1,
      _id: -1
    },
    options: {
      name: 'approval_status_subject_type_created_at_desc'
    }
  },
  {
    collection: 'approval_requests',
    keys: {
      approvers: 1,
      status: 1,
      createdAt: -1,
      _id: -1
    },
    options: {
      name: 'approval_approvers_status_created_at_desc'
    }
  },
  {
    collection: 'approval_requests',
    keys: {
      'requestedBy.id': 1,
      createdAt: -1,
      _id: -1
    },
    options: {
      name: 'approval_requested_by_created_at_desc'
    }
  },
  {
    collection: 'approval_requests',
    keys: {
      'scope.projectId': 1,
      status: 1,
      createdAt: -1,
      _id: -1
    },
    options: {
      name: 'approval_scope_project_status_created_at_desc'
    }
  },
  {
    collection: 'approval_requests',
    keys: {
      'subject.type': 1,
      'subject.id': 1,
      status: 1
    },
    options: {
      name: 'approval_subject_status'
    }
  },
  {
    collection: 'approval_requests',
    keys: {
      'subject.type': 1,
      'subject.id': 1
    },
    options: {
      name: 'approval_subject_pending_unique',
      unique: true,
      partialFilterExpression: {
        status: 'pending'
      }
    }
  }
];
