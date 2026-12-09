export interface ApprovalCommandVector {
  command: 'create' | 'reassign';
  name: string;
  data: Record<string, unknown>;
  valid: boolean;
}

const subject = { type: 'task', id: 'business-task-key', label: 'Task' };
const scope = { projectId: 'business-project-key', label: 'Project' };
const create = {
  subject,
  scope,
  scopeRevision: 1,
  approvers: ['business-user-key'],
};
const reassign = { scope, scopeRevision: 1, approvers: ['business-user-key'] };

const commonCases: Array<{
  name: string;
  patch: Record<string, unknown>;
  valid: boolean;
}> = [
  { name: 'non-UUID IDs', patch: {}, valid: true },
  {
    name: 'missing scoped revision',
    patch: { scopeRevision: undefined },
    valid: false,
  },
  { name: 'null revision', patch: { scopeRevision: null }, valid: false },
  { name: 'zero revision', patch: { scopeRevision: 0 }, valid: false },
  { name: 'negative revision', patch: { scopeRevision: -1 }, valid: false },
  { name: 'non-integer revision', patch: { scopeRevision: 1.5 }, valid: false },
  { name: 'string revision', patch: { scopeRevision: '1' }, valid: false },
  { name: 'null scope', patch: { scope: null }, valid: false },
  { name: 'array scope', patch: { scope: [scope] }, valid: false },
  { name: 'string scope', patch: { scope: 'project' }, valid: false },
  {
    name: 'missing project ID',
    patch: { scope: { label: 'Project' } },
    valid: false,
  },
  {
    name: 'empty project ID',
    patch: { scope: { ...scope, projectId: '' } },
    valid: false,
  },
  {
    name: 'blank project ID',
    patch: { scope: { ...scope, projectId: ' ' } },
    valid: false,
  },
  {
    name: 'numeric project ID',
    patch: { scope: { ...scope, projectId: 123 } },
    valid: false,
  },
  {
    name: 'empty scope label',
    patch: { scope: { ...scope, label: '' } },
    valid: false,
  },
  {
    name: 'blank scope label',
    patch: { scope: { ...scope, label: ' ' } },
    valid: false,
  },
  {
    name: '200-character scope label',
    patch: { scope: { ...scope, label: 'x'.repeat(200) } },
    valid: true,
  },
  {
    name: '201-character scope label',
    patch: { scope: { ...scope, label: 'x'.repeat(201) } },
    valid: false,
  },
  { name: 'missing approvers', patch: { approvers: undefined }, valid: false },
  { name: 'null approvers', patch: { approvers: null }, valid: false },
  { name: 'string approvers', patch: { approvers: 'user' }, valid: false },
  { name: 'empty approvers', patch: { approvers: [] }, valid: true },
  { name: 'empty approver ID', patch: { approvers: [''] }, valid: false },
  { name: 'blank approver ID', patch: { approvers: [' '] }, valid: false },
  { name: 'numeric approver ID', patch: { approvers: [123] }, valid: false },
  {
    name: 'duplicate approvers',
    patch: { approvers: ['user', 'user'] },
    valid: false,
  },
  {
    name: '50 unique approvers',
    patch: { approvers: Array.from({ length: 50 }, (_, i) => `user-${i}`) },
    valid: true,
  },
  {
    name: '51 unique approvers',
    patch: { approvers: Array.from({ length: 51 }, (_, i) => `user-${i}`) },
    valid: false,
  },
];

export const approvalCommandVectors: ApprovalCommandVector[] = [
  {
    command: 'create',
    name: 'revision without scope',
    data: { subject, approvers: [], scopeRevision: 1 },
    valid: false,
  },
  {
    command: 'create',
    name: 'null revision without scope',
    data: { subject, approvers: [], scopeRevision: null },
    valid: false,
  },
  ...commonCases.flatMap(({ name, patch, valid }) => [
    { command: 'create' as const, name, data: { ...create, ...patch }, valid },
    {
      command: 'reassign' as const,
      name,
      data: { ...reassign, ...patch },
      valid,
    },
  ]),
  {
    command: 'create',
    name: 'missing scope',
    data: { subject, approvers: [] },
    valid: true,
  },
  {
    command: 'create',
    name: 'undefined scope',
    data: { ...create, scope: undefined, scopeRevision: undefined },
    valid: true,
  },
  {
    command: 'reassign',
    name: 'missing scope',
    data: { approvers: [] },
    valid: false,
  },
  {
    command: 'reassign',
    name: 'undefined scope',
    data: { ...reassign, scope: undefined },
    valid: false,
  },
  ...[
    { name: 'missing subject', value: undefined },
    { name: 'null subject', value: null },
    { name: 'array subject', value: [subject] },
    { name: 'string subject', value: 'task' },
    { name: 'empty subject type', value: { ...subject, type: '' } },
    { name: 'blank subject type', value: { ...subject, type: ' ' } },
    { name: 'missing subject ID', value: { type: 'task', label: 'Task' } },
    { name: 'empty subject ID', value: { ...subject, id: '' } },
    { name: 'blank subject ID', value: { ...subject, id: ' ' } },
    { name: 'numeric subject ID', value: { ...subject, id: 123 } },
    { name: 'empty subject label', value: { ...subject, label: '' } },
    { name: 'blank subject label', value: { ...subject, label: ' ' } },
    {
      name: '201-character subject label',
      value: { ...subject, label: 'x'.repeat(201) },
    },
  ].map(({ name, value }) => ({
    command: 'create' as const,
    name,
    data: { ...create, subject: value },
    valid: false,
  })),
  {
    command: 'create',
    name: '200-character subject label',
    data: { ...create, subject: { ...subject, label: 'x'.repeat(200) } },
    valid: true,
  },
];
