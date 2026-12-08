import 'reflect-metadata';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import {
  createServer as createHttpServer,
  type Server as HttpServer,
} from 'node:http';
import { createServer as createNetServer } from 'node:net';
import { Controller, Module, type INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule, EventBus } from '@nestjs/cqrs';
import {
  ClientProxyFactory,
  MessagePattern,
  Payload,
  Transport,
  type ClientProxy,
  type MicroserviceOptions,
} from '@nestjs/microservices';
import * as amqp from 'amqplib';
import {
  IsArray,
  IsNotEmpty,
  IsOptional,
  IsString,
} from 'class-validator';
import type { Collection, Connection } from 'mongoose';
import { firstValueFrom } from 'rxjs';
import { RequestContext } from '@lib-infrastructure/core';
import {
  DatabaseModule,
  UnitOfWork,
  getDatabaseConnectionToken,
} from '@lib-infrastructure/database';
import {
  startMongoReplicaSet,
  withDatabaseName,
  type MongoReplicaSetHandle,
} from '@lib-infrastructure/database/testing';
import {
  BaseEvent,
  EventPublishModule,
  INBOX_COLLECTION,
  IntegrationEvent,
  OUTBOX_COLLECTION,
  resetDecoratedIntegrationEvents,
  type EventEnvelope,
} from '@lib-infrastructure/events';
import type { Page } from '@lib-infrastructure/pagination';
import {
  RabbitMQModule,
  RabbitMQService,
  startRabbitMQ,
  type RmqEvent,
} from '@lib-infrastructure/rabbitmq';
import { AppModule } from '../src/app.module';
import {
  APPROVAL_DECIDE_PERMISSION,
  APPROVAL_READ_ALL_PERMISSION,
  type ApprovalRequestView,
} from '../src/domain/models/approval-request';
import {
  IngestApprovalCommand,
  IngestApprovalHandler,
} from '../src/application/commands/ingest-approval.command';
import type {
  ApprovalEventPublisherPort,
  ApprovalRequestRepositoryPort,
  ApprovalScopeRepositoryPort,
} from '../src/application/ports/approval.ports';
import {
  APPROVAL_REQUEST_REPOSITORY,
  APPROVAL_SCOPE_REPOSITORY,
} from '../src/bootstrap/tokens';

const docker = (...args: string[]) =>
  execFileSync('docker', args, {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
    timeout: 60_000,
  }).trim();

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function freePort(): Promise<number> {
  const server = createNetServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as { port: number };
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

async function until<T>(
  fn: () =>
    | Promise<T | false | null | undefined>
    | T
    | false
    | null
    | undefined,
  timeoutMs = 15_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await fn();
    if (result) return result;
    await delay(30);
  }
  throw new Error('Condition not reached before deadline');
}

function gatewayPayload(
  userId: string,
  permissions: string[],
  fields: Record<string, unknown> = {},
  requestId = `req-${randomUUID()}`,
): Record<string, unknown> {
  return {
    ...fields,
    requestId,
    user: {
      sub: userId,
      iss: 'http://localhost:8081/realms/pm',
      permissions,
    },
  };
}

describe('w-manage-approval integration (real Mongo rs0 + RabbitMQ)', () => {
  const savedEnv = { ...process.env };
  const suffix = randomUUID().slice(0, 8);
  const prefix = process.env.TEST_CONTAINER_PREFIX?.trim() || 'ap3';
  const tag = `${prefix}-${suffix}`;
  const exchange = `pm.events.${tag}`;
  const queue = `w-manage-approval.${tag}`;
  const dlx = `${queue}.dlx`;
  const dlq = `${queue}.dlq`;
  const observerQueue = `approval-observer.${tag}`;
  const approvalCollection = `approval_requests_${tag}`;
  const scopeCollection = `approval_scope_approvers_${tag}`;

  const allowedDecideUsers = new Set<string>();
  let authzTransientFailures = 0;
  let authzCalls = 0;

  let mongoHandle: MongoReplicaSetHandle | undefined;
  let rabbitContainer: string | undefined;
  let amqpConn: amqp.ChannelModel | undefined;
  let amqpChannel: amqp.Channel | undefined;
  let registryServer: HttpServer | undefined;
  let authzApp: INestApplication | undefined;
  let approvalApp: INestApplication | undefined;
  let publisherApp: INestApplication | undefined;
  let rpcClient: ClientProxy | undefined;

  let approvalRabbit: RabbitMQService;
  let pubUow: UnitOfWork;
  let pubEventBus: EventBus;
  let approvalConn: Connection;
  let approvals: Collection;
  let scopes: Collection;
  let inbox: Collection;
  let outbox: Collection;

  let SampleRequestEventCtor: new (data: {
    subjectType: string;
    subjectId: string;
    subjectLabel: string;
    projectId?: string;
    projectLabel?: string;
    approvers: string[];
  }) => BaseEvent<any>;

  let SampleReassignEventCtor: new (data: {
    projectId: string;
    projectLabel: string;
    approvers: string[];
  }) => BaseEvent<any>;

  let SamplePlainEventCtor: new (data: { note: string }) => BaseEvent<any>;

  const rpc = <T>(pattern: string, payload: Record<string, unknown>) =>
    firstValueFrom(rpcClient!.send<T>(pattern, payload));

  const drainQueue = async (q: string): Promise<EventEnvelope[]> => {
    const items: EventEnvelope[] = [];
    while (true) {
      const msg = await amqpChannel!.get(q, { noAck: true });
      if (!msg) break;
      items.push(JSON.parse(msg.content.toString('utf8')) as EventEnvelope);
    }
    return items;
  };

  const nextObservedEvent = async (timeoutMs = 10_000): Promise<EventEnvelope> =>
    until(async () => {
      const msg = await amqpChannel!.get(observerQueue, { noAck: true });
      if (!msg) return null;
      const parsed = JSON.parse(msg.content.toString('utf8')) as {
        pattern?: string;
        data?: EventEnvelope;
      } & EventEnvelope;
      return (parsed.pattern && parsed.data ? parsed.data : parsed) as EventEnvelope;
    }, timeoutMs);

  beforeAll(async () => {
    mongoHandle = await startMongoReplicaSet({ label: tag });
    try {
      docker('rename', mongoHandle.containerId, `${tag}-mongo`);
    } catch {
      // Keep original name if rename is not supported.
    }
    const mongoUri = withDatabaseName(
      mongoHandle.uri,
      'approval_integration',
    );

    rabbitContainer = docker(
      'run',
      '--detach',
      '--rm',
      '--name',
      `${tag}-rmq`,
      '--label',
      `ao.session=${tag}`,
      '--publish',
      '127.0.0.1::5672',
      'rabbitmq:3.13-management',
    );
    const rabbitPort = docker('port', rabbitContainer, '5672/tcp')
      .split(':')
      .at(-1);
    const rabbitUri = `amqp://127.0.0.1:${rabbitPort}`;

    const deadline = Date.now() + 90_000;
    while (true) {
      try {
        const conn = await amqp.connect(rabbitUri, { timeout: 2000 });
        await conn.close();
        break;
      } catch (error) {
        if (Date.now() >= deadline) {
          throw new Error(`RabbitMQ did not become ready: ${error}`);
        }
        await delay(500);
      }
    }

    amqpConn = await amqp.connect(rabbitUri);
    amqpConn.on('error', () => undefined);
    amqpChannel = await amqpConn.createChannel();
    amqpChannel.on('error', () => undefined);

    // Stub w-authorization TCP server + HTTP service-discovery snapshot server
    @Controller()
    class StubAuthzController {
      @MessagePattern('authorization.users.hasPermission')
      hasPermission(
        @Payload() input: { userId: string; permission: string },
      ): { allowed: boolean } {
        authzCalls++;
        if (authzTransientFailures > 0) {
          authzTransientFailures--;
          throw new Error('temporary authz outage');
        }
        return {
          allowed:
            input.permission === APPROVAL_DECIDE_PERMISSION &&
            allowedDecideUsers.has(input.userId),
        };
      }
    }

    @Module({ controllers: [StubAuthzController] })
    class StubAuthzModule {}

    authzApp = await NestFactory.create(StubAuthzModule, {
      logger: false,
      abortOnError: false,
    });
    const authzTcp = authzApp.connectMicroservice<MicroserviceOptions>({
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port: 0 },
    });
    await authzApp.init();
    await authzApp.startAllMicroservices();
    const authzPort = (authzTcp.unwrap() as any).address().port as number;

    const registeredServices: Array<{ service: string; patterns: string[] }> =
      [];
    const registryPort = await freePort();
    registryServer = createHttpServer((req, res) => {
      if (req.method === 'GET' && req.url === '/v1/snapshot') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(
          JSON.stringify({
            instances: [
              {
                id: 'authz-stub-1',
                service: 'w-authorization',
                host: '127.0.0.1',
                port: authzPort,
                patterns: ['authorization.users.hasPermission'],
              },
            ],
          }),
        );
        return;
      }
      if (req.method === 'PUT' && req.url?.startsWith('/v1/instances/')) {
        let body = '';
        req.on('data', (chunk) => {
          body += String(chunk);
        });
        req.on('end', () => {
          try {
            const parsed = JSON.parse(body) as {
              service?: string;
              patterns?: string[];
            };
            if (parsed.service && Array.isArray(parsed.patterns)) {
              registeredServices.push({
                service: parsed.service,
                patterns: parsed.patterns,
              });
            }
          } catch {
            // ignore
          }
          res.writeHead(200, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ heartbeatIntervalMs: 30_000 }));
        });
        return;
      }
      if (req.method === 'DELETE' && req.url?.startsWith('/v1/instances/')) {
        res.writeHead(204);
        res.end();
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise<void>((resolve) =>
      registryServer!.listen(registryPort, '127.0.0.1', resolve),
    );
    const registryUrl = `http://127.0.0.1:${registryPort}`;

    // 1. Boot w-manage-approval FIRST while only its @IntegrationEvent classes are decorated.
    const approvalPort = await freePort();
    process.env.SERVICE_NAME = 'w-manage-approval';
    process.env.PORT = String(approvalPort);
    process.env.SERVICE_ADVERTISE_HOST = '127.0.0.1';
    process.env.MONGODB_URI = mongoUri;
    process.env.RABBITMQ_URI = rabbitUri;
    process.env.RABBITMQ_QUEUE = queue;
    process.env.RABBITMQ_EXCHANGE = exchange;
    process.env.RABBITMQ_DLX = dlx;
    process.env.RABBITMQ_DLQ = dlq;
    process.env.RABBITMQ_RETRY_DELAYS_MS = '200,400';
    process.env.APPROVAL_COLLECTION = approvalCollection;
    process.env.APPROVAL_SCOPE_COLLECTION = scopeCollection;
    process.env.REGISTRY_URL = registryUrl;
    process.env.HEALTH_PORT = String(await freePort());

    approvalApp = await NestFactory.create(
      AppModule.forRoot({ relay: { intervalMs: 40, batchSize: 10 } }),
      { logger: false, abortOnError: false },
    );
    approvalApp.connectMicroservice<MicroserviceOptions>({
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port: approvalPort },
    });
    await approvalApp.init();
    await startRabbitMQ(approvalApp);
    await approvalApp.startAllMicroservices();

    await until(() =>
      registeredServices.find((s) => s.service === 'w-manage-approval'),
    );
    const reg = registeredServices.find(
      (s) => s.service === 'w-manage-approval',
    )!;
    expect(reg.patterns).toEqual(
      expect.arrayContaining([
        'approval.inbox.list',
        'approval.mine.list',
        'approval.list',
        'approval.get',
        'approval.approve',
        'approval.reject',
      ]),
    );

    rpcClient = ClientProxyFactory.create({
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port: approvalPort },
    });

    approvalRabbit = approvalApp.get(RabbitMQService);
    approvalConn = approvalApp.get<Connection>(getDatabaseConnectionToken());
    approvals = approvalConn.db!.collection(approvalCollection);
    scopes = approvalConn.db!.collection(scopeCollection);
    inbox = approvalConn.db!.collection(INBOX_COLLECTION);
    outbox = approvalConn.db!.collection(OUTBOX_COLLECTION);

    // Bind observer queue for approval_request.approved & approval_request.rejected
    await amqpChannel.assertExchange(exchange, 'topic', { durable: true });
    await amqpChannel.assertQueue(observerQueue, { durable: true });
    await amqpChannel.bindQueue(
      observerQueue,
      exchange,
      'approval_request.approved',
    );
    await amqpChannel.bindQueue(
      observerQueue,
      exchange,
      'approval_request.rejected',
    );

    // 2. Boot a separate test publisher app with its own @IntegrationEvent outbox.
    resetDecoratedIntegrationEvents();

    class SampleRequestData {
      @IsString() @IsNotEmpty() subjectType!: string;
      @IsString() @IsNotEmpty() subjectId!: string;
      @IsString() @IsNotEmpty() subjectLabel!: string;
      @IsOptional() @IsString() @IsNotEmpty() projectId?: string;
      @IsOptional() @IsString() @IsNotEmpty() projectLabel?: string;
      @IsArray() @IsString({ each: true }) approvers!: string[];
    }

    @IntegrationEvent({
      type: 'timesheet',
      action: 'submitted',
      version: 1,
      data: SampleRequestData,
      approval: (d) => ({
        intent: 'request',
        subject: {
          type: d.subjectType,
          id: d.subjectId,
          label: d.subjectLabel,
        },
        ...(d.projectId && d.projectLabel
          ? { scope: { projectId: d.projectId, label: d.projectLabel } }
          : {}),
        approvers: d.approvers,
      }),
    })
    class SampleRequestEvent extends BaseEvent<SampleRequestData> {}

    class SampleReassignData {
      @IsString() @IsNotEmpty() projectId!: string;
      @IsString() @IsNotEmpty() projectLabel!: string;
      @IsArray() @IsString({ each: true }) approvers!: string[];
    }

    @IntegrationEvent({
      type: 'project',
      action: 'manager_changed',
      version: 1,
      data: SampleReassignData,
      approval: (d) => ({
        intent: 'reassign',
        scope: { projectId: d.projectId, label: d.projectLabel },
        approvers: d.approvers,
      }),
    })
    class SampleReassignEvent extends BaseEvent<SampleReassignData> {}

    class SamplePlainData {
      @IsString() @IsNotEmpty() note!: string;
    }

    @IntegrationEvent({
      type: 'task',
      action: 'noted',
      version: 1,
      data: SamplePlainData,
    })
    class SamplePlainEvent extends BaseEvent<SamplePlainData> {}

    SampleRequestEventCtor = SampleRequestEvent;
    SampleReassignEventCtor = SampleReassignEvent;
    SamplePlainEventCtor = SamplePlainEvent;

    process.env.SERVICE_NAME = 'w-test-publisher';

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: mongoUri }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: `w-test-publisher.${tag}`,
          exchange,
          retryDelaysMs: [],
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: { intervalMs: 40, batchSize: 10 },
        }),
        EventPublishModule.forFeature([
          SampleRequestEvent,
          SampleReassignEvent,
          SamplePlainEvent,
        ]),
      ],
    })
    class PublisherApp {}

    publisherApp = await NestFactory.create(PublisherApp, {
      logger: false,
      abortOnError: false,
    });
    await publisherApp.init();
    pubUow = publisherApp.get(UnitOfWork);
    pubEventBus = publisherApp.get(EventBus);

    // Restore worker SERVICE_NAME for any subsequent BaseEvent construction in approvalApp.
    process.env.SERVICE_NAME = 'w-manage-approval';
  }, 120_000);

  afterAll(async () => {
    for (const key of Object.keys(process.env)) {
      if (!(key in savedEnv)) {
        delete process.env[key];
      }
    }
    Object.assign(process.env, savedEnv);

    try {
      rpcClient?.close();
      await publisherApp?.close();
      await approvalApp?.close();
      await authzApp?.close();
      if (registryServer) {
        await new Promise<void>((resolve) =>
          registryServer!.close(() => resolve()),
        );
      }
      await Promise.race([
        (async () => {
          await amqpChannel?.deleteQueue(observerQueue).catch(() => undefined);
          await amqpChannel?.deleteQueue(queue).catch(() => undefined);
          await amqpChannel?.deleteQueue(dlq).catch(() => undefined);
          await amqpChannel
            ?.deleteQueue(`${queue}.retry.200ms`)
            .catch(() => undefined);
          await amqpChannel
            ?.deleteQueue(`${queue}.retry.400ms`)
            .catch(() => undefined);
          await amqpChannel?.deleteExchange(dlx).catch(() => undefined);
          await amqpChannel?.deleteExchange(exchange).catch(() => undefined);
          await amqpChannel?.close().catch(() => undefined);
          await amqpConn?.close().catch(() => undefined);
        })(),
        delay(2000),
      ]);
    } finally {
      if (mongoHandle) {
        await mongoHandle.stop().catch(() => undefined);
      }
      if (rabbitContainer) {
        try {
          docker('rm', '--force', rabbitContainer);
        } catch {
          // already removed
        }
      }
    }
  }, 30_000);

  beforeEach(async () => {
    allowedDecideUsers.clear();
    authzTransientFailures = 0;
    authzCalls = 0;
    await Promise.all([
      approvals.deleteMany({}),
      scopes.deleteMany({}),
      inbox.deleteMany({}),
      outbox.deleteMany({}),
    ]);
    await drainQueue(observerQueue);
    await drainQueue(dlq);
  });

  it('creates all required indexes (including partial unique pending subject) and does not auto-bind queue', async () => {
    const indexes = await approvals.indexes();
    const indexKeys = indexes.map((i) => i.key);
    expect(indexKeys).toEqual(
      expect.arrayContaining([
        { createdAt: -1, _id: -1 },
        { status: 1, createdAt: -1, _id: -1 },
        { approvers: 1, status: 1, createdAt: -1, _id: -1 },
        { 'requestedBy.id': 1, createdAt: -1, _id: -1 },
        { 'scope.projectId': 1, status: 1, createdAt: -1, _id: -1 },
        { 'subject.type': 1, 'subject.id': 1, status: 1 },
      ]),
    );

    const partialUnique = indexes.find(
      (i) => i.name === 'approval_subject_pending_unique',
    );
    expect(partialUnique).toBeDefined();
    expect(partialUnique?.unique).toBe(true);
    expect(partialUnique?.partialFilterExpression).toEqual({
      status: 'pending',
    });

    // Unbound routing key fails mandatory publish -> proves @ConsumedAnyEvent does not auto-bind.
    await expect(
      approvalRabbit.publishEvent(
        {
          id: randomUUID(),
          type: 'unbound',
          action: 'event',
          version: 1,
          source: 'w-test',
          occurredAt: new Date().toISOString(),
          correlationId: 'corr-unbound',
          actor: { type: 'system', id: 'w-test' },
          data: {},
        },
        { exchange },
      ),
    ).rejects.toThrow(/matching queue/);
  });

  it('ingests outbox-published approval request, ignores non-approval events, deduplicates redelivery and pending duplicates, and allows new round after decision', async () => {
    await amqpChannel!.bindQueue(queue, exchange, 'timesheet.submitted');
    await amqpChannel!.bindQueue(queue, exchange, 'task.noted');

    // 1. Non-approval event -> ignored and acked, 0 requests, 0 DLQ.
    await RequestContext.run(
      { requestId: 'corr-plain', actor: { type: 'user', id: 'u-member' } },
      () =>
        pubUow.run(async () => {
          pubEventBus.publish(new SamplePlainEventCtor({ note: 'hello' }));
        }),
    );
    await until(async () => (await inbox.countDocuments()) === 1);
    expect(await approvals.countDocuments()).toBe(0);
    expect(await amqpChannel!.get(dlq, { noAck: true })).toBe(false);

    // 2. Approval request published via publisher outbox -> creates pending request.
    await RequestContext.run(
      { requestId: 'corr-req-1', actor: { type: 'user', id: 'u-member' } },
      () =>
        pubUow.run(async () => {
          pubEventBus.publish(
            new SampleRequestEventCtor({
              subjectType: 'timesheet',
              subjectId: 'ts-100',
              subjectLabel: 'Week 49',
              projectId: 'proj-alpha',
              projectLabel: 'Alpha',
              approvers: ['u-pm'],
            }),
          );
        }),
    );

    const created = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-100' }),
    );
    expect(created.status).toBe('pending');
    expect(created.approvers).toEqual(['u-pm']);
    expect(created.requestedBy).toEqual({ type: 'user', id: 'u-member' });
    expect(created.source).toBe('w-test-publisher');

    // 3. Duplicate delivery of the exact same eventId -> still 1 record, 0 DLQ.
    const dupEvent: RmqEvent = {
      id: created.sourceEventId as string,
      type: 'timesheet',
      action: 'submitted',
      version: 1,
      source: 'w-test-publisher',
      occurredAt: new Date().toISOString(),
      correlationId: 'corr-req-1',
      actor: { type: 'user', id: 'u-member' },
      approval: {
        intent: 'request',
        subject: { type: 'timesheet', id: 'ts-100', label: 'Week 49' },
        scope: { projectId: 'proj-alpha', label: 'Alpha' },
        approvers: ['u-pm'],
      },
      data: { timesheetId: 'ts-100' },
    };
    await approvalRabbit.publishEvent(dupEvent, { exchange });
    await delay(250);
    expect(await approvals.countDocuments({ 'subject.id': 'ts-100' })).toBe(1);
    expect(await amqpChannel!.get(dlq, { noAck: true })).toBe(false);

    // 4. New event for SAME subject while still pending -> ignored, still 1 pending record.
    await RequestContext.run(
      { requestId: 'corr-req-dup', actor: { type: 'user', id: 'u-member' } },
      () =>
        pubUow.run(async () => {
          pubEventBus.publish(
            new SampleRequestEventCtor({
              subjectType: 'timesheet',
              subjectId: 'ts-100',
              subjectLabel: 'Week 49',
              projectId: 'proj-alpha',
              projectLabel: 'Alpha',
              approvers: ['u-pm'],
            }),
          );
        }),
    );
    await until(async () => (await inbox.countDocuments()) === 3);
    expect(await approvals.countDocuments({ 'subject.id': 'ts-100' })).toBe(1);

    // 5. Reject the first request, then send a new request for same subject -> creates round 2!
    const rejected = await rpc<ApprovalRequestView>(
      'approval.reject',
      gatewayPayload('u-pm', [], {
        id: created._id,
        note: 'Please adjust hours',
      }),
    );
    expect(rejected.status).toBe('rejected');
    expect(rejected.decision?.note).toBe('Please adjust hours');

    const rejectedEvt = await nextObservedEvent();
    expect(rejectedEvt.type).toBe('approval_request');
    expect(rejectedEvt.action).toBe('rejected');
    expect(rejectedEvt.actor).toEqual({ type: 'user', id: 'u-pm' });
    expect(rejectedEvt.activity).toEqual({
      target: { type: 'timesheet', id: 'ts-100', label: 'Week 49' },
      scope: { projectId: 'proj-alpha', label: 'Alpha' },
    });
    expect(rejectedEvt.data).toEqual({
      requestId: created._id,
      subject: { type: 'timesheet', id: 'ts-100', label: 'Week 49' },
      scope: { projectId: 'proj-alpha', label: 'Alpha' },
      requestedBy: { type: 'user', id: 'u-member' },
      decidedBy: 'u-pm',
      note: 'Please adjust hours',
    });

    await RequestContext.run(
      { requestId: 'corr-req-round2', actor: { type: 'user', id: 'u-member' } },
      () =>
        pubUow.run(async () => {
          pubEventBus.publish(
            new SampleRequestEventCtor({
              subjectType: 'timesheet',
              subjectId: 'ts-100',
              subjectLabel: 'Week 49 (resubmitted)',
              projectId: 'proj-alpha',
              projectLabel: 'Alpha',
              approvers: ['u-pm'],
            }),
          );
        }),
    );
    await until(
      async () => (await approvals.countDocuments({ 'subject.id': 'ts-100' })) === 2,
    );
    expect(
      await approvals.countDocuments({
        'subject.id': 'ts-100',
        status: 'pending',
      }),
    ).toBe(1);
  });

  it('handles reassign arriving BEFORE an older request and updates existing pending requests only', async () => {
    await amqpChannel!.bindQueue(queue, exchange, 'timesheet.submitted');
    await amqpChannel!.bindQueue(queue, exchange, 'project.manager_changed');

    const baseMs = Date.now() - 60_000;
    const tOlderRequest = new Date(baseMs).toISOString();
    const tStaleReassign = new Date(baseMs + 5_000).toISOString();
    const tFirstReassign = new Date(baseMs + 10_000).toISOString();

    // 1. Newer reassign arrives FIRST (base + 10s)
    await approvalRabbit.publishEvent(
      {
        id: randomUUID(),
        type: 'project',
        action: 'manager_changed',
        version: 1,
        source: 'w-resource-management',
        occurredAt: tFirstReassign,
        correlationId: 'corr-re-1',
        actor: { type: 'user', id: 'u-admin' },
        approval: {
          intent: 'reassign',
          scope: { projectId: 'proj-ooo', label: 'OutOfOrder' },
          approvers: ['u-pm-new'],
        },
        data: {},
      },
      { exchange },
    );
    await until(async () => scopes.findOne({ _id: 'proj-ooo' as any }));

    // 2. Older request arrives AFTER (base) with old approvers -> adopts newer u-pm-new!
    await approvalRabbit.publishEvent(
      {
        id: randomUUID(),
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        source: 'w-resource-management',
        occurredAt: tOlderRequest,
        correlationId: 'corr-req-old',
        actor: { type: 'user', id: 'u-member' },
        approval: {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-ooo', label: 'Old ts' },
          scope: { projectId: 'proj-ooo', label: 'OutOfOrder' },
          approvers: ['u-pm-old'],
        },
        data: {},
      },
      { exchange },
    );

    const doc = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-ooo' }),
    );
    expect(doc.approvers).toEqual(['u-pm-new']);
    expect((doc.approversAt as Date).toISOString()).toBe(tFirstReassign);

    // 3. Stale reassign (base + 5s) is ignored; newer reassign (now) updates pending request!
    await approvalRabbit.publishEvent(
      {
        id: randomUUID(),
        type: 'project',
        action: 'manager_changed',
        version: 1,
        source: 'w-resource-management',
        occurredAt: tStaleReassign,
        correlationId: 'corr-re-stale',
        actor: { type: 'user', id: 'u-admin' },
        approval: {
          intent: 'reassign',
          scope: { projectId: 'proj-ooo', label: 'OutOfOrder' },
          approvers: ['u-pm-stale'],
        },
        data: {},
      },
      { exchange },
    );
    await until(async () => (await inbox.countDocuments()) === 3);
    expect((await approvals.findOne({ _id: doc._id }))?.approvers).toEqual([
      'u-pm-new',
    ]);

    await RequestContext.run(
      { requestId: 'corr-re-latest', actor: { type: 'user', id: 'u-admin' } },
      () =>
        pubUow.run(async () => {
          pubEventBus.publish(
            new SampleReassignEventCtor({
              projectId: 'proj-ooo',
              projectLabel: 'OutOfOrder',
              approvers: ['u-pm-final'],
            }),
          );
        }),
    );

    await until(async () => {
      const current = await approvals.findOne({ _id: doc._id });
      return current?.approvers?.[0] === 'u-pm-final';
    });
  }, 15_000);

  it('auto-approves for approver and approvals:decide user (with retry on transient authz error), never for system, and sends malformed approval to DLQ', async () => {
    await amqpChannel!.bindQueue(queue, exchange, 'timesheet.submitted');

    // 1. User actor in approvers -> auto-approved + approval_request.approved emitted with preserved correlationId.
    const selfEvtId = randomUUID();
    await approvalRabbit.publishEvent(
      {
        id: selfEvtId,
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        source: 'w-resource-management',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-self-pm',
        actor: { type: 'user', id: 'u-pm' },
        approval: {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-self-pm', label: 'PM Week' },
          scope: { projectId: 'proj-1', label: 'Core' },
          approvers: ['u-pm'],
        },
        data: {},
      },
      { exchange },
    );

    const selfDoc = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-self-pm' }),
    );
    expect(selfDoc.status).toBe('approved');
    expect(selfDoc.decision).toMatchObject({ by: 'u-pm', auto: true });

    const selfResult = await nextObservedEvent();
    expect(selfResult.type).toBe('approval_request');
    expect(selfResult.action).toBe('approved');
    expect(selfResult.correlationId).toBe('corr-self-pm');
    expect(selfResult.causationId).toBe(selfEvtId);
    expect(selfResult.actor).toEqual({ type: 'user', id: 'u-pm' });
    expect(selfResult.data).toEqual({
      requestId: selfDoc._id,
      subject: { type: 'timesheet', id: 'ts-self-pm', label: 'PM Week' },
      scope: { projectId: 'proj-1', label: 'Core' },
      requestedBy: { type: 'user', id: 'u-pm' },
      decidedBy: 'u-pm',
      auto: true,
    });
    expect(selfResult.activity).toEqual({
      target: { type: 'timesheet', id: 'ts-self-pm', label: 'PM Week' },
      scope: { projectId: 'proj-1', label: 'Core' },
    });

    // 2. Senior manager with approvals:decide + transient failure once -> retries and auto-approves!
    allowedDecideUsers.add('u-senior');
    authzTransientFailures = 1;

    await approvalRabbit.publishEvent(
      {
        id: randomUUID(),
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        source: 'w-resource-management',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-senior',
        actor: { type: 'user', id: 'u-senior' },
        approval: {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-senior', label: 'Senior Week' },
          approvers: ['u-pm'],
        },
        data: {},
      },
      { exchange },
    );

    const seniorDoc = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-senior' }),
    );
    expect(seniorDoc.status).toBe('approved');
    expect(seniorDoc.decision).toMatchObject({ by: 'u-senior', auto: true });
    expect(authzCalls).toBeGreaterThanOrEqual(2);

    const seniorResult = await nextObservedEvent();
    expect(seniorResult.data).toMatchObject({
      requestId: seniorDoc._id,
      decidedBy: 'u-senior',
      auto: true,
    });

    // 3. System actor -> never auto-approved even if listed in approvers.
    await approvalRabbit.publishEvent(
      {
        id: randomUUID(),
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        source: 'w-scheduler',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-system',
        actor: { type: 'system', id: 'w-scheduler' },
        approval: {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-sys', label: 'Auto Gen' },
          approvers: ['w-scheduler'],
        },
        data: {},
      },
      { exchange },
    );
    const sysDoc = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-sys' }),
    );
    expect(sysDoc.status).toBe('pending');
    expect(sysDoc.decision).toBeUndefined();

    // 4. Malformed approval block -> NonRetryableError -> DLQ.
    await approvalRabbit.publishEvent(
      {
        id: randomUUID(),
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        source: 'w-bad',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-bad',
        actor: { type: 'user', id: 'u-member' },
        approval: {
          intent: 'request',
          subject: { type: 'timesheet', id: '', label: 'Bad' },
          approvers: ['u-pm'],
        },
        data: {},
      },
      { exchange },
    );

    const dlqMsg = await until(async () =>
      amqpChannel!.get(dlq, { noAck: true }),
    );
    expect(dlqMsg).toBeTruthy();
  });

  it('enforces optimistic concurrency on two simultaneous decisions (one wins, one gets 409 ALREADY_DECIDED) and enforces query permissions + keyset pagination', async () => {
    await amqpChannel!.bindQueue(queue, exchange, 'timesheet.submitted');

    // Create 3 pending requests
    for (let i = 1; i <= 3; i++) {
      await approvalRabbit.publishEvent(
        {
          id: randomUUID(),
          type: 'timesheet',
          action: 'submitted',
          version: 1,
          source: 'w-resource-management',
          occurredAt: new Date(Date.now() + i * 1000).toISOString(),
          correlationId: `corr-p-${i}`,
          actor: { type: 'user', id: 'u-member' },
          approval: {
            intent: 'request',
            subject: {
              type: i === 3 ? 'expense' : 'timesheet',
              id: `sub-${i}`,
              label: `Item ${i}`,
            },
            scope: { projectId: i === 1 ? 'proj-a' : 'proj-b', label: 'P' },
            approvers: i === 1 ? ['u-pm-a'] : ['u-pm-b'],
          },
          data: {},
        },
        { exchange },
      );
      await until(async () => (await approvals.countDocuments()) === i);
      await delay(10);
    }

    // Inbox visibility: PM-A sees 1, senior manager sees all 3, outsider sees 0
    const pmAInbox = await rpc<Page<ApprovalRequestView>>(
      'approval.inbox.list',
      gatewayPayload('u-pm-a', [], { limit: 10 }),
    );
    expect(pmAInbox.items).toHaveLength(1);
    expect(Object.hasOwn(pmAInbox.pageInfo, 'total')).toBe(false);

    const smInbox = await rpc<Page<ApprovalRequestView>>(
      'approval.inbox.list',
      gatewayPayload('u-senior', [APPROVAL_DECIDE_PERMISSION], { limit: 2 }),
    );
    expect(smInbox.items).toHaveLength(2);
    expect(smInbox.pageInfo.hasNext).toBe(true);
    expect(smInbox.pageInfo.nextCursor).toBeTruthy();

    const smPage2 = await rpc<Page<ApprovalRequestView>>(
      'approval.inbox.list',
      gatewayPayload('u-senior', [APPROVAL_DECIDE_PERMISSION], {
        limit: 2,
        cursor: smInbox.pageInfo.nextCursor,
      }),
    );
    expect(smPage2.items).toHaveLength(1);
    expect(smPage2.pageInfo.hasNext).toBe(false);

    // Mine visibility
    const mine = await rpc<Page<ApprovalRequestView>>(
      'approval.mine.list',
      gatewayPayload('u-member', [], { subjectType: 'expense' }),
    );
    expect(mine.items).toHaveLength(1);
    expect(mine.items[0].subject.id).toBe('sub-3');

    // Admin list all vs non-admin forbidden
    const all = await rpc<Page<ApprovalRequestView>>(
      'approval.list',
      gatewayPayload('u-admin', [APPROVAL_READ_ALL_PERMISSION], {}),
    );
    expect(all.items).toHaveLength(3);
    await expect(
      rpc('approval.list', gatewayPayload('u-pm-a', [], {})),
    ).rejects.toMatchObject({ statusCode: 403, code: 'FORBIDDEN' });

    // Admin can GET, cannot decide; outsider gets 404 on GET
    const targetId = pmAInbox.items[0].id;
    const adminView = await rpc<ApprovalRequestView>(
      'approval.get',
      gatewayPayload('u-admin', [APPROVAL_READ_ALL_PERMISSION], {
        id: targetId,
      }),
    );
    expect(adminView.id).toBe(targetId);

    await expect(
      rpc(
        'approval.approve',
        gatewayPayload('u-admin', [APPROVAL_READ_ALL_PERMISSION], {
          id: targetId,
        }),
      ),
    ).rejects.toMatchObject({ statusCode: 403, code: 'FORBIDDEN' });

    await expect(
      rpc('approval.get', gatewayPayload('u-outsider', [], { id: targetId })),
    ).rejects.toMatchObject({ statusCode: 404, code: 'APPROVAL_NOT_FOUND' });

    // Two concurrent decisions (approve by PM-A + reject by senior manager) -> exactly 1 wins, 1 gets 409 ALREADY_DECIDED!
    const results = await Promise.allSettled([
      rpc<ApprovalRequestView>(
        'approval.approve',
        gatewayPayload('u-pm-a', [], { id: targetId, note: 'OK' }, 'corr-win-1'),
      ),
      rpc<ApprovalRequestView>(
        'approval.reject',
        gatewayPayload(
          'u-senior',
          [APPROVAL_DECIDE_PERMISSION],
          { id: targetId, note: 'No' },
          'corr-win-2',
        ),
      ),
    ]);

    const fulfilled = results.filter((r) => r.status === 'fulfilled');
    const rejected = results.filter((r) => r.status === 'rejected');
    expect(fulfilled).toHaveLength(1);
    expect(rejected).toHaveLength(1);
    expect((rejected[0] as PromiseRejectedResult).reason).toMatchObject({
      statusCode: 409,
      code: 'ALREADY_DECIDED',
    });

    const winnerEvent = await nextObservedEvent();
    expect(winnerEvent.data).toMatchObject({ requestId: targetId });
    await delay(200);
    expect(await amqpChannel!.get(observerQueue, { noAck: true })).toBe(false);
  });

  it('rolls back approval write when outbox insert fails inside the transaction (manual decide & auto-approve)', async () => {
    await amqpChannel!.bindQueue(queue, exchange, 'timesheet.submitted');

    // Seed a pending approval request
    await approvalRabbit.publishEvent(
      {
        id: randomUUID(),
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        source: 'w-resource-management',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-rb-1',
        actor: { type: 'user', id: 'u-member' },
        approval: {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-rb', label: 'Rollback Test' },
          approvers: ['u-pm'],
        },
        data: {},
      },
      { exchange },
    );
    const pending = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-rb' }),
    );

    // Inject a one-time failure on event_outbox.insertOne inside approvalConn.db
    const db = approvalConn.db!;
    const origCollection = db.collection.bind(db);
    let failOutboxOnce = true;
    const spy = jest
      .spyOn(db, 'collection')
      .mockImplementation(((name: string, options?: any) => {
        const col = origCollection(name, options);
        if (name === OUTBOX_COLLECTION && failOutboxOnce) {
          return new Proxy(col, {
            get(target, prop, receiver) {
              if (prop === 'insertOne') {
                return async () => {
                  failOutboxOnce = false;
                  throw new Error('simulated outbox write failure');
                };
              }
              return Reflect.get(target, prop, receiver);
            },
          });
        }
        return col;
      }) as any);

    try {
      // 1. Manual approve fails during outbox write -> request remains pending at version 1!
      await expect(
        rpc(
          'approval.approve',
          gatewayPayload('u-pm', [], { id: pending._id, note: 'Will rollback' }),
        ),
      ).rejects.toMatchObject({ statusCode: 500 });

      const afterManualFail = await approvals.findOne({ _id: pending._id });
      expect(afterManualFail?.status).toBe('pending');
      expect(afterManualFail?.version).toBe(1);
      expect(afterManualFail?.decision).toBeUndefined();
      expect(
        await outbox.countDocuments({ source: 'w-manage-approval' }),
      ).toBe(0);

      // 2. Auto-approve fails on first outbox write -> rolls back BOTH approval request AND inbox, then retries and succeeds!
      failOutboxOnce = true;
      const autoEvtId = randomUUID();
      await approvalRabbit.publishEvent(
        {
          id: autoEvtId,
          type: 'timesheet',
          action: 'submitted',
          version: 1,
          source: 'w-resource-management',
          occurredAt: new Date().toISOString(),
          correlationId: 'corr-rb-auto',
          actor: { type: 'user', id: 'u-pm' },
          approval: {
            intent: 'request',
            subject: {
              type: 'timesheet',
              id: 'ts-rb-auto',
              label: 'Auto Rollback Retry',
            },
            approvers: ['u-pm'],
          },
          data: {},
        },
        { exchange },
      );

      // After retry, it commits cleanly and emits exactly 1 approved event.
      const autoDoc = await until(async () =>
        approvals.findOne({ 'subject.id': 'ts-rb-auto' }),
      );
      expect(autoDoc.status).toBe('approved');
      expect(failOutboxOnce).toBe(false);

      const emitted = await nextObservedEvent();
      expect(emitted.data).toMatchObject({
        requestId: autoDoc._id,
        auto: true,
      });
    } finally {
      spy.mockRestore();
    }
  });

  it('serializes concurrent request and reassign transactions on the same scope.projectId in both orders without stale approvers or false self-approval', async () => {
    const deferred = <T = void>() => {
      let resolve!: (value: T | PromiseLike<T>) => void;
      const promise = new Promise<T>((res) => {
        resolve = res;
      });
      return { promise, resolve };
    };

    const approvalUow = approvalApp!.get(UnitOfWork);
    const realRequests = approvalApp!.get<ApprovalRequestRepositoryPort>(
      APPROVAL_REQUEST_REPOSITORY,
    );
    const realScopes = approvalApp!.get<ApprovalScopeRepositoryPort>(
      APPROVAL_SCOPE_REPOSITORY,
    );

    const tSeed = new Date('2026-12-08T08:00:00.000Z');
    const tRequest = new Date('2026-12-08T08:05:00.000Z');
    const tReassign = new Date('2026-12-08T08:10:00.000Z');

    // --- Order A: Request starts & reads/locks scope first, pauses before insert; Reassign runs concurrently ---
    {
      const projectId = `proj-race-a-${randomUUID().slice(0, 6)}`;
      const subjectId = `ts-race-a-${randomUUID().slice(0, 6)}`;
      await scopes.insertOne({
        _id: projectId as any,
        approvers: ['u-pm-old'],
        occurredAt: tSeed,
      });

      const requestReadScope = deferred();
      const releaseRequest = deferred();
      let requestAttempts = 0;
      let reassignWriteConflicts = 0;

      const noopEvents: ApprovalEventPublisherPort = {
        publishApproved: jest.fn(),
        publishRejected: jest.fn(),
      };

      const requestHandler = new IngestApprovalHandler(
        realRequests,
        realScopes,
        {
          hasPermission: async () => {
            if (requestAttempts === 1) {
              requestReadScope.resolve();
              await releaseRequest.promise;
            }
            return false;
          },
        },
        noopEvents,
        { now: () => new Date() },
        { next: () => randomUUID() },
      );

      const reassignHandler = new IngestApprovalHandler(
        realRequests,
        realScopes,
        { hasPermission: async () => false },
        noopEvents,
        { now: () => new Date() },
        { next: () => randomUUID() },
      );

      const requestCmd = new IngestApprovalCommand({
        id: randomUUID(),
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        source: 'w-resource-management',
        occurredAt: tRequest.toISOString(),
        correlationId: 'corr-race-a-req',
        actor: { type: 'user', id: 'u-member' },
        approval: {
          intent: 'request',
          subject: { type: 'timesheet', id: subjectId, label: 'Race A' },
          scope: { projectId, label: 'Race A Proj' },
          approvers: ['u-pm-old'],
        },
        data: {},
      });

      const reassignCmd = new IngestApprovalCommand({
        id: randomUUID(),
        type: 'project',
        action: 'manager_changed',
        version: 1,
        source: 'w-resource-management',
        occurredAt: tReassign.toISOString(),
        correlationId: 'corr-race-a-re',
        actor: { type: 'user', id: 'u-admin' },
        approval: {
          intent: 'reassign',
          scope: { projectId, label: 'Race A Proj' },
          approvers: ['u-pm-new'],
        },
        data: {},
      });

      const reqPromise = approvalUow.run(async () => {
        requestAttempts++;
        await requestHandler.execute(requestCmd);
      });

      await requestReadScope.promise;

      const reassignPromise = approvalUow
        .run(async () => {
          try {
            await reassignHandler.execute(reassignCmd);
          } catch (error) {
            reassignWriteConflicts++;
            releaseRequest.resolve();
            throw error;
          }
        })
        .finally(() => {
          releaseRequest.resolve();
        });

      await Promise.all([reqPromise, reassignPromise]);

      const storedReq = await approvals.findOne({ 'subject.id': subjectId });
      const storedScope = await scopes.findOne({ _id: projectId as any });
      expect(storedScope?.approvers).toEqual(['u-pm-new']);
      expect(storedReq?.status).toBe('pending');
      expect(storedReq?.approvers).toEqual(['u-pm-new']);
      expect(storedReq).not.toBeNull();
      expect((storedReq!.approversAt as Date).toISOString()).toBe(
        tReassign.toISOString(),
      );
      expect(reassignWriteConflicts).toBeGreaterThanOrEqual(1);
    }

    // --- Order B: Reassign writes new scope first, pauses before updateMany/commit; Request runs concurrently ---
    {
      const projectId = `proj-race-b-${randomUUID().slice(0, 6)}`;
      const subjectId = `ts-race-b-${randomUUID().slice(0, 6)}`;
      await scopes.insertOne({
        _id: projectId as any,
        approvers: ['u-pm-old'],
        occurredAt: tSeed,
      });

      const reassignWroteScope = deferred();
      const releaseReassign = deferred();
      const reassignCommitted = deferred();
      let reassignAttempts = 0;
      let requestAttempts = 0;
      let requestWriteConflicts = 0;

      const noopEvents: ApprovalEventPublisherPort = {
        publishApproved: jest.fn(),
        publishRejected: jest.fn(),
      };

      const instrumentedReassignRequests: ApprovalRequestRepositoryPort = {
        ...realRequests,
        findById: realRequests.findById.bind(realRequests),
        findPendingBySubject: realRequests.findPendingBySubject.bind(realRequests),
        insert: realRequests.insert.bind(realRequests),
        decideIfPending: realRequests.decideIfPending.bind(realRequests),
        list: realRequests.list.bind(realRequests),
        reassignPendingByScope: async (params) => {
          if (reassignAttempts === 1) {
            reassignWroteScope.resolve();
            await releaseReassign.promise;
          }
          return realRequests.reassignPendingByScope(params);
        },
      };

      const reassignHandler = new IngestApprovalHandler(
        instrumentedReassignRequests,
        realScopes,
        { hasPermission: async () => false },
        noopEvents,
        { now: () => new Date() },
        { next: () => randomUUID() },
      );

      const requestHandler = new IngestApprovalHandler(
        realRequests,
        realScopes,
        {
          hasPermission: async () => {
            if (requestAttempts === 1) {
              releaseReassign.resolve();
              await reassignCommitted.promise;
            }
            return false;
          },
        },
        noopEvents,
        { now: () => new Date() },
        { next: () => randomUUID() },
      );

      const reassignCmd = new IngestApprovalCommand({
        id: randomUUID(),
        type: 'project',
        action: 'manager_changed',
        version: 1,
        source: 'w-resource-management',
        occurredAt: tReassign.toISOString(),
        correlationId: 'corr-race-b-re',
        actor: { type: 'user', id: 'u-admin' },
        approval: {
          intent: 'reassign',
          scope: { projectId, label: 'Race B Proj' },
          approvers: ['u-pm-new'],
        },
        data: {},
      });

      const requestCmd = new IngestApprovalCommand({
        id: randomUUID(),
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        source: 'w-resource-management',
        occurredAt: tRequest.toISOString(),
        correlationId: 'corr-race-b-req',
        actor: { type: 'user', id: 'u-member' },
        approval: {
          intent: 'request',
          subject: { type: 'timesheet', id: subjectId, label: 'Race B' },
          scope: { projectId, label: 'Race B Proj' },
          approvers: ['u-pm-old'],
        },
        data: {},
      });

      const reassignPromise = approvalUow
        .run(async () => {
          reassignAttempts++;
          await reassignHandler.execute(reassignCmd);
        })
        .finally(() => {
          reassignCommitted.resolve();
        });

      await reassignWroteScope.promise;

      const reqPromise = approvalUow
        .run(async () => {
          requestAttempts++;
          try {
            await requestHandler.execute(requestCmd);
          } catch (error) {
            requestWriteConflicts++;
            releaseReassign.resolve();
            throw error;
          }
        })
        .finally(() => {
          releaseReassign.resolve();
        });

      await Promise.all([reassignPromise, reqPromise]);

      const storedReq = await approvals.findOne({ 'subject.id': subjectId });
      const storedScope = await scopes.findOne({ _id: projectId as any });
      expect(storedScope?.approvers).toEqual(['u-pm-new']);
      expect(storedReq?.status).toBe('pending');
      expect(storedReq?.approvers).toEqual(['u-pm-new']);
      expect(storedReq).not.toBeNull();
      expect((storedReq!.approversAt as Date).toISOString()).toBe(
        tReassign.toISOString(),
      );
      expect(requestWriteConflicts).toBeGreaterThanOrEqual(1);
    }

    // --- Order B on brand-new scope (no pre-existing scope doc) + old PM as requester: must NOT false self-approve ---
    {
      const projectId = `proj-race-new-${randomUUID().slice(0, 6)}`;
      const subjectId = `ts-race-new-${randomUUID().slice(0, 6)}`;

      const reassignWroteScope = deferred();
      const releaseReassign = deferred();
      const reassignCommitted = deferred();
      let reassignAttempts = 0;
      let requestAttempts = 0;
      let requestWriteConflicts = 0;

      const publishedApproved = jest.fn();
      const eventsSpy: ApprovalEventPublisherPort = {
        publishApproved: publishedApproved,
        publishRejected: jest.fn(),
      };

      const instrumentedReassignRequests: ApprovalRequestRepositoryPort = {
        ...realRequests,
        findById: realRequests.findById.bind(realRequests),
        findPendingBySubject: realRequests.findPendingBySubject.bind(realRequests),
        insert: realRequests.insert.bind(realRequests),
        decideIfPending: realRequests.decideIfPending.bind(realRequests),
        list: realRequests.list.bind(realRequests),
        reassignPendingByScope: async (params) => {
          if (reassignAttempts === 1) {
            reassignWroteScope.resolve();
            await releaseReassign.promise;
          }
          return realRequests.reassignPendingByScope(params);
        },
      };

      const instrumentedRequestRequests: ApprovalRequestRepositoryPort = {
        ...realRequests,
        findById: realRequests.findById.bind(realRequests),
        findPendingBySubject: realRequests.findPendingBySubject.bind(realRequests),
        decideIfPending: realRequests.decideIfPending.bind(realRequests),
        reassignPendingByScope: realRequests.reassignPendingByScope.bind(realRequests),
        list: realRequests.list.bind(realRequests),
        insert: async (record) => {
          if (requestAttempts === 1) {
            releaseReassign.resolve();
            await reassignCommitted.promise;
          }
          return realRequests.insert(record);
        },
      };

      const reassignHandler = new IngestApprovalHandler(
        instrumentedReassignRequests,
        realScopes,
        { hasPermission: async () => false },
        eventsSpy,
        { now: () => new Date() },
        { next: () => randomUUID() },
      );

      const requestHandler = new IngestApprovalHandler(
        instrumentedRequestRequests,
        realScopes,
        { hasPermission: async () => false },
        eventsSpy,
        { now: () => new Date() },
        { next: () => randomUUID() },
      );

      const reassignCmd = new IngestApprovalCommand({
        id: randomUUID(),
        type: 'project',
        action: 'manager_changed',
        version: 1,
        source: 'w-resource-management',
        occurredAt: tReassign.toISOString(),
        correlationId: 'corr-race-new-re',
        actor: { type: 'user', id: 'u-admin' },
        approval: {
          intent: 'reassign',
          scope: { projectId, label: 'Brand New Proj' },
          approvers: ['u-pm-new'],
        },
        data: {},
      });

      const requestCmd = new IngestApprovalCommand({
        id: randomUUID(),
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        source: 'w-resource-management',
        occurredAt: tRequest.toISOString(),
        correlationId: 'corr-race-new-req',
        actor: { type: 'user', id: 'u-pm-old' },
        approval: {
          intent: 'request',
          subject: { type: 'timesheet', id: subjectId, label: 'Old PM Req' },
          scope: { projectId, label: 'Brand New Proj' },
          approvers: ['u-pm-old'],
        },
        data: {},
      });

      const reassignPromise = approvalUow
        .run(async () => {
          reassignAttempts++;
          await reassignHandler.execute(reassignCmd);
        })
        .finally(() => {
          reassignCommitted.resolve();
        });

      await reassignWroteScope.promise;

      const reqPromise = approvalUow
        .run(async () => {
          requestAttempts++;
          try {
            await requestHandler.execute(requestCmd);
          } catch (error) {
            requestWriteConflicts++;
            releaseReassign.resolve();
            throw error;
          }
        })
        .finally(() => {
          releaseReassign.resolve();
        });

      await Promise.all([reassignPromise, reqPromise]);

      const storedReq = await approvals.findOne({ 'subject.id': subjectId });
      expect(storedReq?.status).toBe('pending');
      expect(storedReq?.decision).toBeUndefined();
      expect(storedReq?.approvers).toEqual(['u-pm-new']);
      expect(storedReq).not.toBeNull();
      expect((storedReq!.approversAt as Date).toISOString()).toBe(
        tReassign.toISOString(),
      );
      expect(publishedApproved).not.toHaveBeenCalled();
      expect(requestWriteConflicts).toBeGreaterThanOrEqual(1);
    }
  }, 30_000);
});
