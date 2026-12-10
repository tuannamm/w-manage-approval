import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import {
  createServer as createHttpServer,
  type Server as HttpServer,
} from 'node:http';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { createServer as createNetServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Controller, Module, type INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule } from '@nestjs/cqrs';
import {
  ClientProxyFactory,
  MessagePattern,
  Payload,
  Transport,
  type ClientProxy,
  type MicroserviceOptions,
} from '@nestjs/microservices';
import * as amqp from 'amqplib';
import { Type } from 'class-transformer';
import {
  ArrayMaxSize,
  ArrayUnique,
  IsArray,
  IsDefined,
  IsInt,
  IsObject,
  IsOptional,
  IsString,
  Matches,
  MaxLength,
  Min,
  ValidateIf,
  ValidateNested,
  registerDecorator,
  type ValidationArguments,
} from 'class-validator';
import type { Collection, Connection } from 'mongoose';
import { firstValueFrom, NEVER, throwError } from 'rxjs';
import { RequestContext, type EventActor } from '@lib-infrastructure/core';
import {
  DatabaseModule,
  UnitOfWork,
  getDatabaseConnectionToken,
} from '@lib-infrastructure/database';
import {
  acquireTestInfra,
  type TestInfraScope,
} from '@lib-infrastructure/jest-preset/test-infra';
import {
  BaseCommand,
  CommandBus,
  CommandPublishModule,
  EventPublishModule,
  INBOX_COLLECTION,
  OUTBOX_COLLECTION,
  OutgoingCommand,
  resetDecoratedIntegrationEvents,
  resetDecoratedOutgoingCommands,
  type EventEnvelope,
  type OutboxRecord,
} from '@lib-infrastructure/events';
import type { Page } from '@lib-infrastructure/pagination';
import {
  RabbitMQModule,
  RabbitMQService,
  startRabbitMQ,
  type RmqCommand,
} from '@lib-infrastructure/rabbitmq';
import { AppModule } from '../src/app.module';
import {
  APPROVAL_DECIDE_PERMISSION,
  APPROVAL_READ_ALL_PERMISSION,
  MAX_APPROVAL_APPROVERS,
  MAX_APPROVAL_LABEL_LENGTH,
  type ApprovalRequestView,
  type PendingApprovalRequestView,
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

class SenderSubjectDto {
  @IsString()
  @Matches(/\S/)
  type!: string;

  @IsString()
  @Matches(/\S/)
  id!: string;

  @IsString()
  @Matches(/\S/)
  @MaxLength(MAX_APPROVAL_LABEL_LENGTH)
  label!: string;
}

class SenderScopeDto {
  @IsString()
  @Matches(/\S/)
  projectId!: string;

  @IsString()
  @Matches(/\S/)
  @MaxLength(MAX_APPROVAL_LABEL_LENGTH)
  label!: string;
}

function IsScopeRevisionForScope(): PropertyDecorator {
  return (target, propertyKey) => {
    registerDecorator({
      name: 'isScopeRevisionForScope',
      target: target.constructor,
      propertyName: String(propertyKey),
      validator: {
        validate(value: unknown, args: ValidationArguments): boolean {
          const obj = args.object as { scope?: unknown };
          if (obj.scope === undefined) return value === undefined;
          return (
            typeof value === 'number' && Number.isInteger(value) && value >= 1
          );
        },
      },
    });
  };
}

class SenderCreateApprovalRequestData {
  @IsDefined()
  @IsObject()
  @ValidateNested()
  @Type(() => SenderSubjectDto)
  subject!: SenderSubjectDto;

  @ValidateIf((_object, value) => value !== undefined)
  @IsObject()
  @ValidateNested()
  @Type(() => SenderScopeDto)
  scope?: SenderScopeDto;

  @IsScopeRevisionForScope()
  scopeRevision?: number;

  @IsArray()
  @ArrayMaxSize(MAX_APPROVAL_APPROVERS)
  @ArrayUnique()
  @IsString({ each: true })
  @Matches(/\S/, { each: true })
  approvers!: string[];

  @IsOptional()
  @IsString()
  extraSenderField?: string;
}

class SenderReassignApproversData {
  @IsDefined()
  @IsObject()
  @ValidateNested()
  @Type(() => SenderScopeDto)
  scope!: SenderScopeDto;

  @IsInt()
  @Min(1)
  scopeRevision!: number;

  @IsArray()
  @ArrayMaxSize(MAX_APPROVAL_APPROVERS)
  @ArrayUnique()
  @IsString({ each: true })
  @Matches(/\S/, { each: true })
  approvers!: string[];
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
  const senderQueue = `w-test-sender.${tag}`;
  const observerQueue = `approval-observer.${tag}`;
  const createdObserverQueue = `approval-created-observer.${tag}`;
  const approvalCollection = `approval_requests_${tag}`;
  const scopeCollection = `approval_scope_approvers_${tag}`;

  const allowedDecideUsers = new Set<string>();
  let authzTransientFailures = 0;
  let authzCalls = 0;

  // Stub pre-approval check callee: idempotent per requestId (like the real one).
  type StubMode = 'allow' | 'deny' | 'hang' | 'flaky';
  const precheckModes = new Map<string, StubMode>();
  const precheckCalls: Array<Record<string, unknown>> = [];
  const precheckReservations = new Map<string, string>();
  const precheckFlakyFailed = new Set<string>();

  let infra: TestInfraScope | undefined;
  let amqpConn: amqp.ChannelModel | undefined;
  let amqpChannel: amqp.Channel | undefined;
  let registryServer: HttpServer | undefined;
  let authzApp: INestApplication | undefined;
  let precheckApp: INestApplication | undefined;
  let approvalApp: INestApplication | undefined;
  let senderApp: INestApplication | undefined;
  let rpcClient: ClientProxy | undefined;

  let approvalRabbit: RabbitMQService;
  let senderUow: UnitOfWork;
  let senderCommandBus: CommandBus;
  let senderOutbox: Collection<OutboxRecord>;
  let approvalConn: Connection;
  let approvals: Collection;
  let scopes: Collection;
  let inbox: Collection;
  let outbox: Collection;

  let TestCreateApprovalRequestCommandCtor: new (data: {
    subject: { type: string; id: string; label: string };
    scope?: { projectId: string; label: string };
    scopeRevision?: number;
    approvers: string[];
    extraSenderField?: string;
  }) => BaseCommand<SenderCreateApprovalRequestData>;

  let TestReassignApproversCommandCtor: new (data: {
    scope: { projectId: string; label: string };
    scopeRevision: number;
    approvers: string[];
  }) => BaseCommand<SenderReassignApproversData>;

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

  const nextCreatedEvent = async (timeoutMs = 10_000): Promise<EventEnvelope> =>
    until(async () => {
      const msg = await amqpChannel!.get(createdObserverQueue, {
        noAck: true,
      });
      if (!msg) return null;
      const parsed = JSON.parse(msg.content.toString('utf8')) as {
        pattern?: string;
        data?: EventEnvelope;
      } & EventEnvelope;
      return (parsed.pattern && parsed.data ? parsed.data : parsed) as EventEnvelope;
    }, timeoutMs);

  async function sendCommand<T extends BaseCommand<any>>(
    actor: EventActor,
    buildCmd: () => T,
    requestId = `corr-${randomUUID()}`,
  ): Promise<T> {
    let sent!: T;
    const prevService = process.env.SERVICE_NAME;
    process.env.SERVICE_NAME = 'w-test-sender';
    try {
      await RequestContext.run({ requestId, actor }, () =>
        senderUow.run(async () => {
          sent = buildCmd();
          senderCommandBus.send(sent);
        }),
      );
    } finally {
      process.env.SERVICE_NAME = prevService;
    }
    return sent;
  }

  beforeAll(async () => {
    infra = await acquireTestInfra({
      project: 'w-manage-approval',
      suite: 'approval-integration',
      services: ['mongo', 'rabbitmq'],
    });
    const mongoUri = infra.mongo!.uri;
    const senderMongoUri = infra.mongo!.databaseUri('sender');
    const rabbitUri = infra.rabbitmq!.uri;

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

    @Controller()
    class StubPrecheckController {
      @MessagePattern('stub.precheck.check')
      check(
        @Payload()
        input: {
          requestId: string;
          subject: { type: string; id: string };
          deciderId: string;
          user?: { sub: string };
        },
      ) {
        precheckCalls.push(input as unknown as Record<string, unknown>);
        const mode = precheckModes.get(input.subject.id) ?? 'allow';
        if (mode === 'hang') return NEVER;
        if (mode === 'flaky' && !precheckFlakyFailed.has(input.requestId)) {
          precheckFlakyFailed.add(input.requestId);
          return throwError(() => new Error('transient callee failure'));
        }
        if (mode === 'deny') {
          return {
            allowed: false,
            reason: 'BUDGET_EXCEEDED',
            details: { overMinutes: 45, message: 'free text must be dropped' },
          };
        }
        // Reservation keyed by requestId: a second call is a no-op.
        if (!precheckReservations.has(input.requestId)) {
          precheckReservations.set(input.requestId, input.deciderId);
        }
        return { allowed: true };
      }
    }

    @Module({ controllers: [StubPrecheckController] })
    class StubPrecheckModule {}

    precheckApp = await NestFactory.create(StubPrecheckModule, {
      logger: false,
      abortOnError: false,
    });
    const precheckTcp = precheckApp.connectMicroservice<MicroserviceOptions>({
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port: 0 },
    });
    await precheckApp.init();
    await precheckApp.startAllMicroservices();
    const precheckPort = (precheckTcp.unwrap() as any).address().port as number;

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
              {
                id: 'precheck-stub-1',
                service: 'w-precheck-stub',
                host: '127.0.0.1',
                port: precheckPort,
                patterns: ['stub.precheck.check'],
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
    resetDecoratedOutgoingCommands();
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
    const precheckConfigPath = join(
      mkdtempSync(join(tmpdir(), 'approval-precheck-')),
      'precheck.json',
    );
    writeFileSync(
      precheckConfigPath,
      JSON.stringify({
        'precheck-demo': {
          service: 'w-precheck-stub',
          pattern: 'stub.precheck.check',
          timeoutMs: 500,
          retries: 1,
        },
      }),
    );
    process.env.APPROVAL_PRECHECK_CONFIG = precheckConfigPath;
    process.env.APPROVAL_STATUS_CALLERS =
      'system:status-reader,system:status-auditor';
    process.env.APPROVAL_PENDING_CALLERS =
      'system:pending-reader,system:w-dashboard';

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
        'approval.requests.status',
        'approval.requests.listPending',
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

    // Bind observer queues for approval_request.approved, rejected, and created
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
    await amqpChannel.assertQueue(createdObserverQueue, { durable: true });
    await amqpChannel.bindQueue(
      createdObserverQueue,
      exchange,
      'approval_request.created',
    );

    // 2. Boot a separate test sender app publishing commands via CommandBus + outbox.
    resetDecoratedIntegrationEvents();
    resetDecoratedOutgoingCommands();

    @OutgoingCommand({
      target: 'w-manage-approval',
      pattern: 'approval.create_request',
      version: 1,
      data: SenderCreateApprovalRequestData,
    })
    class TestCreateApprovalRequestCommand extends BaseCommand<SenderCreateApprovalRequestData> {}

    @OutgoingCommand({
      target: 'w-manage-approval',
      pattern: 'approval.reassign_approvers',
      version: 1,
      data: SenderReassignApproversData,
    })
    class TestReassignApproversCommand extends BaseCommand<SenderReassignApproversData> {}

    TestCreateApprovalRequestCommandCtor = TestCreateApprovalRequestCommand;
    TestReassignApproversCommandCtor = TestReassignApproversCommand;

    process.env.SERVICE_NAME = 'w-test-sender';
    process.env.RABBITMQ_COMMAND_TARGETS = `w-manage-approval=${queue}`;

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: senderMongoUri }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: senderQueue,
          exchange,
          retryDelaysMs: [],
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: { intervalMs: 40, batchSize: 10 },
        }),
        CommandPublishModule.forFeature([
          TestCreateApprovalRequestCommand,
          TestReassignApproversCommand,
        ]),
      ],
    })
    class SenderApp {}

    senderApp = await NestFactory.create(SenderApp, {
      logger: false,
      abortOnError: false,
    });
    await senderApp.init();
    senderUow = senderApp.get(UnitOfWork);
    senderCommandBus = senderApp.get(CommandBus);
    const senderConn = senderApp.get<Connection>(getDatabaseConnectionToken());
    senderOutbox = senderConn.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);

    // Restore worker SERVICE_NAME for any subsequent BaseEvent construction in approvalApp.
    process.env.SERVICE_NAME = 'w-manage-approval';
    delete process.env.RABBITMQ_COMMAND_TARGETS;
  }, 120_000);

  afterAll(async () => {
    for (const key of Object.keys(process.env)) {
      if (!(key in savedEnv)) {
        delete process.env[key];
      }
    }
    Object.assign(process.env, savedEnv);
    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();

    let closeTimeout: ReturnType<typeof setTimeout> | undefined;
    try {
      rpcClient?.close();
      await senderApp?.close();
      await approvalApp?.close();
      await authzApp?.close();
      await precheckApp?.close();
      if (registryServer) {
        await new Promise<void>((resolve) =>
          registryServer!.close(() => resolve()),
        );
      }
      await Promise.race([
        (async () => {
          await amqpChannel?.close().catch(() => undefined);
          await amqpConn?.close().catch(() => undefined);
        })(),
        new Promise<void>((resolve) => {
          closeTimeout = setTimeout(resolve, 2000);
        }),
      ]);
    } finally {
      clearTimeout(closeTimeout);
      await infra?.cleanup();
    }
  }, 30_000);

  beforeEach(async () => {
    allowedDecideUsers.clear();
    authzTransientFailures = 0;
    authzCalls = 0;
    precheckModes.clear();
    precheckCalls.length = 0;
    precheckReservations.clear();
    precheckFlakyFailed.clear();
    await Promise.all([
      approvals.deleteMany({}),
      scopes.deleteMany({}),
      inbox.deleteMany({}),
      outbox.deleteMany({}),
      senderOutbox.deleteMany({}),
    ]);
    await drainQueue(observerQueue);
    await drainQueue(createdObserverQueue);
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
        { status: 1, 'subject.type': 1, createdAt: -1, _id: -1 },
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

    // Unbound routing key fails mandatory publish -> proves w-manage-approval does not auto-bind to pm.events.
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

  it('ingests CommandBus approval.create_request commands, strips extra fields, deduplicates redelivery and pending duplicates, supports empty approvers, and allows new round after decision', async () => {
    // 1. Approval request sent via CommandBus -> creates pending request.
    const cmd1 = await sendCommand(
      { type: 'user', id: 'u-member' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: { type: 'timesheet', id: 'ts-100', label: 'Week 49' },
          scope: { projectId: 'proj-alpha', label: 'Alpha' },
          scopeRevision: 1,
          approvers: ['u-pm'],
          extraSenderField: 'must-be-stripped',
        }),
      'corr-req-1',
    );

    const created = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-100' }),
    );
    expect(created.status).toBe('pending');
    expect(created.approvers).toEqual(['u-pm']);
    expect(created.requestedBy).toEqual({ type: 'user', id: 'u-member' });
    expect(created.source).toBe('w-test-sender');
    expect(created.sourceEventId).toBe(cmd1.id);

    await until(async () => {
      const row = await senderOutbox.findOne({ _id: cmd1.id });
      return row?.status === 'published' ? row : null;
    });
    const outboxRow = await senderOutbox.findOne({ _id: cmd1.id });
    expect(outboxRow).toMatchObject({
      kind: 'command',
      destination: queue,
      status: 'published',
    });

    const inboxRow = await inbox.findOne({
      _id: `w-manage-approval:${cmd1.id}` as any,
    });
    expect(inboxRow).toMatchObject({
      consumer: 'w-manage-approval',
      eventId: cmd1.id,
      routingKey: 'approval.create_request',
      version: 1,
      source: 'w-test-sender',
    });

    // 2. Duplicate delivery of the exact same command id -> still 1 record, 0 DLQ.
    const dupCommand: RmqCommand = {
      id: created.sourceEventId as string,
      pattern: 'approval.create_request',
      version: 1,
      source: 'w-test-sender',
      target: 'w-manage-approval',
      occurredAt: new Date().toISOString(),
      correlationId: 'corr-req-1',
      actor: { type: 'user', id: 'u-member' },
      data: {
        subject: { type: 'timesheet', id: 'ts-100', label: 'Week 49' },
        scope: { projectId: 'proj-alpha', label: 'Alpha' },
        scopeRevision: 1,
        approvers: ['u-pm'],
      },
    };
    await approvalRabbit.publishCommand(dupCommand, { queue });
    await delay(250);
    expect(await approvals.countDocuments({ 'subject.id': 'ts-100' })).toBe(1);
    expect(await amqpChannel!.get(dlq, { noAck: true })).toBe(false);

    // 3. New command for SAME subject while still pending -> ignored, still 1 pending record.
    const cmdDupSubject = await sendCommand(
      { type: 'user', id: 'u-member' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: { type: 'timesheet', id: 'ts-100', label: 'Week 49' },
          scope: { projectId: 'proj-alpha', label: 'Alpha' },
          scopeRevision: 2,
          approvers: ['u-pm'],
        }),
      'corr-req-dup',
    );
    await until(async () =>
      inbox.findOne({ _id: `w-manage-approval:${cmdDupSubject.id}` as any }),
    );
    expect(await approvals.countDocuments({ 'subject.id': 'ts-100' })).toBe(1);

    // 4. Reject the first request, then send a new command for same subject -> creates round 2!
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
      auto: false,
    });

    await sendCommand(
      { type: 'user', id: 'u-member' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'timesheet',
            id: 'ts-100',
            label: 'Week 49 (resubmitted)',
          },
          scope: { projectId: 'proj-alpha', label: 'Alpha' },
          scopeRevision: 3,
          approvers: ['u-pm'],
        }),
      'corr-req-round2',
    );
    await until(
      async () =>
        (await approvals.countDocuments({ 'subject.id': 'ts-100' })) === 2,
    );
    expect(
      await approvals.countDocuments({
        'subject.id': 'ts-100',
        status: 'pending',
      }),
    ).toBe(1);

    // 5. Empty approvers: [] (no scope) -> visible/decidable only by approvals:decide user.
    await sendCommand(
      { type: 'user', id: 'u-member' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: { type: 'expense', id: 'exp-decide-only', label: 'Flight' },
          approvers: [],
        }),
      'corr-empty-approvers',
    );
    const decideOnlyDoc = await until(async () =>
      approvals.findOne({ 'subject.id': 'exp-decide-only' }),
    );
    expect(decideOnlyDoc.approvers).toEqual([]);
    expect(decideOnlyDoc.status).toBe('pending');
    const pmInboxForEmpty = await rpc<Page<ApprovalRequestView>>(
      'approval.inbox.list',
      gatewayPayload('u-pm', [], { subjectType: 'expense' }),
    );
    expect(pmInboxForEmpty.items).toHaveLength(0);
    const seniorApproved = await rpc<ApprovalRequestView>(
      'approval.approve',
      gatewayPayload('u-senior', [APPROVAL_DECIDE_PERMISSION], {
        id: decideOnlyDoc._id,
      }),
    );
    expect(seniorApproved.status).toBe('approved');
    await nextObservedEvent();
  });

  it('handles reassign arriving BEFORE a lower-revision request and updates existing pending requests only', async () => {
    // 1. Higher-revision reassign (rev 2) arrives FIRST
    await approvalRabbit.publishCommand(
      {
        id: randomUUID(),
        pattern: 'approval.reassign_approvers',
        version: 1,
        source: 'w-resource-management',
        target: 'w-manage-approval',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-re-1',
        actor: { type: 'user', id: 'u-admin' },
        data: {
          scope: { projectId: 'proj-ooo', label: 'OutOfOrder' },
          scopeRevision: 2,
          approvers: ['u-pm-new'],
        },
      },
      { queue },
    );
    await until(async () => scopes.findOne({ _id: 'proj-ooo' as any }));

    // 2. Lower-revision request (rev 1) arrives AFTER with old approvers -> adopts newer u-pm-new!
    await approvalRabbit.publishCommand(
      {
        id: randomUUID(),
        pattern: 'approval.create_request',
        version: 1,
        source: 'w-resource-management',
        target: 'w-manage-approval',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-req-old',
        actor: { type: 'user', id: 'u-member' },
        data: {
          subject: { type: 'timesheet', id: 'ts-ooo', label: 'Old ts' },
          scope: { projectId: 'proj-ooo', label: 'OutOfOrder' },
          scopeRevision: 1,
          approvers: ['u-pm-old'],
        },
      },
      { queue },
    );

    const doc = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-ooo' }),
    );
    expect(doc.approvers).toEqual(['u-pm-new']);
    expect(doc.approversRevision).toBe(2);

    // 3. Stale reassign (rev 1 < stored rev 2) is ignored; rev 3 reassign via CommandBus updates pending request!
    const staleReassignId = randomUUID();
    await approvalRabbit.publishCommand(
      {
        id: staleReassignId,
        pattern: 'approval.reassign_approvers',
        version: 1,
        source: 'w-resource-management',
        target: 'w-manage-approval',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-re-stale',
        actor: { type: 'user', id: 'u-admin' },
        data: {
          scope: { projectId: 'proj-ooo', label: 'OutOfOrder' },
          scopeRevision: 1,
          approvers: ['u-pm-stale'],
        },
      },
      { queue },
    );
    await until(async () =>
      inbox.findOne({ _id: `w-manage-approval:${staleReassignId}` as any }),
    );
    expect((await approvals.findOne({ _id: doc._id }))?.approvers).toEqual([
      'u-pm-new',
    ]);

    await sendCommand(
      { type: 'user', id: 'u-admin' },
      () =>
        new TestReassignApproversCommandCtor({
          scope: { projectId: 'proj-ooo', label: 'OutOfOrder' },
          scopeRevision: 3,
          approvers: ['u-pm-final'],
        }),
      'corr-re-latest',
    );

    await until(async () => {
      const current = await approvals.findOne({ _id: doc._id });
      return current?.approvers?.[0] === 'u-pm-final';
    });
    expect((await approvals.findOne({ _id: doc._id }))?.approversRevision).toBe(
      3,
    );
  }, 15_000);

  it('auto-approves for approver and approvals:decide user (with retry on transient authz error), never for system, and sends invalid data, wrong version, and unregistered pattern to DLQ', async () => {
    // 1. User actor in approvers -> auto-approved + approval_request.approved emitted with preserved correlationId & causationId.
    const selfCmd = await sendCommand(
      { type: 'user', id: 'u-pm' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: { type: 'timesheet', id: 'ts-self-pm', label: 'PM Week' },
          scope: { projectId: 'proj-1', label: 'Core' },
          scopeRevision: 1,
          approvers: ['u-pm'],
        }),
      'corr-self-pm',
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
    expect(selfResult.causationId).toBe(selfCmd.id);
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

    await sendCommand(
      { type: 'user', id: 'u-senior' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'timesheet',
            id: 'ts-senior',
            label: 'Senior Week',
          },
          approvers: ['u-pm'],
        }),
      'corr-senior',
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
    await sendCommand(
      { type: 'system', id: 'w-scheduler' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: { type: 'timesheet', id: 'ts-sys', label: 'Auto Gen' },
          approvers: ['w-scheduler'],
        }),
      'corr-system',
    );
    const sysDoc = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-sys' }),
    );
    expect(sysDoc.status).toBe('pending');
    expect(sysDoc.decision).toBeUndefined();

    // 4a. Malformed command DTO -> NonRetryableError -> DLQ immediately.
    const badDataId = randomUUID();
    await approvalRabbit.publishCommand(
      {
        id: badDataId,
        pattern: 'approval.create_request',
        version: 1,
        source: 'w-bad',
        target: 'w-manage-approval',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-bad-data',
        actor: { type: 'user', id: 'u-member' },
        data: {
          subject: { type: 'timesheet', id: '', label: 'Bad' },
          approvers: ['u-pm'],
        },
      },
      { queue },
    );

    const badDataDlq = await until(async () =>
      amqpChannel!.get(dlq, { noAck: true }),
    );
    expect(JSON.parse(badDataDlq.content.toString()).data.id).toBe(badDataId);
    expect(badDataDlq.properties.headers?.['x-failure-reason']).toBe(
      'non-retryable',
    );
    expect(badDataDlq.properties.headers?.['x-retry-count']).toBe(0);

    // 4b. Wrong command version -> NonRetryableError -> DLQ immediately.
    const wrongVersionId = randomUUID();
    await approvalRabbit.publishCommand(
      {
        id: wrongVersionId,
        pattern: 'approval.create_request',
        version: 2,
        source: 'w-bad',
        target: 'w-manage-approval',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-bad-ver',
        actor: { type: 'user', id: 'u-member' },
        data: {
          subject: { type: 'timesheet', id: 'ts-bad-ver', label: 'Bad Ver' },
          approvers: ['u-pm'],
        },
      },
      { queue },
    );

    const wrongVersionDlq = await until(async () =>
      amqpChannel!.get(dlq, { noAck: true }),
    );
    expect(JSON.parse(wrongVersionDlq.content.toString()).data.id).toBe(
      wrongVersionId,
    );
    expect(wrongVersionDlq.properties.headers?.['x-failure-reason']).toBe(
      'non-retryable',
    );
    expect(wrongVersionDlq.properties.headers?.['x-retry-count']).toBe(0);

    // 4c. Unknown command pattern -> DLQ immediately (invalid-command).
    const unknownPatternId = randomUUID();
    await approvalRabbit.publishCommand(
      {
        id: unknownPatternId,
        pattern: 'approval.unknown_action',
        version: 1,
        source: 'w-bad',
        target: 'w-manage-approval',
        occurredAt: new Date().toISOString(),
        correlationId: 'corr-unknown-pattern',
        actor: { type: 'user', id: 'u-member' },
        data: {
          subject: { type: 'timesheet', id: 'ts-unknown', label: 'Unknown' },
          approvers: ['u-pm'],
        },
      },
      { queue },
    );

    const unknownPatternDlq = await until(async () =>
      amqpChannel!.get(dlq, { noAck: true }),
    );
    expect(JSON.parse(unknownPatternDlq.content.toString()).data.id).toBe(
      unknownPatternId,
    );
    expect(unknownPatternDlq.properties.headers?.['x-failure-reason']).toBe(
      'invalid-command',
    );
    expect(unknownPatternDlq.properties.headers?.['x-retry-count']).toBe(0);

    // 4d. Missing/forbidden/invalid scopeRevision -> NonRetryableError -> DLQ immediately.
    const invalidRevisionCases: Array<{
      pattern: 'approval.create_request' | 'approval.reassign_approvers';
      data: Record<string, unknown>;
    }> = [
      {
        pattern: 'approval.create_request',
        data: {
          subject: { type: 'task', id: 'task-no-rev', label: 'Missing rev' },
          scope: { projectId: 'proj-bad-rev', label: 'Bad Rev' },
          approvers: ['u-pm'],
        },
      },
      {
        pattern: 'approval.create_request',
        data: {
          subject: {
            type: 'timesheet',
            id: 'ts-has-rev',
            label: 'Unscoped rev',
          },
          scopeRevision: 1,
          approvers: ['u-pm'],
        },
      },
      {
        pattern: 'approval.reassign_approvers',
        data: {
          scope: { projectId: 'proj-bad-rev', label: 'Bad Rev' },
          scopeRevision: 0,
          approvers: ['u-pm'],
        },
      },
    ];

    for (const badCase of invalidRevisionCases) {
      const cmdId = randomUUID();
      await approvalRabbit.publishCommand(
        {
          id: cmdId,
          pattern: badCase.pattern,
          version: 1,
          source: 'w-bad',
          target: 'w-manage-approval',
          occurredAt: new Date().toISOString(),
          correlationId: `corr-${cmdId}`,
          actor: { type: 'user', id: 'u-member' },
          data: badCase.data,
        },
        { queue },
      );
      const deadMsg = await until(async () =>
        amqpChannel!.get(dlq, { noAck: true }),
      );
      expect(JSON.parse(deadMsg.content.toString()).data.id).toBe(cmdId);
      expect(deadMsg.properties.headers?.['x-failure-reason']).toBe(
        'non-retryable',
      );
      expect(deadMsg.properties.headers?.['x-retry-count']).toBe(0);
    }
  });

  it('enforces optimistic concurrency on two simultaneous decisions (one wins, one gets 409 ALREADY_DECIDED) and enforces query permissions + keyset pagination', async () => {
    // Create 3 pending requests via CommandBus
    for (let i = 1; i <= 3; i++) {
      await sendCommand(
        { type: 'user', id: 'u-member' },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: i === 3 ? 'expense' : 'timesheet',
              id: `sub-${i}`,
              label: `Item ${i}`,
            },
            scope: { projectId: i === 1 ? 'proj-a' : 'proj-b', label: 'P' },
            scopeRevision: i === 1 ? 1 : i - 1,
            approvers: i === 1 ? ['u-pm-a'] : ['u-pm-b'],
          }),
        `corr-p-${i}`,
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
    // Seed a pending approval request via CommandBus
    await sendCommand(
      { type: 'user', id: 'u-member' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: { type: 'timesheet', id: 'ts-rb', label: 'Rollback Test' },
          approvers: ['u-pm'],
        }),
      'corr-rb-1',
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
        await outbox.countDocuments({
          source: 'w-manage-approval',
          routingKey: 'approval_request.approved',
        }),
      ).toBe(0);
      expect(
        await outbox.countDocuments({
          source: 'w-manage-approval',
          routingKey: 'approval_request.created',
        }),
      ).toBe(1);

      // 2. Auto-approve fails on first outbox write -> rolls back BOTH approval request AND inbox, then retries and succeeds!
      failOutboxOnce = true;
      await sendCommand(
        { type: 'user', id: 'u-pm' },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: 'timesheet',
              id: 'ts-rb-auto',
              label: 'Auto Rollback Retry',
            },
            approvers: ['u-pm'],
          }),
        'corr-rb-auto',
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

      // 3. Pending create fails on first outbox write -> rolls back BOTH approval request AND inbox, then retries and succeeds!
      await drainQueue(createdObserverQueue);
      failOutboxOnce = true;
      await sendCommand(
        { type: 'user', id: 'u-member' },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: 'timesheet',
              id: 'ts-rb-pending',
              label: 'Pending Rollback Retry',
            },
            approvers: ['u-pm'],
          }),
        'corr-rb-pending',
      );

      const pendingRetryDoc = await until(async () =>
        approvals.findOne({ 'subject.id': 'ts-rb-pending' }),
      );
      expect(pendingRetryDoc.status).toBe('pending');
      expect(failOutboxOnce).toBe(false);

      const createdEmitted = await nextCreatedEvent();
      expect(createdEmitted.data).toEqual({
        requestId: pendingRetryDoc._id,
        subject: {
          type: 'timesheet',
          id: 'ts-rb-pending',
          label: 'Pending Rollback Retry',
        },
        requestedBy: { type: 'user', id: 'u-member' },
        approvers: ['u-pm'],
      });
    } finally {
      spy.mockRestore();
    }
  });

  it('orders create_request and reassign_approvers strictly by scopeRevision under equal or skewed (older) occurredAt using production handlers and RPC authorization', async () => {
    const publishCreate = async (params: {
      projectId: string;
      subjectId: string;
      scopeRevision: number;
      occurredAt: string;
      approvers: string[];
      actorId?: string;
    }) => {
      const id = randomUUID();
      await approvalRabbit.publishCommand(
        {
          id,
          pattern: 'approval.create_request',
          version: 1,
          source: 'w-resource-management',
          target: 'w-manage-approval',
          occurredAt: params.occurredAt,
          correlationId: `corr-${id}`,
          actor: { type: 'user', id: params.actorId ?? 'u-member' },
          data: {
            subject: {
              type: 'task',
              id: params.subjectId,
              label: `Task ${params.subjectId}`,
            },
            scope: { projectId: params.projectId, label: 'F1 Project' },
            scopeRevision: params.scopeRevision,
            approvers: params.approvers,
          },
        },
        { queue },
      );
      return id;
    };

    const publishReassign = async (params: {
      projectId: string;
      scopeRevision: number;
      occurredAt: string;
      approvers: string[];
    }) => {
      const id = randomUUID();
      await approvalRabbit.publishCommand(
        {
          id,
          pattern: 'approval.reassign_approvers',
          version: 1,
          source: 'w-resource-management',
          target: 'w-manage-approval',
          occurredAt: params.occurredAt,
          correlationId: `corr-${id}`,
          actor: { type: 'user', id: 'u-admin' },
          data: {
            scope: { projectId: params.projectId, label: 'F1 Project' },
            scopeRevision: params.scopeRevision,
            approvers: params.approvers,
          },
        },
        { queue },
      );
      return id;
    };

    const assertWinnerAndApprove = async (params: {
      requestId: string;
      winnerUserId: string;
      rejectedUsers: Array<{ userId: string; expectedStatus: 403 | 404 }>;
    }) => {
      for (const denied of params.rejectedUsers) {
        const inboxPage = await rpc<Page<ApprovalRequestView>>(
          'approval.inbox.list',
          gatewayPayload(denied.userId, [], { limit: 20 }),
        );
        expect(inboxPage.items.some((i) => i.id === params.requestId)).toBe(
          false,
        );
        await expect(
          rpc(
            'approval.approve',
            gatewayPayload(denied.userId, [], { id: params.requestId }),
          ),
        ).rejects.toMatchObject({ statusCode: denied.expectedStatus });
      }

      const winnerInbox = await rpc<Page<ApprovalRequestView>>(
        'approval.inbox.list',
        gatewayPayload(params.winnerUserId, [], { limit: 20 }),
      );
      expect(winnerInbox.items.some((i) => i.id === params.requestId)).toBe(
        true,
      );
      const approved = await rpc<ApprovalRequestView>(
        'approval.approve',
        gatewayPayload(params.winnerUserId, [], { id: params.requestId }),
      );
      expect(approved.status).toBe('approved');
      await nextObservedEvent();
    };

    const tEqual = '2026-12-09T05:00:00.123Z';

    // 1. Equal occurredAt: create (rev 1) then reassign (rev 2)
    await publishCreate({
      projectId: 'proj-f1-eq1',
      subjectId: 'task-f1-eq1',
      scopeRevision: 1,
      occurredAt: tEqual,
      approvers: ['u-eq1-old'],
    });
    const eq1Init = await until(async () =>
      approvals.findOne({ 'subject.id': 'task-f1-eq1' }),
    );
    await publishReassign({
      projectId: 'proj-f1-eq1',
      scopeRevision: 2,
      occurredAt: tEqual,
      approvers: ['u-eq1-new'],
    });
    const eq1Final = await until(async () => {
      const doc = await approvals.findOne({ _id: eq1Init._id });
      return doc?.approversRevision === 2 ? doc : null;
    });
    expect(eq1Final.approvers).toEqual(['u-eq1-new']);
    expect(await scopes.findOne({ _id: 'proj-f1-eq1' as any })).toMatchObject({
      approvers: ['u-eq1-new'],
      revision: 2,
    });
    await assertWinnerAndApprove({
      requestId: eq1Final._id as unknown as string,
      winnerUserId: 'u-eq1-new',
      rejectedUsers: [{ userId: 'u-eq1-old', expectedStatus: 404 }],
    });

    // 2. Equal occurredAt: reassign (rev 2) arrives FIRST, then create (rev 1, old PM actor) arrives SECOND (no false self-approve!)
    await publishReassign({
      projectId: 'proj-f1-eq2',
      scopeRevision: 2,
      occurredAt: tEqual,
      approvers: ['u-eq2-new'],
    });
    await until(async () => scopes.findOne({ _id: 'proj-f1-eq2' as any }));
    await publishCreate({
      projectId: 'proj-f1-eq2',
      subjectId: 'task-f1-eq2',
      scopeRevision: 1,
      occurredAt: tEqual,
      approvers: ['u-eq2-old'],
      actorId: 'u-eq2-old',
    });
    const eq2Doc = await until(async () =>
      approvals.findOne({ 'subject.id': 'task-f1-eq2' }),
    );
    expect(eq2Doc.status).toBe('pending');
    expect(eq2Doc.decision).toBeUndefined();
    expect(eq2Doc.approvers).toEqual(['u-eq2-new']);
    expect(eq2Doc.approversRevision).toBe(2);
    await assertWinnerAndApprove({
      requestId: eq2Doc._id as unknown as string,
      winnerUserId: 'u-eq2-new',
      rejectedUsers: [{ userId: 'u-eq2-old', expectedStatus: 403 }],
    });

    // 3. Equal occurredAt: consecutive reassigns (rev 1 -> 2 -> 3)
    await publishCreate({
      projectId: 'proj-f1-eq3',
      subjectId: 'task-f1-eq3',
      scopeRevision: 1,
      occurredAt: tEqual,
      approvers: ['u-eq3-1'],
    });
    const eq3Init = await until(async () =>
      approvals.findOne({ 'subject.id': 'task-f1-eq3' }),
    );
    await publishReassign({
      projectId: 'proj-f1-eq3',
      scopeRevision: 2,
      occurredAt: tEqual,
      approvers: ['u-eq3-2'],
    });
    await until(async () => {
      const doc = await approvals.findOne({ _id: eq3Init._id });
      return doc?.approversRevision === 2 ? doc : null;
    });
    await publishReassign({
      projectId: 'proj-f1-eq3',
      scopeRevision: 3,
      occurredAt: tEqual,
      approvers: ['u-eq3-3'],
    });
    const eq3Final = await until(async () => {
      const doc = await approvals.findOne({ _id: eq3Init._id });
      return doc?.approversRevision === 3 ? doc : null;
    });
    expect(eq3Final.approvers).toEqual(['u-eq3-3']);
    expect(await scopes.findOne({ _id: 'proj-f1-eq3' as any })).toMatchObject({
      approvers: ['u-eq3-3'],
      revision: 3,
    });
    await assertWinnerAndApprove({
      requestId: eq3Final._id as unknown as string,
      winnerUserId: 'u-eq3-3',
      rejectedUsers: [
        { userId: 'u-eq3-1', expectedStatus: 404 },
        { userId: 'u-eq3-2', expectedStatus: 404 },
      ],
    });

    const tFuture = '2026-12-09T06:10:00.000Z';
    const tPast = '2026-12-09T05:50:00.000Z';

    // 4. Skewed (older) occurredAt: create (rev 1, tFuture) then reassign (rev 2, tPast)
    await publishCreate({
      projectId: 'proj-f1-sk1',
      subjectId: 'task-f1-sk1',
      scopeRevision: 1,
      occurredAt: tFuture,
      approvers: ['u-sk1-old'],
    });
    const sk1Init = await until(async () =>
      approvals.findOne({ 'subject.id': 'task-f1-sk1' }),
    );
    await publishReassign({
      projectId: 'proj-f1-sk1',
      scopeRevision: 2,
      occurredAt: tPast,
      approvers: ['u-sk1-new'],
    });
    const sk1Final = await until(async () => {
      const doc = await approvals.findOne({ _id: sk1Init._id });
      return doc?.approversRevision === 2 ? doc : null;
    });
    expect(sk1Final.approvers).toEqual(['u-sk1-new']);
    await assertWinnerAndApprove({
      requestId: sk1Final._id as unknown as string,
      winnerUserId: 'u-sk1-new',
      rejectedUsers: [{ userId: 'u-sk1-old', expectedStatus: 404 }],
    });

    // 5. Skewed (older) occurredAt: reassign (rev 2, tPast) arrives FIRST, create (rev 1, tFuture, old PM actor) arrives SECOND
    await publishReassign({
      projectId: 'proj-f1-sk2',
      scopeRevision: 2,
      occurredAt: tPast,
      approvers: ['u-sk2-new'],
    });
    await until(async () => scopes.findOne({ _id: 'proj-f1-sk2' as any }));
    await publishCreate({
      projectId: 'proj-f1-sk2',
      subjectId: 'task-f1-sk2',
      scopeRevision: 1,
      occurredAt: tFuture,
      approvers: ['u-sk2-old'],
      actorId: 'u-sk2-old',
    });
    const sk2Doc = await until(async () =>
      approvals.findOne({ 'subject.id': 'task-f1-sk2' }),
    );
    expect(sk2Doc.status).toBe('pending');
    expect(sk2Doc.approvers).toEqual(['u-sk2-new']);
    expect(sk2Doc.approversRevision).toBe(2);
    await assertWinnerAndApprove({
      requestId: sk2Doc._id as unknown as string,
      winnerUserId: 'u-sk2-new',
      rejectedUsers: [{ userId: 'u-sk2-old', expectedStatus: 403 }],
    });

    // 6. Skewed (older) occurredAt: consecutive reassigns with decreasing timestamps (rev 1 -> 2 -> 3), plus stale rev 2 with far-future timestamp ignored
    await publishCreate({
      projectId: 'proj-f1-sk3',
      subjectId: 'task-f1-sk3',
      scopeRevision: 1,
      occurredAt: '2026-12-09T05:10:00.000Z',
      approvers: ['u-sk3-1'],
    });
    const sk3Init = await until(async () =>
      approvals.findOne({ 'subject.id': 'task-f1-sk3' }),
    );
    await publishReassign({
      projectId: 'proj-f1-sk3',
      scopeRevision: 2,
      occurredAt: '2026-12-09T05:05:00.000Z',
      approvers: ['u-sk3-2'],
    });
    await until(async () => {
      const doc = await approvals.findOne({ _id: sk3Init._id });
      return doc?.approversRevision === 2 ? doc : null;
    });
    await publishReassign({
      projectId: 'proj-f1-sk3',
      scopeRevision: 3,
      occurredAt: '2026-12-09T05:01:00.000Z',
      approvers: ['u-sk3-3'],
    });
    await until(async () => {
      const doc = await approvals.findOne({ _id: sk3Init._id });
      return doc?.approversRevision === 3 ? doc : null;
    });
    const staleSk3CmdId = await publishReassign({
      projectId: 'proj-f1-sk3',
      scopeRevision: 2,
      occurredAt: '2026-12-09T07:00:00.000Z',
      approvers: ['u-sk3-stale'],
    });
    await until(async () =>
      inbox.findOne({ _id: `w-manage-approval:${staleSk3CmdId}` as any }),
    );
    const sk3Final = await approvals.findOne({ _id: sk3Init._id });
    expect(sk3Final?.approvers).toEqual(['u-sk3-3']);
    expect(sk3Final?.approversRevision).toBe(3);
    expect(await scopes.findOne({ _id: 'proj-f1-sk3' as any })).toMatchObject({
      approvers: ['u-sk3-3'],
      revision: 3,
    });
    await assertWinnerAndApprove({
      requestId: sk3Init._id as unknown as string,
      winnerUserId: 'u-sk3-3',
      rejectedUsers: [
        { userId: 'u-sk3-1', expectedStatus: 404 },
        { userId: 'u-sk3-2', expectedStatus: 404 },
        { userId: 'u-sk3-stale', expectedStatus: 404 },
      ],
    });
  }, 30_000);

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

    // --- Order A: Request starts & reads/locks scope first, pauses before insert; Reassign runs concurrently ---
    {
      const projectId = `proj-race-a-${randomUUID().slice(0, 6)}`;
      const subjectId = `ts-race-a-${randomUUID().slice(0, 6)}`;
      await scopes.insertOne({
        _id: projectId as any,
        approvers: ['u-pm-old'],
        revision: 1,
      });

      const requestReadScope = deferred();
      const releaseRequest = deferred();
      let requestAttempts = 0;
      let reassignWriteConflicts = 0;

      const noopEvents: ApprovalEventPublisherPort = {
        publishCreated: jest.fn(),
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
        kind: 'create_request',
        sourceEventId: randomUUID(),
        source: 'w-resource-management',
        actor: { type: 'user', id: 'u-member' },
        subject: { type: 'timesheet', id: subjectId, label: 'Race A' },
        scope: { projectId, label: 'Race A Proj' },
        scopeRevision: 2,
        approvers: ['u-pm-old'],
      });

      const reassignCmd = new IngestApprovalCommand({
        kind: 'reassign_approvers',
        scope: { projectId, label: 'Race A Proj' },
        scopeRevision: 3,
        approvers: ['u-pm-new'],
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
      expect(storedScope?.revision).toBe(3);
      expect(storedReq?.status).toBe('pending');
      expect(storedReq?.approvers).toEqual(['u-pm-new']);
      expect(storedReq).not.toBeNull();
      expect(storedReq!.approversRevision).toBe(3);
      expect(reassignWriteConflicts).toBeGreaterThanOrEqual(1);
    }

    // --- Order B: Reassign writes new scope first, pauses before updateMany/commit; Request runs concurrently ---
    {
      const projectId = `proj-race-b-${randomUUID().slice(0, 6)}`;
      const subjectId = `ts-race-b-${randomUUID().slice(0, 6)}`;
      await scopes.insertOne({
        _id: projectId as any,
        approvers: ['u-pm-old'],
        revision: 1,
      });

      const reassignWroteScope = deferred();
      const releaseReassign = deferred();
      const reassignCommitted = deferred();
      let reassignAttempts = 0;
      let requestAttempts = 0;
      let requestWriteConflicts = 0;

      const noopEvents: ApprovalEventPublisherPort = {
        publishCreated: jest.fn(),
        publishApproved: jest.fn(),
        publishRejected: jest.fn(),
      };

      const instrumentedReassignRequests: ApprovalRequestRepositoryPort = {
        ...realRequests,
        findById: realRequests.findById.bind(realRequests),
        findPendingBySubject:
          realRequests.findPendingBySubject.bind(realRequests),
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
        kind: 'reassign_approvers',
        scope: { projectId, label: 'Race B Proj' },
        scopeRevision: 3,
        approvers: ['u-pm-new'],
      });

      const requestCmd = new IngestApprovalCommand({
        kind: 'create_request',
        sourceEventId: randomUUID(),
        source: 'w-resource-management',
        actor: { type: 'user', id: 'u-member' },
        subject: { type: 'timesheet', id: subjectId, label: 'Race B' },
        scope: { projectId, label: 'Race B Proj' },
        scopeRevision: 2,
        approvers: ['u-pm-old'],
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
      expect(storedScope?.revision).toBe(3);
      expect(storedReq?.status).toBe('pending');
      expect(storedReq?.approvers).toEqual(['u-pm-new']);
      expect(storedReq).not.toBeNull();
      expect(storedReq!.approversRevision).toBe(3);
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

      const publishedCreated = jest.fn();
      const publishedApproved = jest.fn();
      const eventsSpy: ApprovalEventPublisherPort = {
        publishCreated: publishedCreated,
        publishApproved: publishedApproved,
        publishRejected: jest.fn(),
      };

      const instrumentedReassignRequests: ApprovalRequestRepositoryPort = {
        ...realRequests,
        findById: realRequests.findById.bind(realRequests),
        findPendingBySubject:
          realRequests.findPendingBySubject.bind(realRequests),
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
        findPendingBySubject:
          realRequests.findPendingBySubject.bind(realRequests),
        decideIfPending: realRequests.decideIfPending.bind(realRequests),
        reassignPendingByScope:
          realRequests.reassignPendingByScope.bind(realRequests),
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
        kind: 'reassign_approvers',
        scope: { projectId, label: 'Brand New Proj' },
        scopeRevision: 2,
        approvers: ['u-pm-new'],
      });

      const requestCmd = new IngestApprovalCommand({
        kind: 'create_request',
        sourceEventId: randomUUID(),
        source: 'w-resource-management',
        actor: { type: 'user', id: 'u-pm-old' },
        subject: { type: 'timesheet', id: subjectId, label: 'Old PM Req' },
        scope: { projectId, label: 'Brand New Proj' },
        scopeRevision: 1,
        approvers: ['u-pm-old'],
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
      expect(storedReq!.approversRevision).toBe(2);
      expect(publishedApproved).not.toHaveBeenCalled();
      expect(publishedCreated).toHaveBeenCalledWith(
        expect.objectContaining({ approvers: ['u-pm-new'] }),
      );
      expect(requestWriteConflicts).toBeGreaterThanOrEqual(1);
    }
  }, 30_000);

  it('commits and relays approval_request.created only for pending creations and rolls back doc + outbox together on beforeCommit abort', async () => {
    // 1. Scoped pending creation commits and relays approval_request.created with activity + correlationId + causationId
    const scopedCmd = await sendCommand(
      { type: 'user', id: 'u-member' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'task',
            id: 'task-created-1',
            label: 'Ship notifications',
          },
          scope: { projectId: 'proj-created-1', label: 'Notifications' },
          scopeRevision: 1,
          approvers: ['u-pm'],
        }),
      'corr-created-scoped',
    );
    const scopedDoc = await until(async () =>
      approvals.findOne({ 'subject.id': 'task-created-1' }),
    );
    const scopedEvt = await nextCreatedEvent();
    expect(scopedEvt).toMatchObject({
      type: 'approval_request',
      action: 'created',
      version: 1,
      source: 'w-manage-approval',
      correlationId: 'corr-created-scoped',
      causationId: scopedCmd.id,
      actor: { type: 'user', id: 'u-member' },
      activity: {
        target: {
          type: 'task',
          id: 'task-created-1',
          label: 'Ship notifications',
        },
        scope: { projectId: 'proj-created-1', label: 'Notifications' },
      },
      data: {
        requestId: scopedDoc._id,
        subject: {
          type: 'task',
          id: 'task-created-1',
          label: 'Ship notifications',
        },
        scope: { projectId: 'proj-created-1', label: 'Notifications' },
        requestedBy: { type: 'user', id: 'u-member' },
        approvers: ['u-pm'],
      },
    });

    // 2. Unscoped empty approvers + system actor -> emits approval_request.created without scope
    await sendCommand(
      { type: 'system', id: 'w-scheduler' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'timesheet',
            id: 'ts-created-empty',
            label: 'Empty approvers',
          },
          approvers: [],
        }),
      'corr-created-empty',
    );
    const emptyDoc = await until(async () =>
      approvals.findOne({ 'subject.id': 'ts-created-empty' }),
    );
    const emptyEvt = await nextCreatedEvent();
    expect(emptyEvt.activity).toEqual({
      target: {
        type: 'timesheet',
        id: 'ts-created-empty',
        label: 'Empty approvers',
      },
    });
    expect(emptyEvt.data).toEqual({
      requestId: emptyDoc._id,
      subject: {
        type: 'timesheet',
        id: 'ts-created-empty',
        label: 'Empty approvers',
      },
      requestedBy: { type: 'system', id: 'w-scheduler' },
      approvers: [],
    });
    expect(emptyEvt.data).not.toHaveProperty('scope');

    // 3. Duplicate pending subject & reassign_approvers do NOT emit approval_request.created
    const dupCmd = await sendCommand(
      { type: 'user', id: 'u-member' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'task',
            id: 'task-created-1',
            label: 'Ship notifications',
          },
          scope: { projectId: 'proj-created-1', label: 'Notifications' },
          scopeRevision: 2,
          approvers: ['u-pm'],
        }),
      'corr-created-dup',
    );
    await until(async () =>
      inbox.findOne({ _id: `w-manage-approval:${dupCmd.id}` as any }),
    );
    const reassignCmd = await sendCommand(
      { type: 'user', id: 'u-admin' },
      () =>
        new TestReassignApproversCommandCtor({
          scope: { projectId: 'proj-created-1', label: 'Notifications' },
          scopeRevision: 3,
          approvers: ['u-pm-2'],
        }),
      'corr-created-reassign',
    );
    await until(async () =>
      inbox.findOne({ _id: `w-manage-approval:${reassignCmd.id}` as any }),
    );
    expect(
      await outbox.countDocuments({ routingKey: 'approval_request.created' }),
    ).toBe(2);

    // 4. Auto-approved (approver & approvals:decide) emit approval_request.approved ONLY, never approval_request.created
    await sendCommand(
      { type: 'user', id: 'u-pm' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: { type: 'timesheet', id: 'ts-auto-1', label: 'PM self' },
          approvers: ['u-pm'],
        }),
      'corr-auto-1',
    );
    await nextObservedEvent();

    allowedDecideUsers.add('u-senior');
    await sendCommand(
      { type: 'user', id: 'u-senior' },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'timesheet',
            id: 'ts-auto-2',
            label: 'Senior self',
          },
          approvers: ['u-pm'],
        }),
      'corr-auto-2',
    );
    await nextObservedEvent();
    await delay(200);
    expect(
      await outbox.countDocuments({ routingKey: 'approval_request.created' }),
    ).toBe(2);
    expect(
      await amqpChannel!.get(createdObserverQueue, { noAck: true }),
    ).toBe(false);

    // 5. Real Mongo rollback: beforeCommit failure leaves neither approval_requests doc nor event_outbox row
    const approvalUow = approvalApp!.get(UnitOfWork);
    const ingestHandler = approvalApp!.get(IngestApprovalHandler);
    await expect(
      RequestContext.run(
        { requestId: 'corr-created-rb', actor: { type: 'user', id: 'u-member' } },
        () =>
          approvalUow.run(async () => {
            await ingestHandler.execute(
              new IngestApprovalCommand({
                kind: 'create_request',
                sourceEventId: randomUUID(),
                source: 'w-resource-management',
                actor: { type: 'user', id: 'u-member' },
                subject: {
                  type: 'timesheet',
                  id: 'ts-rb-created-abort',
                  label: 'Should rollback',
                },
                approvers: ['u-pm'],
              }),
            );
            const session = approvalUow.currentSession();
            expect(
              await approvals.findOne(
                { 'subject.id': 'ts-rb-created-abort' },
                { session },
              ),
            ).not.toBeNull();
            approvalUow.beforeCommit(async () => {
              expect(
                await outbox.countDocuments(
                  { routingKey: 'approval_request.created' },
                  { session },
                ),
              ).toBe(3);
              throw new Error('simulated beforeCommit rollback');
            });
          }),
      ),
    ).rejects.toThrow('simulated beforeCommit rollback');

    expect(
      await approvals.findOne({ 'subject.id': 'ts-rb-created-abort' }),
    ).toBeNull();
    expect(
      await outbox.countDocuments({ routingKey: 'approval_request.created' }),
    ).toBe(2);
  });
  describe('configurable pre-approval check', () => {
    const subjectType = 'precheck-demo';

    async function seed(subjectId: string, mode?: StubMode): Promise<string> {
      if (mode) precheckModes.set(subjectId, mode);
      await sendCommand(
        { type: 'user', id: 'u-member' },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: { type: subjectType, id: subjectId, label: subjectId },
            scope: { projectId: `proj-${subjectId}`, label: 'P' },
            scopeRevision: 1,
            approvers: ['u-pm-1', 'u-pm-2'],
          }),
        `corr-${subjectId}`,
      );
      const doc = await until(() =>
        approvals.findOne({ 'subject.id': subjectId }),
      );
      return String(doc._id);
    }

    const approve = (user: string, id: string) =>
      rpc<ApprovalRequestView>(
        'approval.approve',
        gatewayPayload(user, [], { id }),
      );

    it('allowed: commits and sends the contract payload with a system actor', async () => {
      const id = await seed('pc-allow');
      const view = await approve('u-pm-1', id);
      expect(view.status).toBe('approved');
      expect(precheckCalls).toHaveLength(1);
      expect(precheckCalls[0]).toMatchObject({
        requestId: id,
        subject: { type: subjectType, id: 'pc-allow' },
        deciderId: 'u-pm-1',
        user: { sub: 'system:w-manage-approval' },
      });
      expect(precheckReservations.get(id)).toBe('u-pm-1');
    });

    it('denied: 409 APPROVAL_PRECHECK_REJECTED with fixed reason, bounded details, nothing committed; reject skips the check', async () => {
      const id = await seed('pc-deny', 'deny');
      await expect(approve('u-pm-1', id)).rejects.toMatchObject({
        statusCode: 409,
        code: 'APPROVAL_PRECHECK_REJECTED',
        details: { reason: 'BUDGET_EXCEEDED', details: { overMinutes: 45 } },
      });
      const stored = await approvals.findOne({ _id: id as never });
      expect(stored?.status).toBe('pending');
      expect(await outbox.countDocuments({})).toBe(
        await outbox.countDocuments({ routingKey: 'approval_request.created' }),
      );

      const callsBefore = precheckCalls.length;
      const rejected = await rpc<ApprovalRequestView>(
        'approval.reject',
        gatewayPayload('u-pm-1', [], { id, note: 'over budget' }),
      );
      expect(rejected.status).toBe('rejected');
      expect(precheckCalls).toHaveLength(callsBefore);
    });

    it('timeout: 503 DEPENDENCY_UNAVAILABLE (retryable), request stays pending, then succeeds once callee recovers', async () => {
      const id = await seed('pc-hang', 'hang');
      await expect(approve('u-pm-1', id)).rejects.toMatchObject({
        statusCode: 503,
        code: 'DEPENDENCY_UNAVAILABLE',
        details: { retryable: true },
      });
      expect(precheckCalls).toHaveLength(2); // first attempt + 1 retry
      expect((await approvals.findOne({ _id: id as never }))?.status).toBe(
        'pending',
      );

      precheckModes.set('pc-hang', 'allow');
      expect((await approve('u-pm-1', id)).status).toBe('approved');
    }, 30_000);

    it('idempotent retry: transient callee failure is retried and reserves exactly once', async () => {
      const id = await seed('pc-flaky', 'flaky');
      const view = await approve('u-pm-1', id);
      expect(view.status).toBe('approved');
      expect(precheckCalls).toHaveLength(2);
      expect(precheckReservations.size).toBe(1);
    });

    it('two deciders approving at once: one decision (409 ALREADY_DECIDED for the loser), reservation keyed by requestId stays single', async () => {
      const id = await seed('pc-race');
      const results = await Promise.allSettled([
        approve('u-pm-1', id),
        approve('u-pm-2', id),
      ]);
      const ok = results.filter((r) => r.status === 'fulfilled');
      const failed = results.filter(
        (r): r is PromiseRejectedResult => r.status === 'rejected',
      );
      expect(ok).toHaveLength(1);
      expect(failed).toHaveLength(1);
      expect(failed[0].reason).toMatchObject({
        statusCode: 409,
        code: 'ALREADY_DECIDED',
      });
      expect(precheckReservations.size).toBe(1);
      expect(
        await approvals.countDocuments({ 'subject.id': 'pc-race', status: 'approved' }),
      ).toBe(1);
    });

    it('approval.requests.status: allows configured callers only, returning pending/approved/rejected/not_found and refusing humans and unlisted services', async () => {
      const pendingId = await seed('pc-status-pending');
      const approvedId = await seed('pc-status-approved');
      const rejectedId = await seed('pc-status-rejected');

      await approve('u-pm-1', approvedId);
      await rpc<ApprovalRequestView>(
        'approval.reject',
        gatewayPayload('u-pm-1', [], { id: rejectedId, note: 'nope' }),
      );

      for (const unauthorizedSub of [
        'u-pm-1',
        'u-outsider',
        'system:unconfigured-service',
      ]) {
        await expect(
          rpc('approval.requests.status', {
            requestId: pendingId,
            user: {
              sub: unauthorizedSub,
              iss: 'http://localhost:8081/realms/pm',
              permissions: [APPROVAL_READ_ALL_PERMISSION, APPROVAL_DECIDE_PERMISSION],
            },
          }),
        ).rejects.toMatchObject({ statusCode: 403, code: 'FORBIDDEN' });
      }

      const systemCall = (requestId: string) =>
        rpc<{ status: string }>('approval.requests.status', {
          requestId,
          user: {
            sub: 'system:status-reader',
            iss: 'w-status-reader',
            permissions: [],
          },
        });

      await expect(systemCall(pendingId)).resolves.toEqual({ status: 'pending' });
      await expect(systemCall(approvedId)).resolves.toEqual({ status: 'approved' });
      await expect(systemCall(rejectedId)).resolves.toEqual({ status: 'rejected' });
      await expect(systemCall(randomUUID())).resolves.toEqual({
        status: 'not_found',
      });
    });

    it('approval.requests.listPending: enforces APPROVAL_PENDING_CALLERS, filters pending only + subjectType, strips internal fields, and paginates up to 500', async () => {
      const sendPendingSeed = async (
        type: string,
        id: string,
        label: string,
        scope?: { projectId: string; label: string },
      ): Promise<string> => {
        await sendCommand(
          { type: 'user', id: 'u-member' },
          () =>
            new TestCreateApprovalRequestCommandCtor({
              subject: { type, id, label },
              ...(scope ? { scope, scopeRevision: 1 } : {}),
              approvers: ['u-pm-1'],
            }),
          `corr-${id}`,
        );
        const doc = await until(() => approvals.findOne({ 'subject.id': id }));
        return String(doc._id);
      };

      const pendingTs1 = await sendPendingSeed(
        'timesheet',
        'lp-ts-1',
        'Week 49',
        { projectId: 'proj-lp-1', label: 'Alpha' },
      );
      const pendingTs2 = await sendPendingSeed(
        'timesheet',
        'lp-ts-2',
        'Week 50',
        { projectId: 'proj-lp-1', label: 'Alpha' },
      );
      const pendingTs3 = await sendPendingSeed(
        'timesheet',
        'lp-ts-3',
        'Week 51',
        { projectId: 'proj-lp-1', label: 'Alpha' },
      );
      const pendingExpense = await sendPendingSeed(
        'expense',
        'lp-exp-1',
        'Travel',
      );
      const decidedApproved = await sendPendingSeed(
        'timesheet',
        'lp-ts-approved',
        'Approved Week',
        { projectId: 'proj-lp-1', label: 'Alpha' },
      );
      const decidedRejected = await sendPendingSeed(
        'timesheet',
        'lp-ts-rejected',
        'Rejected Week',
        { projectId: 'proj-lp-1', label: 'Alpha' },
      );

      await approve('u-pm-1', decidedApproved);
      await rpc<ApprovalRequestView>(
        'approval.reject',
        gatewayPayload('u-pm-1', [], { id: decidedRejected, note: 'reject' }),
      );

      await expect(
        firstValueFrom(
          rpcClient!.send('approval.requests.listPending', {}),
        ),
      ).rejects.toMatchObject({ statusCode: 401, code: 'UNAUTHENTICATED' });

      for (const unauthorizedSub of [
        'u-pm-1',
        'system:status-reader',
        'system:unlisted',
      ]) {
        await expect(
          rpc('approval.requests.listPending', {
            user: {
              sub: unauthorizedSub,
              iss: 'http://localhost:8081/realms/pm',
              permissions: [
                APPROVAL_READ_ALL_PERMISSION,
                APPROVAL_DECIDE_PERMISSION,
              ],
            },
          }),
        ).rejects.toMatchObject({ statusCode: 403, code: 'FORBIDDEN' });
      }

      const listPendingRpc = (fields: Record<string, unknown> = {}) =>
        rpc<Page<PendingApprovalRequestView>>('approval.requests.listPending', {
          ...fields,
          user: {
            sub: 'system:w-dashboard',
            iss: 'w-dashboard',
            permissions: [],
          },
        });

      const allPending = await listPendingRpc();
      const allIds = allPending.items.map((item) => item.id);
      expect(allIds).toEqual(
        expect.arrayContaining([
          pendingTs1,
          pendingTs2,
          pendingTs3,
          pendingExpense,
        ]),
      );
      expect(allIds).not.toContain(decidedApproved);
      expect(allIds).not.toContain(decidedRejected);

      const scopedItem = allPending.items.find((item) => item.id === pendingTs1)!;
      expect(Object.keys(scopedItem).sort()).toEqual([
        'approvers',
        'createdAt',
        'id',
        'scope',
        'subject',
      ]);
      expect(scopedItem).toMatchObject({
        id: pendingTs1,
        subject: { type: 'timesheet', id: 'lp-ts-1', label: 'Week 49' },
        scope: { projectId: 'proj-lp-1', label: 'Alpha' },
        approvers: ['u-pm-1'],
      });

      const unscopedItem = allPending.items.find(
        (item) => item.id === pendingExpense,
      )!;
      expect(Object.keys(unscopedItem).sort()).toEqual([
        'approvers',
        'createdAt',
        'id',
        'subject',
      ]);

      const page1 = await listPendingRpc({
        subjectType: 'timesheet',
        limit: 2,
      });
      expect(page1.items).toHaveLength(2);
      expect(page1.items.every((item) => item.subject.type === 'timesheet')).toBe(
        true,
      );
      expect(page1.pageInfo.hasNext).toBe(true);
      expect(page1.pageInfo.nextCursor).toBeTruthy();

      const page2 = await listPendingRpc({
        subjectType: 'timesheet',
        limit: 2,
        cursor: page1.pageInfo.nextCursor!,
      });
      expect(page2.items).toHaveLength(1);
      expect(page2.pageInfo.hasNext).toBe(false);
      expect(page2.pageInfo.nextCursor).toBeNull();
      expect(
        new Set([...page1.items, ...page2.items].map((item) => item.id)),
      ).toEqual(new Set([pendingTs1, pendingTs2, pendingTs3]));

      const maxLimitPage = await listPendingRpc({ limit: 500 });
      expect(maxLimitPage.pageInfo.limit).toBe(500);
      await expect(listPendingRpc({ limit: 501 })).rejects.toMatchObject({
        statusCode: 400,
      });
    });

    it('subject types without a configured check approve exactly as before (no RPC)', async () => {
      await sendCommand(
        { type: 'user', id: 'u-member' },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: { type: 'expense', id: 'pc-none', label: 'x' },
            scope: { projectId: 'proj-pc-none', label: 'P' },
            scopeRevision: 1,
            approvers: ['u-pm-1'],
          }),
        'corr-pc-none',
      );
      const doc = await until(() => approvals.findOne({ 'subject.id': 'pc-none' }));
      expect((await approve('u-pm-1', String(doc._id))).status).toBe('approved');
      expect(precheckCalls).toHaveLength(0);
    });
  });
});
