import 'reflect-metadata';
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { createSign, generateKeyPairSync, randomUUID } from 'node:crypto';
import {
  createServer as createHttpServer,
  type Server as HttpServer,
} from 'node:http';
import { createRequire } from 'node:module';
import { createServer as createNetServer } from 'node:net';
import * as path from 'node:path';
import { Module, type INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule } from '@nestjs/cqrs';
import * as amqp from 'amqplib';
import { Type } from 'class-transformer';
import {
  ArrayMaxSize,
  ArrayUnique,
  IsArray,
  IsDefined,
  IsInt,
  IsObject,
  IsString,
  Matches,
  MaxLength,
  Min,
  ValidateIf,
  ValidateNested,
  registerDecorator,
  type ValidationArguments,
} from 'class-validator';
import { createConnection, type Collection, type Connection } from 'mongoose';
import { RequestContext, type EventActor } from '@lib-infrastructure/core';
import { DatabaseModule, UnitOfWork } from '@lib-infrastructure/database';
import {
  startMongoReplicaSet,
  withDatabaseName,
  type MongoReplicaSetHandle,
} from '@lib-infrastructure/database/testing';
import {
  BaseCommand,
  CommandBus,
  CommandPublishModule,
  EventPublishModule,
  INBOX_COLLECTION,
  OutgoingCommand,
  resetDecoratedIntegrationEvents,
  resetDecoratedOutgoingCommands,
  type CommandEnvelope,
  type EventEnvelope,
} from '@lib-infrastructure/events';
import type { Page } from '@lib-infrastructure/pagination';
import {
  RabbitMQModule,
  RabbitMQService,
  type RmqCommand,
} from '@lib-infrastructure/rabbitmq';
import {
  MAX_APPROVAL_APPROVERS,
  MAX_APPROVAL_LABEL_LENGTH,
  type ApprovalRequestView,
} from '../src/domain/models/approval-request';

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
  timeoutMs = 20_000,
  label = 'condition',
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      const result = await fn();
      if (result) return result;
    } catch (error) {
      lastErr = error;
    }
    await delay(50);
  }
  const detail =
    lastErr instanceof Error ? ` (last error: ${lastErr.message})` : '';
  throw new Error(`Condition "${label}" not reached before deadline${detail}`);
}

function spawnNodeService(
  entryPath: string,
  env: Record<string, string>,
): { proc: ChildProcess; logs: string[] } {
  const logs: string[] = [];
  const proc = spawn(process.execPath, [entryPath], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  proc.stdout?.on('data', (chunk) => logs.push(String(chunk)));
  proc.stderr?.on('data', (chunk) => logs.push(String(chunk)));
  return { proc, logs };
}

async function stopProcess(proc: ChildProcess | undefined): Promise<void> {
  if (!proc || proc.exitCode !== null) return;
  proc.kill('SIGTERM');
  await Promise.race([
    new Promise<void>((resolve) => proc.once('exit', () => resolve())),
    delay(5_000),
  ]);
  if (proc.exitCode === null) {
    proc.kill('SIGKILL');
  }
}

/** Local RS256 OIDC/JWKS server so api-gateway runs real JwtAuthenticator verification. */
async function startLocalJwksServer() {
  const { privateKey, publicKey } = generateKeyPairSync('rsa', {
    modulusLength: 2048,
  });
  const kid = `ap4-e2e-${randomUUID().slice(0, 8)}`;
  const jwk = {
    ...(publicKey.export({ format: 'jwk' }) as Record<string, unknown>),
    kid,
    use: 'sig',
    alg: 'RS256',
  };
  const jwksPayload = JSON.stringify({ keys: [jwk] });
  const server: HttpServer = createHttpServer((req, res) => {
    const url = req.url ?? '';
    if (url === '/realms/e2e/protocol/openid-connect/certs') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(jwksPayload);
      return;
    }
    if (url === '/realms/e2e/protocol/openid-connect/token') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          access_token: 'local-service-token',
          token_type: 'Bearer',
          expires_in: 3600,
        }),
      );
      return;
    }
    const userMatch = url.match(/^\/admin\/realms\/e2e\/users\/([^/?]+)$/);
    if (userMatch) {
      const id = decodeURIComponent(userMatch[1]);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ id, username: id, enabled: true }));
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as { port: number };
  const baseUrl = `http://127.0.0.1:${port}`;
  const issuer = `${baseUrl}/realms/e2e`;

  const signToken = (sub: string) => {
    const now = Math.floor(Date.now() / 1000);
    const header = Buffer.from(
      JSON.stringify({ alg: 'RS256', typ: 'JWT', kid }),
    ).toString('base64url');
    const payload = Buffer.from(
      JSON.stringify({
        iss: issuer,
        aud: 'w-identity',
        sub,
        typ: 'Bearer',
        iat: now,
        exp: now + 3600,
      }),
    ).toString('base64url');
    const signer = createSign('RSA-SHA256');
    signer.update(`${header}.${payload}`);
    const signature = signer.sign(privateKey).toString('base64url');
    return `${header}.${payload}.${signature}`;
  };

  const close = () =>
    new Promise<void>((resolve) => {
      server.closeAllConnections?.();
      server.close(() => resolve());
    });

  return { baseUrl, issuer, signToken, close };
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

type ActorKey = 'admin' | 'senior' | 'pm' | 'pm2' | 'creator' | 'outsider';

describe('w-manage-approval E2E (8 mandatory scenarios via real api-gateway + w-authorization + service-discovery + Mongo rs0 + RabbitMQ)', () => {
  const savedEnv = { ...process.env };
  const workspaceApps = path.resolve(__dirname, '../..');
  const gatewayRequire = createRequire(
    path.join(workspaceApps, 'api-gateway/package.json'),
  );

  const suffix = randomUUID().slice(0, 8);
  const prefix = process.env.TEST_CONTAINER_PREFIX?.trim() || 'ap4';
  const tag = `${prefix}-${suffix}`;
  const exchange = `pm.events.${tag}`;
  const approvalQueue = `w-manage-approval.${tag}`;
  const approvalDlq = `${approvalQueue}.dlq`;
  const senderQueue = `w-test-sender.${tag}`;
  const observerQueue = `ap4-observer.${tag}`;
  const approvalCollection = `approval_requests_${tag}`;
  const scopeCollection = `approval_scope_approvers_${tag}`;

  const actorIds: Record<ActorKey, string> = {
    admin: randomUUID(),
    senior: randomUUID(),
    pm: randomUUID(),
    pm2: randomUUID(),
    creator: randomUUID(),
    outsider: randomUUID(),
  };

  const tokens: Record<ActorKey, string> = {
    admin: '',
    senior: '',
    pm: '',
    pm2: '',
    creator: '',
    outsider: '',
  };

  let mongoHandle: MongoReplicaSetHandle | undefined;
  let rabbitContainer: string | undefined;
  let amqpConn: amqp.ChannelModel | undefined;
  let amqpChannel: amqp.Channel | undefined;
  let workerMongoConn: Connection | undefined;
  let jwks: Awaited<ReturnType<typeof startLocalJwksServer>> | undefined;

  let discoveryProc: ChildProcess | undefined;
  let authzProc: ChildProcess | undefined;
  let approvalProc: ChildProcess | undefined;
  let discoveryLogs: string[] = [];
  let authzLogs: string[] = [];
  let approvalLogs: string[] = [];

  let gatewayRuntime: any;
  let gatewayHttp: any;

  let publisherApp: INestApplication | undefined;
  let pubUow: UnitOfWork;
  let pubCommandBus: CommandBus;
  let pubRabbit: RabbitMQService;

  let approvalsCol: Collection;
  let scopesCol: Collection;
  let inboxCol: Collection;

  let TestCreateApprovalRequestCommandCtor: new (data: {
    subject: { type: string; id: string; label: string };
    scope?: { projectId: string; label: string };
    scopeRevision?: number;
    approvers: string[];
  }) => BaseCommand<any>;
  let TestReassignApproversCommandCtor: new (data: {
    scope: { projectId: string; label: string };
    scopeRevision: number;
    approvers: string[];
  }) => BaseCommand<any>;

  async function httpRequest<T = any>(
    method: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE',
    url: string,
    actor: ActorKey,
    payload?: unknown,
    requestId = `req-${randomUUID()}`,
  ): Promise<{ statusCode: number; body: T; requestId: string }> {
    const res = await gatewayHttp.inject({
      method,
      url,
      headers: {
        authorization: `Bearer ${tokens[actor]}`,
        'x-request-id': requestId,
      },
      ...(payload === undefined ? {} : { payload }),
    });
    const body = res.statusCode === 204 || !res.body ? undefined : res.json();
    return { statusCode: res.statusCode, body, requestId };
  }

  async function sendViaOutbox(
    actor: EventActor,
    buildCommand: () => BaseCommand<any>,
    requestId = `pub-${randomUUID()}`,
  ): Promise<void> {
    await RequestContext.run({ requestId, actor }, () =>
      pubUow.run(async () => {
        pubCommandBus.send(buildCommand());
      }),
    );
  }

  async function drainQueue(queueName: string): Promise<EventEnvelope[]> {
    const items: EventEnvelope[] = [];
    while (true) {
      const msg = await amqpChannel!.get(queueName, { noAck: true });
      if (!msg) break;
      const parsed = JSON.parse(msg.content.toString('utf8')) as {
        pattern?: string;
        data?: EventEnvelope;
      } & EventEnvelope;
      items.push(
        (parsed.pattern && parsed.data ? parsed.data : parsed) as EventEnvelope,
      );
    }
    return items;
  }

  async function nextObservedEvent(
    timeoutMs = 15_000,
  ): Promise<EventEnvelope<any>> {
    return until(
      async () => {
        const msg = await amqpChannel!.get(observerQueue, { noAck: true });
        if (!msg) return null;
        const parsed = JSON.parse(msg.content.toString('utf8')) as {
          pattern?: string;
          data?: EventEnvelope;
        } & EventEnvelope;
        return (
          parsed.pattern && parsed.data ? parsed.data : parsed
        ) as EventEnvelope<any>;
      },
      timeoutMs,
      'next approval_request.* event on observerQueue',
    );
  }

  function formatServiceDiagnostics(): string {
    return [
      `[service-discovery]\n${discoveryLogs.join('')}`,
      `[w-authorization]\n${authzLogs.join('')}`,
      `[w-manage-approval]\n${approvalLogs.join('')}`,
    ].join('\n---\n');
  }

  beforeAll(async () => {
    try {
      // 1. Isolated MongoDB replica set container with ap4- prefix
      mongoHandle = await startMongoReplicaSet({ label: tag });
      try {
        docker('rename', mongoHandle.containerId, `${tag}-mongo`);
      } catch {
        // Keep original container name if rename fails
      }
      const authzMongoUri = withDatabaseName(
        mongoHandle.uri,
        `approval_e2e_authz_${suffix}`,
      );
      const workerMongoUri = withDatabaseName(
        mongoHandle.uri,
        `approval_e2e_worker_${suffix}`,
      );
      const publisherMongoUri = withDatabaseName(
        mongoHandle.uri,
        `approval_e2e_pub_${suffix}`,
      );

      // 2. Isolated RabbitMQ container with ap4- prefix and ephemeral port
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

      const rmqDeadline = Date.now() + 90_000;
      while (true) {
        try {
          const conn = await amqp.connect(rabbitUri, { timeout: 2000 });
          await conn.close();
          break;
        } catch (error) {
          if (Date.now() >= rmqDeadline) {
            throw new Error(`RabbitMQ did not become ready: ${error}`);
          }
          await delay(500);
        }
      }

      amqpConn = await amqp.connect(rabbitUri);
      amqpConn.on('error', () => undefined);
      amqpChannel = await amqpConn.createChannel();
      amqpChannel.on('error', () => undefined);
      await amqpChannel.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel.assertQueue(observerQueue, { durable: false });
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

      workerMongoConn = await createConnection(workerMongoUri).asPromise();
      approvalsCol = workerMongoConn.db!.collection(approvalCollection);
      scopesCol = workerMongoConn.db!.collection(scopeCollection);
      inboxCol = workerMongoConn.db!.collection(INBOX_COLLECTION);

      // 3. Local RS256 OIDC/JWKS server + signed JWTs
      jwks = await startLocalJwksServer();
      for (const key of Object.keys(actorIds) as ActorKey[]) {
        tokens[key] = jwks.signToken(actorIds[key]);
      }

      // 4. Spawn real service-discovery, w-authorization, w-manage-approval
      const discoveryPort = await freePort();
      const authzPort = await freePort();
      const authzHealthPort = await freePort();
      const approvalPort = await freePort();
      const approvalHealthPort = await freePort();
      const registryUrl = `http://127.0.0.1:${discoveryPort}`;

      const discoverySpawn = spawnNodeService(
        path.join(workspaceApps, 'service-discovery/dist/main.js'),
        {
          PORT: String(discoveryPort),
          REGISTRY_LEASE_TTL_MS: '30000',
        },
      );
      discoveryProc = discoverySpawn.proc;
      discoveryLogs = discoverySpawn.logs;

      await until(
        async () => {
          try {
            return (await fetch(`${registryUrl}/health`)).ok;
          } catch {
            return false;
          }
        },
        20_000,
        'service-discovery health',
      );

      const authzSpawn = spawnNodeService(
        path.join(workspaceApps, 'w-authorization/dist/main.js'),
        {
          PORT: String(authzPort),
          AUTHORIZATION_HOST: '127.0.0.1',
          HEALTH_PORT: String(authzHealthPort),
          SERVICE_NAME: 'w-authorization',
          SERVICE_ADVERTISE_HOST: '127.0.0.1',
          REGISTRY_URL: registryUrl,
          MONGODB_URI: authzMongoUri,
          KEYCLOAK_URL: jwks.baseUrl,
          KEYCLOAK_REALM: 'e2e',
          KEYCLOAK_CLIENT_ID: 'identity-service',
          KEYCLOAK_CLIENT_SECRET: 'local-e2e-secret',
          KEYCLOAK_ISSUER: jwks.issuer,
          BOOTSTRAP_ADMIN_USER_ID: actorIds.admin,
        },
      );
      authzProc = authzSpawn.proc;
      authzLogs = authzSpawn.logs;

      const approvalSpawn = spawnNodeService(
        path.join(workspaceApps, 'w-manage-approval/dist/main.js'),
        {
          PORT: String(approvalPort),
          APPROVAL_HOST: '127.0.0.1',
          HEALTH_PORT: String(approvalHealthPort),
          SERVICE_NAME: 'w-manage-approval',
          SERVICE_ADVERTISE_HOST: '127.0.0.1',
          REGISTRY_URL: registryUrl,
          MONGODB_URI: workerMongoUri,
          RABBITMQ_URI: rabbitUri,
          RABBITMQ_QUEUE: approvalQueue,
          RABBITMQ_EXCHANGE: exchange,
          RABBITMQ_RETRY_DELAYS_MS: '150,300',
          APPROVAL_COLLECTION: approvalCollection,
          APPROVAL_SCOPE_COLLECTION: scopeCollection,
        },
      );
      approvalProc = approvalSpawn.proc;
      approvalLogs = approvalSpawn.logs;

      await until(
        async () => {
          try {
            const [zReady, aReady, regRes] = await Promise.all([
              fetch(`http://127.0.0.1:${authzHealthPort}/health/ready`),
              fetch(`http://127.0.0.1:${approvalHealthPort}/health/ready`),
              fetch(`${registryUrl}/v1/snapshot`),
            ]);
            if (!zReady.ok || !aReady.ok || !regRes.ok) return false;
            const text = JSON.stringify(await regRes.json());
            return (
              text.includes('w-authorization') &&
              text.includes('authorization.users.hasPermission') &&
              text.includes('w-manage-approval') &&
              text.includes('approval.inbox.list')
            );
          } catch {
            return false;
          }
        },
        30_000,
        'workers ready & registered in service-discovery',
      );

      // 5. Real api-gateway wired to real service-discovery + w-authorization + w-manage-approval
      const { buildGateway } = gatewayRequire('./dist/gateway/bootstrap.js');
      const { createGatewayApp } = gatewayRequire('./dist/create-app.js');
      gatewayRuntime = await buildGateway({
        project: 'identity',
        auth: { issuer: jwks.issuer, audience: 'w-identity' },
        authz: { cacheTtlMs: 1, cacheMaxEntries: 100 },
        specPath: path.join(
          workspaceApps,
          'api-gateway/specs/identity/openapi.yml',
        ),
        specsDir: path.join(workspaceApps, 'api-gateway/specs'),
        discovery: { url: registryUrl, pollIntervalMs: 100 },
        rpcTimeoutMs: 10_000,
        bodyLimit: 1_048_576,
        failoverMaxAttempts: 1,
        port: 0,
      });

      for (const op of [
        'authorization.access.resolve',
        'authorization.users.assignRole',
        'approval.inbox.list',
        'approval.mine.list',
        'approval.list',
        'approval.get',
        'approval.approve',
        'approval.reject',
      ]) {
        await until(
          async () => (await gatewayRuntime.discovery.resolve(op)).length === 1,
          15_000,
          `gateway discovery resolve ${op}`,
        );
      }

      gatewayHttp = await createGatewayApp(gatewayRuntime);
      await gatewayHttp.init();

      // Assign roles through real gateway HTTP endpoints
      const seniorAssign = await httpRequest(
        'PUT',
        `/users/${actorIds.senior}/role`,
        'admin',
        { roleKey: 'senior-manager' },
      );
      expect(seniorAssign.statusCode).toBe(200);

      for (const key of ['pm', 'pm2', 'creator', 'outsider'] as const) {
        const res = await httpRequest(
          'PUT',
          `/users/${actorIds[key]}/role`,
          'admin',
          { roleKey: 'member' },
        );
        expect(res.statusCode).toBe(200);
      }

      // 6. Test sender Nest app publishing commands via CommandBus + real Outbox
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

      process.env.SERVICE_NAME = `w-test-sender-${tag}`;
      process.env.RABBITMQ_COMMAND_TARGETS = `w-manage-approval=${approvalQueue}`;

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: publisherMongoUri }),
          RabbitMQModule.forRoot({
            uri: rabbitUri,
            queue: senderQueue,
            exchange,
            retryDelaysMs: [],
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 40, batchSize: 10, leaseMs: 5000 },
          }),
          CommandPublishModule.forFeature([
            TestCreateApprovalRequestCommand,
            TestReassignApproversCommand,
          ]),
        ],
      })
      class TestSenderApp {}

      publisherApp = await NestFactory.create(TestSenderApp, {
        logger: false,
        abortOnError: false,
      });
      await publisherApp.init();
      pubUow = publisherApp.get(UnitOfWork);
      pubCommandBus = publisherApp.get(CommandBus);
      pubRabbit = publisherApp.get(RabbitMQService);
      delete process.env.RABBITMQ_COMMAND_TARGETS;
    } catch (error) {
      throw new Error(
        `AP4 E2E beforeAll failed: ${error instanceof Error ? error.message : String(error)}\n${formatServiceDiagnostics()}`,
        { cause: error },
      );
    }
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

    await publisherApp?.close().catch(() => undefined);
    if (gatewayHttp) await gatewayHttp.close().catch(() => undefined);
    if (gatewayRuntime) {
      gatewayRuntime.discovery?.close();
      await gatewayRuntime.transport?.close().catch(() => undefined);
    }
    await Promise.all([
      stopProcess(approvalProc),
      stopProcess(authzProc),
      stopProcess(discoveryProc),
    ]);
    await jwks?.close().catch(() => undefined);
    await workerMongoConn?.close().catch(() => undefined);

    try {
      await Promise.race([
        (async () => {
          await amqpChannel?.deleteQueue(observerQueue).catch(() => undefined);
          await amqpChannel?.deleteQueue(senderQueue).catch(() => undefined);
          await amqpChannel
            ?.deleteQueue(`${senderQueue}.dlq`)
            .catch(() => undefined);
          await amqpChannel
            ?.deleteExchange(`${senderQueue}.dlx`)
            .catch(() => undefined);
          await amqpChannel?.deleteQueue(approvalQueue).catch(() => undefined);
          await amqpChannel?.deleteQueue(approvalDlq).catch(() => undefined);
          await amqpChannel
            ?.deleteQueue(`${approvalQueue}.retry.150ms`)
            .catch(() => undefined);
          await amqpChannel
            ?.deleteQueue(`${approvalQueue}.retry.300ms`)
            .catch(() => undefined);
          await amqpChannel
            ?.deleteExchange(`${approvalQueue}.dlx`)
            .catch(() => undefined);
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
    await Promise.all([
      approvalsCol.deleteMany({}),
      scopesCol.deleteMany({}),
      inboxCol.deleteMany({}),
    ]);
    await drainQueue(observerQueue);
    await drainQueue(approvalDlq);
  });

  it(
    '1. sample event with approval.request (approvers=[PM]) creates 1 pending request visible to PM & senior-manager in GET /approvals, hidden from other member',
    async () => {
      const subjectId = `ts-s1-${randomUUID().slice(0, 8)}`;
      const projectId = `proj-s1-${randomUUID().slice(0, 8)}`;

      await sendViaOutbox(
        { type: 'user', id: actorIds.creator },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: 'timesheet',
              id: subjectId,
              label: 'Timesheet Week 49',
            },
            scope: {
              projectId,
              label: 'Project Alpha',
            },
            scopeRevision: 1,
            approvers: [actorIds.pm],
          }),
      );

    const pmInbox = await until(
      async () => {
        const res = await httpRequest<Page<ApprovalRequestView>>(
          'GET',
          '/approvals',
          'pm',
        );
        expect(res.statusCode).toBe(200);
        return res.body.items.length === 1 ? res.body : null;
      },
      15_000,
      'PM sees pending request in GET /approvals',
    );

    const req = pmInbox.items[0];
    expect(req.status).toBe('pending');
    expect(req.approvers).toEqual([actorIds.pm]);
    expect(req.requestedBy).toEqual({ type: 'user', id: actorIds.creator });
    expect(req.subject).toEqual({
      type: 'timesheet',
      id: subjectId,
      label: 'Timesheet Week 49',
    });
    expect(req.scope).toEqual({
      projectId,
      label: 'Project Alpha',
    });
    expect(Object.hasOwn(pmInbox.pageInfo, 'total')).toBe(false);

    // Senior-manager sees it in GET /approvals
    const seniorInbox = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals',
      'senior',
    );
    expect(seniorInbox.statusCode).toBe(200);
    expect(seniorInbox.body.items.map((i) => i.id)).toEqual([req.id]);

    // Another member (outsider) does NOT see it in GET /approvals and gets 404 on GET /approvals/:id
    const outsiderInbox = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals',
      'outsider',
    );
    expect(outsiderInbox.statusCode).toBe(200);
    expect(outsiderInbox.body.items).toEqual([]);

    const outsiderGet = await httpRequest(
      'GET',
      `/approvals/${req.id}`,
      'outsider',
    );
    expect(outsiderGet.statusCode).toBe(404);

    // Creator sees it in GET /approvals/mine
    const creatorMine = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals/mine',
      'creator',
    );
    expect(creatorMine.statusCode).toBe(200);
    expect(creatorMine.body.items.map((i) => i.id)).toEqual([req.id]);
    },
    30_000,
  );

  it(
    '2. PM approves -> approved; approval_request.approved emitted on RabbitMQ with actor=PM, correlationId=approve requestId, and activity block',
    async () => {
      const subjectId = `ts-s2-${randomUUID().slice(0, 8)}`;
      const projectId = `proj-s2-${randomUUID().slice(0, 8)}`;

      await sendViaOutbox(
        { type: 'user', id: actorIds.creator },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: 'timesheet',
              id: subjectId,
              label: 'Timesheet Week 50',
            },
            scope: {
              projectId,
              label: 'Project Beta',
            },
            scopeRevision: 1,
            approvers: [actorIds.pm],
          }),
      );

    const pending = await until(async () => {
      const res = await httpRequest<Page<ApprovalRequestView>>(
        'GET',
        '/approvals',
        'pm',
      );
      return res.body.items.find((i) => i.subject.id === subjectId);
    });

    const approveRequestId = `approve-req-${randomUUID()}`;
    const approveRes = await httpRequest<ApprovalRequestView>(
      'POST',
      `/approvals/${pending.id}/approve`,
      'pm',
      { note: 'Looks solid' },
      approveRequestId,
    );
    expect(approveRes.statusCode).toBe(200);
    expect(approveRes.body.status).toBe('approved');
    expect(approveRes.body.decision).toMatchObject({
      by: actorIds.pm,
      note: 'Looks solid',
      auto: false,
    });

    const event = await nextObservedEvent();
    expect(event.type).toBe('approval_request');
    expect(event.action).toBe('approved');
    expect(event.actor).toEqual({ type: 'user', id: actorIds.pm });
    expect(event.correlationId).toBe(approveRequestId);
    expect(event.activity).toEqual({
      target: {
        type: 'timesheet',
        id: subjectId,
        label: 'Timesheet Week 50',
      },
      scope: {
        projectId,
        label: 'Project Beta',
      },
    });
    expect(event.data).toEqual({
      requestId: pending.id,
      subject: {
        type: 'timesheet',
        id: subjectId,
        label: 'Timesheet Week 50',
      },
      scope: {
        projectId,
        label: 'Project Beta',
      },
      requestedBy: { type: 'user', id: actorIds.creator },
      decidedBy: actorIds.pm,
      note: 'Looks solid',
      auto: false,
    });

    // No longer in pending inbox
    const afterInbox = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals',
      'pm',
    );
    expect(afterInbox.statusCode).toBe(200);
    expect(afterInbox.body.items).toEqual([]);
    },
    30_000,
  );

  it(
    '3. concurrent approve and reject -> exactly one wins (200), the other receives 409 ALREADY_DECIDED, and only 1 event emitted',
    async () => {
      const subjectId = `ts-s3-${randomUUID().slice(0, 8)}`;

      await sendViaOutbox(
        { type: 'user', id: actorIds.creator },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: 'timesheet',
              id: subjectId,
              label: 'Concurrent Timesheet',
            },
            approvers: [actorIds.pm],
          }),
      );

    const pending = await until(async () => {
      const res = await httpRequest<Page<ApprovalRequestView>>(
        'GET',
        '/approvals',
        'pm',
      );
      return res.body.items.find((i) => i.subject.id === subjectId);
    });

    const [approveRes, rejectRes] = await Promise.all([
      httpRequest<ApprovalRequestView>(
        'POST',
        `/approvals/${pending.id}/approve`,
        'pm',
        { note: 'PM approves' },
      ),
      httpRequest<ApprovalRequestView>(
        'POST',
        `/approvals/${pending.id}/reject`,
        'senior',
        { note: 'Senior rejects' },
      ),
    ]);

    const responses = [approveRes, rejectRes];
    const winners = responses.filter((r) => r.statusCode === 200);
    const conflicts = responses.filter((r) => r.statusCode === 409);

    expect(winners).toHaveLength(1);
    expect(conflicts).toHaveLength(1);
    expect(conflicts[0].body).toMatchObject({ code: 'ALREADY_DECIDED' });

    const emitted = await nextObservedEvent();
    expect(emitted.data.requestId).toBe(pending.id);
    expect(emitted.correlationId).toBe(winners[0].requestId);

    // Ensure no second decision event is emitted
    await delay(650);
    expect(await amqpChannel!.get(observerQueue, { noAck: true })).toBe(false);
    },
    30_000,
  );

  it(
    '4. self-approval: creator in approvers auto-approves (not in inbox, auto:true event); senior-manager creator also auto-approves via real w-authorization RPC',
    async () => {
      // 4a. Creator is in approvers
      const subPm = `ts-s4-pm-${randomUUID().slice(0, 8)}`;
      const corrPm = `corr-s4-pm-${randomUUID()}`;
      await sendViaOutbox(
        { type: 'user', id: actorIds.pm },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: 'timesheet',
              id: subPm,
              label: 'PM Own Timesheet',
            },
            approvers: [actorIds.pm],
          }),
        corrPm,
      );

    const pmAutoEvt = await nextObservedEvent();
    expect(pmAutoEvt.type).toBe('approval_request');
    expect(pmAutoEvt.action).toBe('approved');
    expect(pmAutoEvt.actor).toEqual({ type: 'user', id: actorIds.pm });
    expect(pmAutoEvt.correlationId).toBe(corrPm);
    expect(pmAutoEvt.data).toMatchObject({
      subject: { type: 'timesheet', id: subPm, label: 'PM Own Timesheet' },
      requestedBy: { type: 'user', id: actorIds.pm },
      decidedBy: actorIds.pm,
      auto: true,
    });
    expect(pmAutoEvt.activity).toEqual({
      target: { type: 'timesheet', id: subPm, label: 'PM Own Timesheet' },
    });

    const pmGet = await httpRequest<ApprovalRequestView>(
      'GET',
      `/approvals/${pmAutoEvt.data.requestId}`,
      'pm',
    );
    expect(pmGet.statusCode).toBe(200);
    expect(pmGet.body.status).toBe('approved');
    expect(pmGet.body.decision?.auto).toBe(true);

    // 4b. Creator is senior-manager (NOT in approvers=[pm]) -> w-manage-approval calls real w-authorization RPC
    const subSenior = `ts-s4-sm-${randomUUID().slice(0, 8)}`;
    const corrSenior = `corr-s4-sm-${randomUUID()}`;
    await sendViaOutbox(
      { type: 'user', id: actorIds.senior },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'timesheet',
            id: subSenior,
            label: 'Senior Own Timesheet',
          },
          approvers: [actorIds.pm],
        }),
      corrSenior,
    );

    const seniorAutoEvt = await nextObservedEvent();
    expect(seniorAutoEvt.type).toBe('approval_request');
    expect(seniorAutoEvt.action).toBe('approved');
    expect(seniorAutoEvt.actor).toEqual({ type: 'user', id: actorIds.senior });
    expect(seniorAutoEvt.correlationId).toBe(corrSenior);
    expect(seniorAutoEvt.data).toMatchObject({
      subject: {
        type: 'timesheet',
        id: subSenior,
        label: 'Senior Own Timesheet',
      },
      requestedBy: { type: 'user', id: actorIds.senior },
      decidedBy: actorIds.senior,
      auto: true,
    });

    const seniorGet = await httpRequest<ApprovalRequestView>(
      'GET',
      `/approvals/${seniorAutoEvt.data.requestId}`,
      'senior',
    );
    expect(seniorGet.statusCode).toBe(200);
    expect(seniorGet.body.status).toBe('approved');
    expect(seniorGet.body.decision?.auto).toBe(true);

    // Neither auto-approved request appears in any inbox
    const [pmInbox, seniorInbox] = await Promise.all([
      httpRequest<Page<ApprovalRequestView>>('GET', '/approvals', 'pm'),
      httpRequest<Page<ApprovalRequestView>>('GET', '/approvals', 'senior'),
    ]);
    expect(pmInbox.body.items).toEqual([]);
    expect(seniorInbox.body.items).toEqual([]);
    },
    30_000,
  );

  it(
    '5. reassign switches approvers from old PM to new PM; newer reassign arriving before older request makes older request adopt new approvers',
    async () => {
      // 5a. Normal reassign of existing pending request
      const proj1 = `proj-s5a-${randomUUID().slice(0, 8)}`;
      const sub1 = `ts-s5a-${randomUUID().slice(0, 8)}`;

      await sendViaOutbox(
        { type: 'user', id: actorIds.creator },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: 'timesheet',
              id: sub1,
              label: 'Reassignable Timesheet',
            },
            scope: {
              projectId: proj1,
              label: 'Project Reassign',
            },
            scopeRevision: 1,
            approvers: [actorIds.pm],
          }),
      );

    const req1 = await until(async () => {
      const res = await httpRequest<Page<ApprovalRequestView>>(
        'GET',
        '/approvals',
        'pm',
      );
      return res.body.items.find((i) => i.subject.id === sub1);
    });

    // Reassign PM -> PM2 via outbox
    await sendViaOutbox(
      { type: 'user', id: actorIds.admin },
      () =>
        new TestReassignApproversCommandCtor({
          scope: {
            projectId: proj1,
            label: 'Project Reassign',
          },
          scopeRevision: 2,
          approvers: [actorIds.pm2],
        }),
    );

    // Wait until PM2 sees req1 in inbox
    await until(async () => {
      const res = await httpRequest<Page<ApprovalRequestView>>(
        'GET',
        '/approvals',
        'pm2',
      );
      return res.body.items.some((i) => i.id === req1.id);
    });

    // Old PM no longer sees req1 in inbox and cannot approve it
    const oldPmInbox = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals',
      'pm',
    );
    expect(oldPmInbox.body.items.some((i) => i.id === req1.id)).toBe(false);

    const oldPmApprove = await httpRequest(
      'POST',
      `/approvals/${req1.id}/approve`,
      'pm',
      { note: 'Stale PM try' },
    );
    expect(oldPmApprove.statusCode).toBe(404);

    // New PM can approve it
    const newPmApprove = await httpRequest<ApprovalRequestView>(
      'POST',
      `/approvals/${req1.id}/approve`,
      'pm2',
      { note: 'Approved by new PM' },
    );
    expect(newPmApprove.statusCode).toBe(200);
    expect(newPmApprove.body.status).toBe('approved');
    expect(newPmApprove.body.decision?.by).toBe(actorIds.pm2);
    await nextObservedEvent();

    // 5b. Out-of-order: newer reassign arrives BEFORE older request
    const projOoo = `proj-s5b-${randomUUID().slice(0, 8)}`;
    const subOoo = `ts-s5b-${randomUUID().slice(0, 8)}`;
    const olderRequestOccurredAt = new Date(Date.now() - 60_000).toISOString();

    // Newer reassign published via outbox (occurredAt = now) arrives FIRST
    await sendViaOutbox(
      { type: 'user', id: actorIds.admin },
      () =>
        new TestReassignApproversCommandCtor({
          scope: {
            projectId: projOoo,
            label: 'Project OutOfOrder',
          },
          scopeRevision: 2,
          approvers: [actorIds.pm2],
        }),
    );
    await until(async () => scopesCol.findOne({ _id: projOoo as any }));

    // Older request (occurredAt = now - 60s, approvers=[pm]) arrives AFTER
    const olderCmd: RmqCommand = {
      id: randomUUID(),
      pattern: 'approval.create_request',
      version: 1,
      source: `w-test-sender-${tag}`,
      target: 'w-manage-approval',
      occurredAt: olderRequestOccurredAt,
      correlationId: `corr-ooo-${randomUUID()}`,
      actor: { type: 'user', id: actorIds.creator },
      data: {
        subject: {
          type: 'timesheet',
          id: subOoo,
          label: 'Delayed Timesheet',
        },
        scope: { projectId: projOoo, label: 'Project OutOfOrder' },
        scopeRevision: 1,
        approvers: [actorIds.pm],
      },
    };
    await pubRabbit.publishCommand(olderCmd, { queue: approvalQueue });

    // PM2 (from newer reassign) receives it, NOT old PM
    const oooReq = await until(async () => {
      const res = await httpRequest<Page<ApprovalRequestView>>(
        'GET',
        '/approvals',
        'pm2',
      );
      return res.body.items.find((i) => i.subject.id === subOoo);
    });
    expect(oooReq.approvers).toEqual([actorIds.pm2]);

    const pmOldInbox = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals',
      'pm',
    );
    expect(pmOldInbox.body.items.some((i) => i.id === oooReq.id)).toBe(false);

    // PM2 can approve without request body (optional note)
    const oooApprove = await httpRequest<ApprovalRequestView>(
      'POST',
      `/approvals/${oooReq.id}/approve`,
      'pm2',
    );
    expect(oooApprove.statusCode).toBe(200);
    expect(oooApprove.body.status).toBe('approved');
    expect(oooApprove.body.decision?.by).toBe(actorIds.pm2);
    expect(oooApprove.body.decision?.note).toBeUndefined();
    await nextObservedEvent();
    },
    30_000,
  );

  it(
    '6. duplicate delivery produces 1 request & 1 result event; duplicate request while pending is ignored; after decision creates a new round',
    async () => {
      // 6a. Duplicate delivery of exact same event (auto-approved) -> 1 request, 1 result event
      const subAutoDup = `ts-s6-dup-${randomUUID().slice(0, 8)}`;
      await sendViaOutbox(
        { type: 'user', id: actorIds.pm },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: 'timesheet',
              id: subAutoDup,
              label: 'Auto Dedup Timesheet',
            },
            approvers: [actorIds.pm],
          }),
      );

    const firstEvt = await nextObservedEvent();
    const firstReq = await httpRequest<ApprovalRequestView>(
      'GET',
      `/approvals/${firstEvt.data.requestId}`,
      'pm',
    );
    expect(firstReq.statusCode).toBe(200);

    // Redeliver exact same commandId
    const redelivered: RmqCommand = {
      id: firstReq.body.sourceEventId,
      pattern: 'approval.create_request',
      version: 1,
      source: firstReq.body.source,
      target: 'w-manage-approval',
      occurredAt: new Date().toISOString(),
      correlationId: firstEvt.correlationId,
      actor: { type: 'user', id: actorIds.pm },
      data: {
        subject: {
          type: 'timesheet',
          id: subAutoDup,
          label: 'Auto Dedup Timesheet',
        },
        approvers: [actorIds.pm],
      },
    };
    await pubRabbit.publishCommand(redelivered, { queue: approvalQueue });
    await delay(650);

    const allAfterDup = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals/all',
      'admin',
    );
    expect(
      allAfterDup.body.items.filter((i) => i.subject.id === subAutoDup),
    ).toHaveLength(1);
    expect(await amqpChannel!.get(observerQueue, { noAck: true })).toBe(false);

    // 6b. Repeated request while pending -> ignored; after decision -> new round
    const subRound = `ts-s6-round-${randomUUID().slice(0, 8)}`;
    await sendViaOutbox(
      { type: 'user', id: actorIds.creator },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'timesheet',
            id: subRound,
            label: 'Round 1',
          },
          approvers: [actorIds.pm],
        }),
    );

    const round1 = await until(async () => {
      const res = await httpRequest<Page<ApprovalRequestView>>(
        'GET',
        '/approvals',
        'pm',
      );
      return res.body.items.find((i) => i.subject.id === subRound);
    });
    const inboxBeforeRepeat = await inboxCol.countDocuments();

    // Send another command for the SAME subject while pending
    await sendViaOutbox(
      { type: 'user', id: actorIds.creator },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'timesheet',
            id: subRound,
            label: 'Round 1 duplicate while pending',
          },
          approvers: [actorIds.pm],
        }),
    );
    await until(
      async () => (await inboxCol.countDocuments()) >= inboxBeforeRepeat + 1,
    );

    const allWhilePending = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals/all',
      'admin',
    );
    expect(
      allWhilePending.body.items.filter((i) => i.subject.id === subRound),
    ).toHaveLength(1);

    // Reject round 1 -> emits rejected event
    const rejectRes = await httpRequest<ApprovalRequestView>(
      'POST',
      `/approvals/${round1.id}/reject`,
      'pm',
      { note: 'Fix logged hours' },
    );
    expect(rejectRes.statusCode).toBe(200);
    expect(rejectRes.body.status).toBe('rejected');

    const rejectedEvt = await nextObservedEvent();
    expect(rejectedEvt.type).toBe('approval_request');
    expect(rejectedEvt.action).toBe('rejected');
    expect(rejectedEvt.data.requestId).toBe(round1.id);

    // Resubmit same subject -> creates new round 2 (pending)
    await sendViaOutbox(
      { type: 'user', id: actorIds.creator },
      () =>
        new TestCreateApprovalRequestCommandCtor({
          subject: {
            type: 'timesheet',
            id: subRound,
            label: 'Round 2',
          },
          approvers: [actorIds.pm],
        }),
    );

    const round2 = await until(async () => {
      const res = await httpRequest<Page<ApprovalRequestView>>(
        'GET',
        '/approvals',
        'pm',
      );
      return res.body.items.find(
        (i) => i.subject.id === subRound && i.id !== round1.id,
      );
    });
    expect(round2.status).toBe('pending');
    expect(round2.subject.label).toBe('Round 2');

    const allAfterRound2 = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals/all',
      'admin',
    );
    const rounds = allAfterRound2.body.items.filter(
      (i) => i.subject.id === subRound,
    );
    expect(rounds).toHaveLength(2);
    expect(rounds.map((r) => r.status).sort()).toEqual(['pending', 'rejected']);
    },
    30_000,
  );

  it(
    '7. malformed command data, unsupported version, and unregistered pattern go to w-manage-approval DLQ immediately (non-retryable)',
    async () => {
      const parseDlqEnvelope = (dlqMsg: amqp.GetMessage): CommandEnvelope => {
        const rawDlq = JSON.parse(dlqMsg.content.toString('utf8')) as {
          pattern?: string;
          data?: CommandEnvelope;
        } & CommandEnvelope;
        return rawDlq.pattern && rawDlq.data ? rawDlq.data : rawDlq;
      };

      // 7a. Malformed command DTO -> DLQ immediately (non-retryable)
      const badDataId = randomUUID();
      const badCmd: RmqCommand = {
        id: badDataId,
        pattern: 'approval.create_request',
        version: 1,
        source: `w-test-sender-${tag}`,
        target: 'w-manage-approval',
        occurredAt: new Date().toISOString(),
        correlationId: `corr-bad-${badDataId}`,
        actor: { type: 'user', id: actorIds.creator },
        data: {
          subject: { type: 'timesheet', id: '', label: 'Broken subject id' },
          approvers: [actorIds.pm],
        },
      };
      const sentAt = Date.now();
      await pubRabbit.publishCommand(badCmd, { queue: approvalQueue });

      const dlqMsg = await until(
        async () => amqpChannel!.get(approvalDlq, { noAck: true }),
        10_000,
        'malformed command routed to DLQ',
      );
      const elapsedMs = Date.now() - sentAt;
      const dlqEnvelope = parseDlqEnvelope(dlqMsg);

      expect(dlqEnvelope.id).toBe(badDataId);
      // Non-retryable: RabbitMQ server marks x-failure-reason='non-retryable' with 0 retries
      expect(dlqMsg.properties.headers?.['x-failure-reason']).toBe(
        'non-retryable',
      );
      const retryHeader =
        dlqMsg.properties.headers?.['x-retry-count'] ??
        dlqMsg.properties.headers?.['x-retry-attempt'];
      expect(retryHeader ?? 0).toBe(0);
      // Should not wait through retry delays (150ms + 300ms = 450ms) on retryable path
      expect(elapsedMs).toBeLessThan(3000);
      expect(await approvalsCol.countDocuments()).toBe(0);
      expect(await inboxCol.findOne({ eventId: badDataId })).toBeNull();

      // 7b. Wrong command version -> DLQ immediately (non-retryable)
      const wrongVersionId = randomUUID();
      const wrongVersionAt = Date.now();
      await pubRabbit.publishCommand(
        {
          id: wrongVersionId,
          pattern: 'approval.create_request',
          version: 2,
          source: `w-test-sender-${tag}`,
          target: 'w-manage-approval',
          occurredAt: new Date().toISOString(),
          correlationId: `corr-ver-${wrongVersionId}`,
          actor: { type: 'user', id: actorIds.creator },
          data: {
            subject: {
              type: 'timesheet',
              id: `ts-bad-ver-${randomUUID().slice(0, 6)}`,
              label: 'Wrong version',
            },
            approvers: [actorIds.pm],
          },
        },
        { queue: approvalQueue },
      );

      const wrongVersionDlq = await until(
        async () => amqpChannel!.get(approvalDlq, { noAck: true }),
        10_000,
        'wrong version command routed to DLQ',
      );
      expect(parseDlqEnvelope(wrongVersionDlq).id).toBe(wrongVersionId);
      expect(wrongVersionDlq.properties.headers?.['x-failure-reason']).toBe(
        'non-retryable',
      );
      expect(
        wrongVersionDlq.properties.headers?.['x-retry-count'] ??
          wrongVersionDlq.properties.headers?.['x-retry-attempt'] ??
          0,
      ).toBe(0);
      expect(Date.now() - wrongVersionAt).toBeLessThan(3000);
      expect(await approvalsCol.countDocuments()).toBe(0);
      expect(await inboxCol.findOne({ eventId: wrongVersionId })).toBeNull();

      // 7c. Unregistered command pattern -> DLQ immediately (invalid-command)
      const unknownPatternId = randomUUID();
      const unknownAt = Date.now();
      await pubRabbit.publishCommand(
        {
          id: unknownPatternId,
          pattern: 'approval.unknown_action',
          version: 1,
          source: `w-test-sender-${tag}`,
          target: 'w-manage-approval',
          occurredAt: new Date().toISOString(),
          correlationId: `corr-unknown-${unknownPatternId}`,
          actor: { type: 'user', id: actorIds.creator },
          data: {
            subject: {
              type: 'timesheet',
              id: `ts-unknown-${randomUUID().slice(0, 6)}`,
              label: 'Unknown pattern',
            },
            approvers: [actorIds.pm],
          },
        },
        { queue: approvalQueue },
      );

      const unknownDlq = await until(
        async () => amqpChannel!.get(approvalDlq, { noAck: true }),
        10_000,
        'unregistered command pattern routed to DLQ',
      );
      expect(parseDlqEnvelope(unknownDlq).id).toBe(unknownPatternId);
      expect(unknownDlq.properties.headers?.['x-failure-reason']).toBe(
        'invalid-command',
      );
      expect(
        unknownDlq.properties.headers?.['x-retry-count'] ??
          unknownDlq.properties.headers?.['x-retry-attempt'] ??
          0,
      ).toBe(0);
      expect(Date.now() - unknownAt).toBeLessThan(3000);
      expect(await approvalsCol.countDocuments()).toBe(0);
      expect(await inboxCol.findOne({ eventId: unknownPatternId })).toBeNull();
    },
    30_000,
  );

  it(
    '8. admin can view GET /approvals/all but approve is rejected; reject missing note returns 400',
    async () => {
      const subjectId = `ts-s8-${randomUUID().slice(0, 8)}`;

      await sendViaOutbox(
        { type: 'user', id: actorIds.creator },
        () =>
          new TestCreateApprovalRequestCommandCtor({
            subject: {
              type: 'timesheet',
              id: subjectId,
              label: 'Admin Read-Only Check',
            },
            approvers: [actorIds.pm],
          }),
      );

    const pending = await until(async () => {
      const res = await httpRequest<Page<ApprovalRequestView>>(
        'GET',
        '/approvals',
        'pm',
      );
      return res.body.items.find((i) => i.subject.id === subjectId);
    });

    // Admin can view GET /approvals/all (200) and GET /approvals/:id (200)
    const adminAll = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals/all',
      'admin',
    );
    expect(adminAll.statusCode).toBe(200);
    expect(adminAll.body.items.some((i) => i.id === pending.id)).toBe(true);

    const adminGet = await httpRequest<ApprovalRequestView>(
      'GET',
      `/approvals/${pending.id}`,
      'admin',
    );
    expect(adminGet.statusCode).toBe(200);
    expect(adminGet.body.id).toBe(pending.id);

    // Non-admin roles cannot access GET /approvals/all (403)
    for (const nonAdmin of ['pm', 'senior', 'outsider'] as const) {
      const deniedAll = await httpRequest('GET', '/approvals/all', nonAdmin);
      expect(deniedAll.statusCode).toBe(403);
    }

    // Admin approve is rejected (403)
    const adminApprove = await httpRequest(
      'POST',
      `/approvals/${pending.id}/approve`,
      'admin',
      { note: 'Admin tries to approve' },
    );
    expect(adminApprove.statusCode).toBe(403);

    // Admin reject is also rejected (403)
    const adminReject = await httpRequest(
      'POST',
      `/approvals/${pending.id}/reject`,
      'admin',
      { note: 'Admin tries to reject' },
    );
    expect(adminReject.statusCode).toBe(403);

    // Reject missing note / empty body / whitespace-only note -> 400
    const rejectNoBody = await httpRequest(
      'POST',
      `/approvals/${pending.id}/reject`,
      'pm',
    );
    expect(rejectNoBody.statusCode).toBe(400);

    const rejectEmptyObj = await httpRequest(
      'POST',
      `/approvals/${pending.id}/reject`,
      'pm',
      {},
    );
    expect(rejectEmptyObj.statusCode).toBe(400);

    const rejectBlankNote = await httpRequest(
      'POST',
      `/approvals/${pending.id}/reject`,
      'pm',
      { note: '   ' },
    );
    expect(rejectBlankNote.statusCode).toBe(400);

    // Request remains pending; inbox cannot be weakened by ?status=approved
    const stillPending = await httpRequest<ApprovalRequestView>(
      'GET',
      `/approvals/${pending.id}`,
      'pm',
    );
    expect(stillPending.statusCode).toBe(200);
    expect(stillPending.body.status).toBe('pending');

    const inboxApprovedFilter = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      '/approvals?status=approved',
      'pm',
    );
    expect(inboxApprovedFilter.statusCode).toBe(200);
    expect(inboxApprovedFilter.body.items).toEqual([]);

    const adminFiltered = await httpRequest<Page<ApprovalRequestView>>(
      'GET',
      `/approvals/all?limit=1&status=pending&subjectType=timesheet`,
      'admin',
    );
    expect(adminFiltered.statusCode).toBe(200);
    expect(adminFiltered.body.items).toHaveLength(1);
    expect(adminFiltered.body.items[0].id).toBe(pending.id);
    },
    30_000,
  );
});
