import { randomUUID } from 'node:crypto';
import { Module, type DynamicModule } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { CqrsModule } from '@nestjs/cqrs';
import { HealthModule } from '@lib-infrastructure/core';
import { ServiceDiscoveryModule } from '@org/service-discovery-client';
import {
  DatabaseModule,
  UnitOfWork,
  createDatabaseIndicator,
  getDatabaseConnectionToken,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import {
  EventConsumeModule,
  EventPublishModule,
  type EventRelayOptions,
} from '@lib-infrastructure/events';
import { RabbitMQModule, RabbitMQService } from '@lib-infrastructure/rabbitmq';
import {
  ApproveApprovalHandler,
  RejectApprovalHandler,
} from './application/commands/decide-approval.command';
import { IngestApprovalHandler } from './application/commands/ingest-approval.command';
import {
  GetApprovalHandler,
  GetApprovalStatusHandler,
  ListAllApprovalsHandler,
  ListInboxApprovalsHandler,
  ListMineApprovalsHandler,
  ListPendingApprovalsHandler,
} from './application/queries/approval.queries';
import { resolveApprovalConfig, type ApprovalConfig } from './bootstrap/config';
import {
  APPROVAL_CLOCK,
  APPROVAL_CONFIG,
  APPROVAL_EVENT_PUBLISHER,
  APPROVAL_ID_GENERATOR,
  APPROVAL_PRECHECK,
  APPROVAL_REQUEST_REPOSITORY,
  APPROVAL_SCOPE_REPOSITORY,
  APPROVAL_TRANSACTION_RUNNER,
  AUTHORIZATION_CHECKER,
} from './bootstrap/tokens';
import {
  ApprovalRequestApprovedEvent,
  ApprovalRequestCreatedEvent,
  ApprovalRequestRejectedEvent,
  OutboxApprovalEventPublisher,
} from './infrastructure/events/approval-decision.events';
import { MongoApprovalRequestRepository } from './infrastructure/persistence/mongoose/approval-request.repository';
import {
  ApprovalRequestPersistenceRepository,
  ApprovalScopePersistenceRepository,
} from './infrastructure/persistence/mongoose/approval-persistence.repository';
import { MongoApprovalScopeRepository } from './infrastructure/persistence/mongoose/approval-scope.repository';
import { ServiceApprovalPrecheck } from './infrastructure/rpc/approval-precheck.client';
import { ServiceAuthorizationChecker } from './infrastructure/rpc/authorization.client';
import { ApprovalPresentationModule } from './presentation/tcp/approval-presentation.module';

export interface AppModuleOptions {
  readonly env?: Record<string, string | undefined>;
  readonly relay?: EventRelayOptions;
}

@Module({})
export class AppModule {
  static forRoot(options: AppModuleOptions = {}): DynamicModule {
    const configModule = ConfigModule.forRoot({
      isGlobal: true,
      cache: true,
    });
    const env = options.env ?? process.env;
    const cfg = resolveApprovalConfig(env);

    const rabbitMQ = RabbitMQModule.forRootAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
      useFactory: () => {
        const resolved = resolveApprovalConfig(env);
        return {
          queue: resolved.rabbitmqQueue,
          exchange: resolved.rabbitmqExchange,
        };
      },
    });

    return {
      module: AppModule,
      imports: [
        CqrsModule.forRoot(),
        configModule,
        DatabaseModule,
        DatabaseModule.forFeature([
          {
            repository: ApprovalRequestPersistenceRepository,
            collection: cfg.approvalCollection,
          },
          {
            repository: ApprovalScopePersistenceRepository,
            collection: cfg.approvalScopeCollection,
          },
        ]),
        rabbitMQ,
        EventPublishModule.forRoot({
          exchange: cfg.rabbitmqExchange,
          ...(options.relay !== undefined ? { relay: options.relay } : {}),
        }),
        EventPublishModule.forFeature([
          ApprovalRequestCreatedEvent,
          ApprovalRequestApprovedEvent,
          ApprovalRequestRejectedEvent,
        ]),
        EventConsumeModule.forRoot(),
        ServiceDiscoveryModule.forRoot(),
        ApprovalPresentationModule,
        HealthModule.forRootAsync({
          imports: [DatabaseModule, rabbitMQ],
          inject: [getDatabaseConnectionToken(), RabbitMQService],
          useFactory: (
            connection: DatabaseConnection,
            rabbit: RabbitMQService,
          ) => ({
            indicators: [
              createDatabaseIndicator(connection),
              {
                name: 'rabbitmq',
                probes: ['ready'],
                check: async () => ({ status: rabbit.isReady ? 'up' : 'down' }),
              },
            ],
          }),
        }),
      ],
      providers: [
        { provide: APPROVAL_TRANSACTION_RUNNER, useExisting: UnitOfWork },
        {
          provide: APPROVAL_CONFIG,
          useFactory: () => resolveApprovalConfig(env),
        },
        {
          provide: APPROVAL_REQUEST_REPOSITORY,
          inject: [ApprovalRequestPersistenceRepository, UnitOfWork],
          useFactory: (
            persistence: ApprovalRequestPersistenceRepository,
            uow: UnitOfWork,
          ) => new MongoApprovalRequestRepository(persistence, uow),
        },
        {
          provide: APPROVAL_SCOPE_REPOSITORY,
          inject: [ApprovalScopePersistenceRepository, UnitOfWork],
          useFactory: (
            persistence: ApprovalScopePersistenceRepository,
            uow: UnitOfWork,
          ) => new MongoApprovalScopeRepository(persistence, uow),
        },
        {
          provide: AUTHORIZATION_CHECKER,
          inject: [APPROVAL_CONFIG],
          useFactory: (config: ApprovalConfig) =>
            new ServiceAuthorizationChecker(config.registryUrl),
        },
        {
          provide: APPROVAL_PRECHECK,
          inject: [APPROVAL_CONFIG],
          useFactory: (config: ApprovalConfig) =>
            new ServiceApprovalPrecheck(
              config.registryUrl,
              config.precheckRules,
            ),
        },
        OutboxApprovalEventPublisher,
        {
          provide: APPROVAL_EVENT_PUBLISHER,
          useExisting: OutboxApprovalEventPublisher,
        },
        {
          provide: APPROVAL_CLOCK,
          useValue: { now: () => new Date() },
        },
        {
          provide: APPROVAL_ID_GENERATOR,
          useValue: { next: () => randomUUID() },
        },
        IngestApprovalHandler,
        ApproveApprovalHandler,
        RejectApprovalHandler,
        ListInboxApprovalsHandler,
        ListMineApprovalsHandler,
        ListAllApprovalsHandler,
        GetApprovalHandler,
        GetApprovalStatusHandler,
        ListPendingApprovalsHandler,
      ],
    };
  }
}
