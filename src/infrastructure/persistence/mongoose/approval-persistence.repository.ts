import { MongoDBRepository } from '@lib-infrastructure/database';
import {
  ApprovalRequestPersistenceEntity,
  ApprovalScopePersistenceEntity,
} from './approval-request-persistence.entity';

export class ApprovalRequestPersistenceRepository extends MongoDBRepository<ApprovalRequestPersistenceEntity> {
  readonly entity = ApprovalRequestPersistenceEntity;
  getModel() {
    return this.model;
  }
  override async onModuleInit(): Promise<void> {
    await super.onModuleInit();
    await this.ensureIndexes();
  }
}

export class ApprovalScopePersistenceRepository extends MongoDBRepository<ApprovalScopePersistenceEntity> {
  readonly entity = ApprovalScopePersistenceEntity;
  getModel() {
    return this.model;
  }
}
