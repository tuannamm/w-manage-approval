import { Module } from '@nestjs/common';
import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';
import { ApprovalEventsController } from '../events/approval-events.controller';
import { ApprovalRpcController } from './approval-rpc.controller';

@Module({
  imports: [GatewayRpcModule.forRoot()],
  controllers: [ApprovalRpcController, ApprovalEventsController],
})
export class ApprovalPresentationModule {}
