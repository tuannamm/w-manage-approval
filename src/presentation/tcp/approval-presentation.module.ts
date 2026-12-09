import { Module } from '@nestjs/common';
import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';
import { ApprovalCommandsController } from '../commands/approval-commands.controller';
import { ApprovalRpcController } from './approval-rpc.controller';

@Module({
  imports: [GatewayRpcModule.forRoot()],
  controllers: [ApprovalRpcController, ApprovalCommandsController],
})
export class ApprovalPresentationModule {}
