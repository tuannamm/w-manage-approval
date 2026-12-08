import { Injectable, type OnModuleDestroy } from '@nestjs/common';
import { ServiceRpcClient } from '@org/service-discovery-client';
import type { AuthorizationCheckerPort } from '../../application/ports/approval.ports';

@Injectable()
export class ServiceAuthorizationChecker
  implements AuthorizationCheckerPort, OnModuleDestroy
{
  private readonly rpc: ServiceRpcClient;

  constructor(registryUrl: string) {
    this.rpc = new ServiceRpcClient({ registryUrl });
  }

  async hasPermission(userId: string, permission: string): Promise<boolean> {
    const result = await this.rpc.send<
      { userId: string; permission: string },
      { allowed: boolean }
    >('w-authorization', 'authorization.users.hasPermission', {
      userId,
      permission,
    });
    if (!result || typeof result.allowed !== 'boolean') {
      throw new Error(
        'Invalid response from authorization.users.hasPermission',
      );
    }
    return result.allowed;
  }

  onModuleDestroy(): void {
    this.rpc.close();
  }
}
