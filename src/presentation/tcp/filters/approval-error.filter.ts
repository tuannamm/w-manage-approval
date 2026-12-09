import { DatabaseError } from '@lib-infrastructure/database';
import type { GatewayRpcError } from '@lib-infrastructure/gateway-rpc';
import {
  createGatewayErrorFilter,
  statusFromTable,
} from '@lib-infrastructure/gateway-rpc/worker';
import {
  ApplicationError,
  type ApplicationErrorCode,
} from '../../../application/errors/application-error';

const STATUS: Record<ApplicationErrorCode, number> = {
  VALIDATION_ERROR: 400,
  FORBIDDEN: 403,
  APPROVAL_NOT_FOUND: 404,
  ALREADY_DECIDED: 409,
  APPROVAL_PRECHECK_REJECTED: 409,
  DEPENDENCY_UNAVAILABLE: 503,
};

const statusOf = statusFromTable(STATUS);

export function mapApprovalError(error: unknown): GatewayRpcError | undefined {
  if (error instanceof DatabaseError) {
    return { statusCode: 503, code: error.code, message: error.message };
  }
  if (error instanceof ApplicationError) {
    return {
      statusCode: statusOf(error.code),
      code: error.code,
      message: error.message,
      ...(error.details !== undefined ? { details: error.details } : {}),
    };
  }
  return undefined;
}

export const ApprovalErrorFilter = createGatewayErrorFilter({
  service: 'approval service',
  map: mapApprovalError,
});
