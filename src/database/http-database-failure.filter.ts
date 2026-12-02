import {
  ArgumentsHost, Catch, InternalServerErrorException, Logger, ServiceUnavailableException,
} from '@nestjs/common';
import { BaseExceptionFilter, HttpAdapterHost } from '@nestjs/core';
import { randomUUID } from 'node:crypto';
import { DatabaseError } from 'pg';
import { databaseErrorCode } from './database';

const unavailableCodes = new Set([
  'ECONNREFUSED', 'ECONNRESET', 'EHOSTUNREACH', 'ENETUNREACH', 'ENOTFOUND',
  'EAI_AGAIN', 'EPIPE', 'ETIMEDOUT', '53300', '55P03', '57014', '57P01', '57P02', '57P03',
]);

export function isDatabaseUnavailable(error: unknown): boolean {
  if (error instanceof AggregateError) {
    return error.errors.length > 0 && error.errors.every(isDatabaseUnavailable);
  }
  if (!(error instanceof Error)) {
    return false;
  }
  const code = databaseErrorCode(error);
  return (code !== undefined && (code.startsWith('08') || unavailableCodes.has(code)))
    || /^(connection terminated|timeout exceeded when trying to connect|query read timeout)/i.test(error.message);
}

@Catch()
export class HttpDatabaseFailureFilter extends BaseExceptionFilter {
  constructor(adapterHost: HttpAdapterHost) {
    super(adapterHost.httpAdapter);
  }

  override catch(exception: unknown, host: ArgumentsHost): void {
    if (isDatabaseUnavailable(exception)) {
      super.catch(new ServiceUnavailableException('Database unavailable'), host);
      return;
    }
    if (exception instanceof DatabaseError) {
      const requestId = randomUUID();
      host.switchToHttp().getResponse<{ setHeader(name: string, value: string): void }>()
        .setHeader('X-Request-Id', requestId);
      Logger.error({ event: 'database_error', code: databaseErrorCode(exception), requestId }, HttpDatabaseFailureFilter.name);
      super.catch(new InternalServerErrorException(), host);
      return;
    }
    super.catch(exception, host);
  }
}
