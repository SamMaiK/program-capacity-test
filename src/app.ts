import { Logger, Module } from '@nestjs/common';
import { APP_FILTER, NestFactory } from '@nestjs/core';
import { NestNodeApplication, NodeAdapter } from '@nestjs/platform-node';
import { Pool } from 'pg';
import { API_TOKEN, ApiTokenGuard } from './auth/api-token.guard';
import { databaseUrl, requiredEnvironment } from './config';
import { databaseErrorCode, DATABASE_POOL } from './database/database';
import { HttpDatabaseFailureFilter } from './database/http-database-failure.filter';
import { ReconciliationConsumer } from './kafka/reconciliation-consumer';
import { EXCHANGE_RATES, parseExchangeRates } from './programs/exchange-rates';
import { ProgramsController } from './programs/programs.controller';
import { ProgramsService } from './programs/programs.service';

@Module({
  controllers: [ProgramsController],
  providers: [
    ApiTokenGuard,
    ProgramsService,
    ReconciliationConsumer,
    { provide: APP_FILTER, useClass: HttpDatabaseFailureFilter },
    { provide: API_TOKEN, useFactory: () => requiredEnvironment('API_TOKEN') },
    { provide: EXCHANGE_RATES, useFactory: () => parseExchangeRates(process.env.EXCHANGE_RATES) },
    {
      provide: DATABASE_POOL,
      useFactory: () => {
        const pool = new Pool({
          connectionString: databaseUrl(),
          connectionTimeoutMillis: 5_000,
          lock_timeout: 3_000,
          statement_timeout: 10_000,
        });
        pool.on('error', (error) => {
          Logger.error({ event: 'pool_error', code: databaseErrorCode(error) }, 'PostgreSQL');
        });
        return pool;
      },
    },
  ],
})
class AppModule {}

export function createApplication(): Promise<NestNodeApplication> {
  return NestFactory.create<NestNodeApplication>(AppModule, new NodeAdapter(), {
    abortOnError: false,
  });
}
