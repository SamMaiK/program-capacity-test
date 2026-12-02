import {
  BadRequestException,
  ConflictException,
  Inject,
  Injectable,
  NotFoundException,
  OnApplicationShutdown,
  UnprocessableEntityException,
} from '@nestjs/common';
import { createHash } from 'node:crypto';
import { Pool, PoolClient } from 'pg';
import { DATABASE_POOL, inTransaction } from '../database/database';
import { fractionDigits, fromMinorUnits, isCurrency, MAX_MINOR_AMOUNT, toMinorUnits } from './amounts';
import { convertMinorUnits, EXCHANGE_RATES, ExchangeRate } from './exchange-rates';
import { isIdentifier } from './identifiers';

interface ProgramRow {
  currency: string;
  credit_limit_minor: string;
}

interface ReservationInput {
  invoiceId: string;
  amount: string;
  currency: string;
}

export interface Availability {
  currency: string;
  available: string;
}

export interface ReconciliationSnapshot {
  programId: string;
  currency: string;
  snapshotVersion: string;
  creditLimitMinor: string;
  reservations: (
    | { invoiceId: string; status: 'RESERVED'; amountMinor: string }
    | { invoiceId: string; status: 'REPAID' }
  )[];
}

interface KafkaPosition {
  topic: string;
  partition: number;
  offset: string;
}

type ReconciliationConflict =
  | 'missing_active_invoices'
  | 'repaid_invoices_reserved'
  | 'snapshot_version_conflict';

interface ReconciliationRejection {
  reason: ReconciliationConflict;
  invoiceIds: string[];
}

function snapshotFingerprint(snapshot: ReconciliationSnapshot): string {
  const invoices = snapshot.reservations.map((entry) => JSON.stringify([
    entry.invoiceId,
    entry.status,
    entry.status === 'RESERVED' ? BigInt(entry.amountMinor).toString() : null,
  ])).sort();
  const content = JSON.stringify([snapshot.currency, BigInt(snapshot.creditLimitMinor).toString(), invoices]);
  return createHash('sha256').update(content).digest('hex');
}

function reservationInput(body: unknown): ReservationInput {
  if (!body || typeof body !== 'object') {
    throw new BadRequestException('A reservation body is required');
  }

  const { invoiceId, amount, currency } = body as Partial<ReservationInput>;
  if (!isIdentifier(invoiceId)) {
    throw new BadRequestException('Provide an invoiceId of 1 to 100 characters');
  }
  if (typeof amount !== 'string' || amount.length > 24 || !/^\d+(?:\.\d+)?$/.test(amount)) {
    throw new BadRequestException('Provide the amount as a positive decimal string');
  }
  if (!isCurrency(currency)) {
    throw new BadRequestException('Provide a supported currency code');
  }
  return { invoiceId, amount, currency };
}

@Injectable()
export class ProgramsService implements OnApplicationShutdown {
  constructor(
    @Inject(DATABASE_POOL) private readonly pool: Pool,
    @Inject(EXCHANGE_RATES) private readonly rates: ReadonlyMap<string, ExchangeRate>,
  ) {}

  async availability(programId: string): Promise<Availability> {
    const { rows } = await this.pool.query<{ currency: string; available_minor: string }>(
      `SELECT p.currency,
              GREATEST(p.credit_limit_minor - COALESCE(SUM(r.amount_minor), 0), 0)::text
                AS available_minor
         FROM programs p
         LEFT JOIN reservations r ON r.program_id = p.id AND r.status = 'RESERVED'
        WHERE p.id = $1
        GROUP BY p.id`,
      [programId],
    );
    const row = rows[0];
    if (!row) {
      throw new NotFoundException('Program not found');
    }
    return {
      currency: row.currency,
      available: fromMinorUnits(BigInt(row.available_minor), fractionDigits(row.currency)),
    };
  }

  async reserve(programId: string, requestKey: string, body: unknown): Promise<ReservationInput> {
    const { invoiceId, amount, currency } = reservationInput(body);
    const sourceDigits = fractionDigits(currency);
    const invoiceMinor = toMinorUnits(amount, sourceDigits);
    const fingerprint = JSON.stringify(['reserve', invoiceId, currency, invoiceMinor.toString()]);
    return this.runIdempotently(programId, requestKey, fingerprint, async (client, program) => {
      const targetDigits = fractionDigits(program.currency);
      let reservedMinor = invoiceMinor;
      if (currency !== program.currency) {
        const rate = this.rates.get(`${currency}:${program.currency}`);
        if (!rate) {
          throw new UnprocessableEntityException('An exchange rate is required for this currency pair');
        }
        reservedMinor = convertMinorUnits(invoiceMinor, sourceDigits, targetDigits, rate);
        if (reservedMinor <= 0n || reservedMinor > MAX_MINOR_AMOUNT) {
          throw new UnprocessableEntityException('The converted amount is outside the supported range');
        }
      }
      const { rows: [totals] } = await client.query<{ used_minor: string; invoice_status: string | null }>(
        `SELECT COALESCE(SUM(amount_minor) FILTER (WHERE status = 'RESERVED'), 0)::text AS used_minor,
                MAX(status) FILTER (WHERE invoice_id = $2) AS invoice_status
         FROM reservations WHERE program_id = $1`,
        [programId, invoiceId],
      );
      if (totals.invoice_status === 'REPAID') {
        throw new ConflictException('This invoice has already been repaid');
      }
      if (totals.invoice_status === 'RESERVED') {
        throw new ConflictException('This invoice already has an active reservation');
      }
      if (BigInt(program.credit_limit_minor) - BigInt(totals.used_minor) < reservedMinor) {
        throw new ConflictException('Insufficient available capacity');
      }

      await client.query(
        'INSERT INTO reservations (program_id, invoice_id, amount_minor) VALUES ($1, $2, $3)',
        [programId, invoiceId, reservedMinor.toString()],
      );
      return { invoiceId, amount: fromMinorUnits(reservedMinor, targetDigits), currency: program.currency };
    });
  }

  async release(programId: string, requestKey: string, invoiceId: string): Promise<void> {
    const fingerprint = JSON.stringify(['release', invoiceId]);
    await this.runIdempotently(programId, requestKey, fingerprint, async (client) => {
      const updated = await client.query(
        `UPDATE reservations SET status = 'REPAID'
         WHERE program_id = $1 AND invoice_id = $2 AND status = 'RESERVED'`,
        [programId, invoiceId],
      );
      if (updated.rowCount === 0) {
        const { rows } = await client.query(
          'SELECT 1 FROM reservations WHERE program_id = $1 AND invoice_id = $2',
          [programId, invoiceId],
        );
        if (rows.length === 0) {
          throw new NotFoundException('Reservation not found');
        }
      }
      return null;
    });
  }

  private async runIdempotently<T>(
    programId: string,
    requestKey: string,
    fingerprint: string,
    mutate: (client: PoolClient, program: ProgramRow) => Promise<T>,
  ): Promise<T> {
    return inTransaction(this.pool, async (client) => {
      const program = await this.lockProgram(client, programId);
      const { rows: [previous] } = await client.query<{ fingerprint: string; response: T }>(
        'SELECT fingerprint, response FROM http_idempotency WHERE program_id = $1 AND request_key = $2',
        [programId, requestKey],
      );
      if (previous) {
        if (previous.fingerprint !== fingerprint) {
          throw new ConflictException('This Idempotency-Key is already used for a different request');
        }
        return previous.response;
      }

      const response = await mutate(client, program);
      await client.query(
        'INSERT INTO http_idempotency (program_id, request_key, fingerprint, response) VALUES ($1, $2, $3, $4::jsonb)',
        [programId, requestKey, fingerprint, JSON.stringify(response)],
      );
      return response;
    });
  }

  async applyReconciliation(
    snapshot: ReconciliationSnapshot,
    position: KafkaPosition,
  ): Promise<ReconciliationRejection | undefined> {
    return inTransaction(this.pool, async (client) => {
      if (!await this.advancePosition(client, position)) {
        return;
      }

      const { rows: [current] } = await client.query<{
        snapshot_version: string | null;
        snapshot_fingerprint: string | null;
      }>(
        'SELECT snapshot_version, snapshot_fingerprint FROM programs WHERE id = $1 FOR UPDATE',
        [snapshot.programId],
      );
      const version = BigInt(snapshot.snapshotVersion);
      const appliedVersion = current?.snapshot_version == null ? null : BigInt(current.snapshot_version);
      if (appliedVersion !== null && version < appliedVersion) {
        return;
      }

      const fingerprint = snapshotFingerprint(snapshot);
      if (version === appliedVersion) {
        if (fingerprint === current.snapshot_fingerprint) {
          return;
        }
        const reason = 'snapshot_version_conflict';
        await this.saveRejection(client, position, reason, []);
        return { reason, invoiceIds: [] };
      }
      const invoiceIds = snapshot.reservations.map((reservation) => reservation.invoiceId);
      const activeIds = snapshot.reservations
        .filter((reservation) => reservation.status === 'RESERVED')
        .map((reservation) => reservation.invoiceId);
      const { rows: conflicts } = await client.query<{ invoice_id: string; status: string }>(
        `SELECT invoice_id, status FROM reservations
         WHERE program_id = $1 AND (
           (status = 'RESERVED' AND NOT (invoice_id = ANY($2::text[])))
           OR (status = 'REPAID' AND invoice_id = ANY($3::text[]))
         )
         ORDER BY status DESC, invoice_id`,
        [snapshot.programId, invoiceIds, activeIds],
      );
      if (conflicts.length > 0) {
        const status = conflicts[0].status;
        const reason = status === 'RESERVED' ? 'missing_active_invoices' : 'repaid_invoices_reserved';
        const conflictingIds = conflicts.filter((row) => row.status === status).map((row) => row.invoice_id);
        await this.saveRejection(client, position, reason, conflictingIds);
        return { reason, invoiceIds: conflictingIds };
      }

      await client.query(
        `INSERT INTO programs (id, currency, credit_limit_minor, snapshot_version, snapshot_fingerprint)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (id) DO UPDATE SET
           currency = EXCLUDED.currency,
           credit_limit_minor = EXCLUDED.credit_limit_minor,
           snapshot_version = EXCLUDED.snapshot_version,
           snapshot_fingerprint = EXCLUDED.snapshot_fingerprint`,
        [snapshot.programId, snapshot.currency, snapshot.creditLimitMinor, snapshot.snapshotVersion, fingerprint],
      );
      if (invoiceIds.length > 0) {
        const amounts = snapshot.reservations.map((reservation) =>
          reservation.status === 'RESERVED' ? reservation.amountMinor : null);
        const statuses = snapshot.reservations.map((reservation) => reservation.status);
        await client.query(
          `INSERT INTO reservations (program_id, invoice_id, amount_minor, status)
           SELECT $1, invoice_id, amount_minor, status
             FROM unnest($2::text[], $3::bigint[], $4::text[]) AS incoming(invoice_id, amount_minor, status)
           ON CONFLICT (program_id, invoice_id) DO UPDATE SET
             amount_minor = COALESCE(EXCLUDED.amount_minor, reservations.amount_minor),
             status = EXCLUDED.status`,
          [snapshot.programId, invoiceIds, amounts, statuses],
        );
      }
    });
  }

  async rejectInvalidReconciliation(position: KafkaPosition): Promise<boolean> {
    return inTransaction(this.pool, async (client) => {
      if (!await this.advancePosition(client, position)) {
        return false;
      }
      await this.saveRejection(client, position, 'invalid_message', []);
      return true;
    });
  }

  private async advancePosition(client: PoolClient, position: KafkaPosition): Promise<boolean> {
    const progress = await client.query(
      `INSERT INTO reconciliation_positions (topic, partition_id, last_offset)
       VALUES ($1, $2, $3)
       ON CONFLICT (topic, partition_id) DO UPDATE SET last_offset = EXCLUDED.last_offset
       WHERE reconciliation_positions.last_offset < EXCLUDED.last_offset`,
      [position.topic, position.partition, position.offset],
    );
    return progress.rowCount !== 0;
  }

  private async saveRejection(
    client: PoolClient,
    position: KafkaPosition,
    reason: 'invalid_message' | ReconciliationConflict,
    invoiceIds: string[],
  ): Promise<void> {
    await client.query(
      `INSERT INTO reconciliation_rejections (topic, partition_id, record_offset, reason, invoice_ids)
       VALUES ($1, $2, $3, $4, $5)`,
      [position.topic, position.partition, position.offset, reason, invoiceIds],
    );
  }

  async onApplicationShutdown(): Promise<void> {
    await this.pool.end();
  }

  private async lockProgram(client: PoolClient, programId: string): Promise<ProgramRow> {
    const { rows } = await client.query<ProgramRow>(
      'SELECT currency, credit_limit_minor FROM programs WHERE id = $1 FOR UPDATE',
      [programId],
    );
    if (!rows[0]) {
      throw new NotFoundException('Program not found');
    }
    return rows[0];
  }
}
