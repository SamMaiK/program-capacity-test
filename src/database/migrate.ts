import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Pool } from 'pg';
import { databaseUrl } from '../config';
import { databaseErrorCode, inTransaction } from './database';

export async function migrate(pool: Pool): Promise<void> {
  const sql = await readFile(join(__dirname, '../../migrations/001_initial.sql'), 'utf8');
  await inTransaction(pool, (client) => client.query(sql));
}

async function main(): Promise<void> {
  const pool = new Pool({ connectionString: databaseUrl() });
  try {
    await migrate(pool);
    console.log('Database schema is ready.');
  } catch (error) {
    throw new Error(`Database migration failed (${databaseErrorCode(error) ?? 'unknown'})`);
  } finally {
    await pool.end();
  }
}

if (require.main === module) {
  void main().catch((error: unknown) => {
    console.error(error);
    process.exitCode = 1;
  });
}
