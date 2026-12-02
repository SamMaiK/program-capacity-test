export function requiredEnvironment(name: string): string {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} must be set`);
  }
  return value;
}

export function localDatabaseUrl(host = '127.0.0.1'): string {
  const password = encodeURIComponent(requiredEnvironment('POSTGRES_PASSWORD'));
  return `postgresql://capacity:${password}@${host}:5432/program_capacity`;
}

export function databaseUrl(): string {
  return process.env.DATABASE_URL || localDatabaseUrl(process.env.POSTGRES_HOST || undefined);
}
