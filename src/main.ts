import 'reflect-metadata';
import { createApplication } from './app';

async function main(): Promise<void> {
  const app = await createApplication();
  app.enableShutdownHooks();
  try {
    await app.listen(Number(process.env.PORT ?? '3000'), process.env.HOST ?? '127.0.0.1');
  } catch (error) {
    await app.close();
    throw error;
  }
}

void main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
