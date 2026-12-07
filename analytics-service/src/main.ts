import 'reflect-metadata';
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  // SIGTERM/SIGINT: finish the in-flight messages, then close the channel and Prisma.
  app.enableShutdownHooks();
  const port = Number(process.env.PORT ?? 3030);
  await app.listen(port);
  new Logger('Bootstrap').log(`analytics-service listening on ${port}`);
}

bootstrap().catch((err) => {
  new Logger('Bootstrap').error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
