import 'reflect-metadata';
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { CONFIG, NotificationConfig } from './config';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  // SIGTERM/SIGINT: finish the in-flight message, then close the channel and Redis.
  app.enableShutdownHooks();
  // A health-only HTTP listener: AppModule declares no business routes.
  const { healthPort } = app.get<NotificationConfig>(CONFIG);
  await app.listen(healthPort);
  new Logger('Bootstrap').log(`notification-service started; health on ${healthPort}`);
}

bootstrap().catch((err) => {
  new Logger('Bootstrap').error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
