import { Module } from '@nestjs/common';
import { PrismaService } from '../prisma/prisma.service';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** auth-service checks: postgres. */
@Module({
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [PrismaService],
      useFactory: (prisma: PrismaService): HealthCheck[] => [
        {
          name: 'postgres',
          run: async () => {
            await prisma.$queryRaw`SELECT 1`;
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
