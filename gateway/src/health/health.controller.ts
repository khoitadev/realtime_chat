import {
  Controller,
  Get,
  Inject,
  Logger,
  ServiceUnavailableException,
} from '@nestjs/common';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, HealthReport, runChecks } from './health';

/**
 * Generic: the service-specific checks come from the HEALTH_CHECKS token, so this file is
 * identical in every service. No auth on either endpoint.
 */
@Controller('health')
export class HealthController {
  private readonly logger = new Logger(HealthController.name);

  constructor(
    @Inject(HEALTH_CHECKS) private readonly checks: HealthCheck[],
    @Inject(HEALTH_TIMEOUT_MS) private readonly timeoutMs: number,
  ) {}

  /** The process answers; checks nothing else. */
  @Get('live')
  live(): { status: 'ok' } {
    return { status: 'ok' };
  }

  /** 200 with the report when every check is up, else 503 whose body is still the report. */
  @Get('ready')
  async ready(): Promise<HealthReport> {
    const report = await runChecks(this.checks, this.timeoutMs, (name, err) =>
      this.logger.warn(
        `health check ${name} failed: ${err instanceof Error ? err.message : String(err)}`,
      ),
    );
    // An object passed to an HttpException becomes the response body as-is.
    if (report.status !== 'ok') throw new ServiceUnavailableException(report);
    return report;
  }
}
