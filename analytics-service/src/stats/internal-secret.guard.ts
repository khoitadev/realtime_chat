import { timingSafeEqual } from 'crypto';
import { CanActivate, ExecutionContext, Inject, Injectable, UnauthorizedException } from '@nestjs/common';
import { AnalyticsConfig, CONFIG } from '../config';

/** Service-to-service auth: this API is internal and is deliberately not routed by the gateway. */
@Injectable()
export class InternalSecretGuard implements CanActivate {
  constructor(@Inject(CONFIG) private readonly config: AnalyticsConfig) {}

  canActivate(context: ExecutionContext): boolean {
    const header = context.switchToHttp().getRequest().headers['x-internal-secret'];
    const given = Buffer.from(typeof header === 'string' ? header : '');
    const expected = Buffer.from(this.config.internalSecret);
    if (given.length !== expected.length || !timingSafeEqual(given, expected)) {
      throw new UnauthorizedException('Invalid internal secret');
    }
    return true;
  }
}
