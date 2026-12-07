import { Module } from '@nestjs/common';
import { PassportModule } from '@nestjs/passport';
import { CONFIG, SearchConfig } from '../config';
import { JWKS_OPTIONS, JwksService } from './jwks.service';
import { JWT_VERIFY_OPTIONS, JwtStrategy } from './jwt.strategy';

@Module({
  imports: [PassportModule],
  providers: [
    {
      provide: JWKS_OPTIONS,
      inject: [CONFIG],
      useFactory: (c: SearchConfig) => ({
        url: c.jwksUrl,
        ttlMs: 10 * 60_000,
        minRefetchMs: 10_000,
      }),
    },
    {
      provide: JWT_VERIFY_OPTIONS,
      inject: [CONFIG],
      useFactory: (c: SearchConfig) => ({ issuer: c.jwtIssuer, audience: c.jwtAudience }),
    },
    JwksService,
    JwtStrategy,
  ],
  exports: [JwksService],
})
export class AuthModule {}
