import { loadConfig } from './config';

const base = {
  AMQP_URL: 'amqp://x',
  ES_URL: 'http://es:9200',
  INTERNAL_SECRET: 's',
  CHAT_SERVICE_URL: 'http://chat:3000',
  AUTH_JWKS_URL: 'http://auth:3010/.well-known/jwks.json',
};

describe('loadConfig', () => {
  it('applies defaults', () => {
    expect(loadConfig(base)).toEqual({
      amqpUrl: 'amqp://x',
      esUrl: 'http://es:9200',
      esIndex: 'messages',
      internalSecret: 's',
      chatServiceUrl: 'http://chat:3000',
      jwksUrl: 'http://auth:3010/.well-known/jwks.json',
      jwtIssuer: 'auth-service',
      jwtAudience: 'realtime-chat',
      retryTtlMs: 10000,
      prefetch: 10,
      maxAttempts: 3,
      reconnectDelayMs: 1000,
    });
  });

  it('reads overrides', () => {
    expect(loadConfig({ ...base, ES_INDEX: 'm2', RETRY_TTL_MS: '200', PREFETCH: '4', MAX_ATTEMPTS: '2' })).toMatchObject({
      esIndex: 'm2',
      retryTtlMs: 200,
      prefetch: 4,
      maxAttempts: 2,
    });
  });

  it.each(['AMQP_URL', 'ES_URL', 'INTERNAL_SECRET', 'CHAT_SERVICE_URL', 'AUTH_JWKS_URL'])('requires %s', (name) => {
    const env: Record<string, string> = { ...base };
    delete env[name];
    expect(() => loadConfig(env)).toThrow(`${name} is required`);
  });

  it.each(['RETRY_TTL_MS', 'PREFETCH', 'MAX_ATTEMPTS', 'RECONNECT_DELAY_MS'])('rejects a bad %s', (name) => {
    expect(() => loadConfig({ ...base, [name]: '0' })).toThrow(`${name} must be a positive integer`);
    expect(() => loadConfig({ ...base, [name]: 'abc' })).toThrow(`${name} must be a positive integer`);
  });
});
