import { loadConfig } from './config';

const base = { AMQP_URL: 'amqp://x', INTERNAL_SECRET: 's' };

describe('loadConfig', () => {
  it('applies defaults', () => {
    expect(loadConfig(base)).toEqual({
      amqpUrl: 'amqp://x',
      internalSecret: 's',
      retryTtlMs: 10000,
      prefetch: 10,
      maxAttempts: 3,
      reconnectDelayMs: 1000,
    });
  });

  it('reads overrides', () => {
    expect(loadConfig({ ...base, RETRY_TTL_MS: '200', PREFETCH: '4', MAX_ATTEMPTS: '2' })).toMatchObject({
      retryTtlMs: 200,
      prefetch: 4,
      maxAttempts: 2,
    });
  });

  it.each(['AMQP_URL', 'INTERNAL_SECRET'])('requires %s', (name) => {
    const env: Record<string, string> = { ...base };
    delete env[name];
    expect(() => loadConfig(env)).toThrow(`${name} is required`);
  });

  it.each(['RETRY_TTL_MS', 'PREFETCH', 'MAX_ATTEMPTS', 'RECONNECT_DELAY_MS'])('rejects a bad %s', (name) => {
    expect(() => loadConfig({ ...base, [name]: '0' })).toThrow(`${name} must be a positive integer`);
    expect(() => loadConfig({ ...base, [name]: 'abc' })).toThrow(`${name} must be a positive integer`);
  });
});
