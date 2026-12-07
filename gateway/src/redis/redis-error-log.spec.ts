import { rateLimitedWarn } from './redis-error-log';

describe('rateLimitedWarn', () => {
  afterEach(() => jest.useRealTimers());

  it('logs the first message, drops repeats within the interval, logs a changed message at once', () => {
    jest.useFakeTimers({ now: 0 });
    const logged: string[] = [];
    const warn = rateLimitedWarn({ warn: (m) => logged.push(m) }, 1000);

    warn('a');
    warn('a');
    jest.setSystemTime(999);
    warn('a');
    expect(logged).toEqual(['a']);

    warn('b');
    expect(logged).toEqual(['a', 'b']);

    jest.setSystemTime(2000);
    warn('b');
    expect(logged).toEqual(['a', 'b', 'b']);
  });
});
