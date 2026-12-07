import { errors } from '@elastic/elasticsearch';
import { classifyError } from './classify-error';

const responseError = (statusCode: number) =>
  new errors.ResponseError({ statusCode, body: {}, headers: {}, meta: {} as never, warnings: null });

describe('classifyError', () => {
  it.each([400, 404, 409])('treats ES %i as poison', (status) => {
    expect(classifyError(responseError(status))).toBe('poison');
  });

  it.each([429, 500, 503])('treats ES %i as retryable', (status) => {
    expect(classifyError(responseError(status))).toBe('retry');
  });

  it('treats connection errors and plain errors as retryable', () => {
    expect(classifyError(new errors.ConnectionError('refused', {} as never))).toBe('retry');
    expect(classifyError(new Error('boom'))).toBe('retry');
    expect(classifyError('string')).toBe('retry');
  });
});
