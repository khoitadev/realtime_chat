import { errors } from '@elastic/elasticsearch';

/**
 * A 4xx from Elasticsearch (other than 429) means the document itself is refused and retrying
 * cannot help; everything else (unreachable, 5xx, 429, unknown) is assumed transient.
 */
export function classifyError(err: unknown): 'retry' | 'poison' {
  if (err instanceof errors.ResponseError) {
    const status = err.statusCode;
    if (status !== undefined && status >= 400 && status < 500 && status !== 429) return 'poison';
  }
  return 'retry';
}
