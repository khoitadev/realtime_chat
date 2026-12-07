import { decodeCursor, encodeCursor, InvalidCursorError } from './cursor';

const b64 = (s: string) => Buffer.from(s).toString('base64url');

describe('cursor codec', () => {
  it('round-trips sort values', () => {
    const sort = [1.5, 1700000000000, 'm-1'];
    expect(decodeCursor(encodeCursor(sort))).toEqual(sort);
  });

  it.each([
    ['non-base64url', '!!!'],
    ['non-JSON', b64('not json')],
    ['non-array', b64('{"a":1}')],
    ['wrong length', b64('[1,2]')],
    ['wrong element types', b64('["a",2,3]')],
    ['overflowing createdAt', b64('[1,1e30,"x"]')],
    ['fractional createdAt', b64('[1,1.5,"x"]')],
    ['non-finite score', b64('[1e999,1,"x"]')],
  ])('rejects %s', (_label, raw) => {
    expect(() => decodeCursor(raw)).toThrow(InvalidCursorError);
  });
});
