import { ChatStub, startChatStub } from '../../test/chat-stub';
import { ChatUnavailableError, InternalChatClient } from './internal-chat.client';

describe('InternalChatClient (real HTTP stub)', () => {
  let stub: ChatStub;
  let client: InternalChatClient;

  beforeAll(async () => {
    stub = await startChatStub();
  });
  afterAll(async () => {
    await stub.close();
  });
  beforeEach(() => {
    stub.setDown('ok');
    client = new InternalChatClient(stub.url, 'sekret', 200);
  });

  it('returns true for a member and false for a non-member', async () => {
    stub.setMember('r1', 'u1', true);
    await expect(client.checkMembership('r1', 'u1')).resolves.toBe(true);
    await expect(client.checkMembership('r1', 'u2')).resolves.toBe(false);
  });

  it('sends the x-internal-secret header', async () => {
    await client.checkMembership('r1', 'u1');
    expect(stub.lastSecret()).toBe('sekret');
  });

  it.each(['a/b', 'x?y=1', '../../admin', '%2e%2e'])('percent-encodes %p as a single path segment', async (evil) => {
    stub.setMember(evil, evil, true);
    await expect(client.checkMembership(evil, evil)).resolves.toBe(true);
    expect(stub.lastPath()).toBe(
      `/internal/rooms/${encodeURIComponent(evil)}/members/${encodeURIComponent(evil)}`,
    );
  });

  it.each(['.', '..'])('treats the dot segment %p as a non-member without calling chat-service', async (seg) => {
    const before = stub.hits();
    await expect(client.checkMembership(seg, 'u1')).resolves.toBe(false);
    await expect(client.checkMembership('r1', seg)).resolves.toBe(false);
    expect(stub.hits()).toBe(before);
  });

  it('maps a 500 to ChatUnavailableError', async () => {
    stub.setDown('error500');
    await expect(client.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
  });

  it('maps a timeout to ChatUnavailableError', async () => {
    stub.setDown('hang');
    await expect(client.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
  });

  it('does not follow redirects: a 302 is ChatUnavailableError', async () => {
    stub.setDown('redirect');
    const before = stub.hits();
    await expect(client.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
    expect(stub.hits()).toBe(before + 1);
  });

  it.each([
    ['string "true"', '{"isMember":"true"}'],
    ['missing field', '{}'],
    ['number 1', '{"isMember":1}'],
    ['null', '{"isMember":null}'],
    ['not json', 'not json'],
    ['empty body', ''],
  ])('fails closed on a 200 with a malformed isMember (%s)', async (_name, body) => {
    stub.setRaw(200, body);
    await expect(client.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
  });

  it('maps a network error (closed port) to ChatUnavailableError', async () => {
    const dead = new InternalChatClient('http://127.0.0.1:1', 'sekret', 200);
    await expect(dead.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
  });
});
