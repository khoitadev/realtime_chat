import { MessageIndex } from '../search/message-index';
import { createdEvent, createHarness, Harness, waitFor } from '../../test/harness';
import { refresh } from '../../test/es';

describe('SearchConsumer (real RabbitMQ + Elasticsearch)', () => {
  let h: Harness;

  afterEach(async () => {
    jest.restoreAllMocks();
    await h?.close();
  });

  const search = async (q: string, roomId = 'room-1') => {
    await refresh(h.es, h.config.esIndex);
    return (await h.index.search({ roomId, q, limit: 10 })).items;
  };

  it('makes a published message.created searchable', async () => {
    h = await createHarness();
    await h.publish(createdEvent({ messageId: 'm1', content: 'quarterly budget review' }));

    await waitFor(async () => (await search('budget')).length === 1);
    expect((await search('budget'))[0]).toMatchObject({ messageId: 'm1', roomId: 'room-1', senderId: 'sender-1' });
  });

  it('indexes a 4000-code-point emoji message and finds a word inside it', async () => {
    h = await createHarness();
    // chat-service cuts content to 4000 code points before publishing; non-BMP chars are 2 UTF-16 units.
    const content = `zebrafinch ${'\u{1F600}'.repeat(3989)}`;
    expect(Array.from(content)).toHaveLength(4000);
    await h.publish(createdEvent({ messageId: 'emoji', content }));

    await waitFor(async () => (await search('zebrafinch')).length === 1);
    expect((await search('zebrafinch'))[0]).toMatchObject({ messageId: 'emoji', roomId: 'room-1' });
  });

  it('indexes a message in a room with no recipients', async () => {
    h = await createHarness();
    await h.publish(createdEvent({ messageId: 'solo', content: 'note to self', recipientIds: [] }));

    await waitFor(async () => (await search('note')).length === 1);
  });

  it('leaves one document when the same event is delivered twice', async () => {
    h = await createHarness();
    // Pass-through spy: counts indexing calls that have completed (the deterministic "processed" signal).
    const messageIndex = h.moduleRef.get(MessageIndex);
    const real = messageIndex.indexMessage.bind(messageIndex);
    let completed = 0;
    jest.spyOn(messageIndex, 'indexMessage').mockImplementation(async (m) => {
      await real(m);
      completed++;
    });
    const event = createdEvent({ messageId: 'dup', content: 'duplicate delivery' });
    await h.publish(event);
    await h.publish(event);
    // Messages are consumed concurrently, so the sentinel being searchable does not by itself
    // prove the duplicates were processed: wait until all three indexing calls completed.
    await h.publish(createdEvent({ messageId: 'sentinel', content: 'sentinel marker' }));

    await waitFor(async () => (await search('sentinel')).length === 1);
    await waitFor(() => completed === 3);
    expect(await h.docCount()).toBe(2);
    expect((await search('duplicate')).map((i) => i.messageId)).toEqual(['dup']);
  });

  it('parks an event that fails the schema in the DLQ without retrying', async () => {
    h = await createHarness();
    await h.publishRaw('message.created', Buffer.from('not json'));
    await h.publishRaw('message.created', Buffer.from('{"type":"message.created","version":1}'));

    await waitFor(async () => (await h.counts())['search.dlq'] === 2);
    const reasons = (await h.dlqMessages()).map((m) => m.properties.headers?.['x-reason']).sort();
    expect(reasons).toEqual(['invalid-json', 'invalid-schema']);
    expect((await h.counts())['search.retry']).toBe(0);
  });

  it('parks an event Elasticsearch rejects with a 4xx in the DLQ at once', async () => {
    h = await createHarness({ maxAttempts: 3 });
    // A write block on the index makes ES answer 403 (a non-429 4xx).
    await h.index.ensureIndex();
    await h.es.indices.putSettings({ index: h.config.esIndex, settings: { 'index.blocks.write': true } });

    await h.publish(createdEvent({ messageId: 'blocked' }));

    await waitFor(async () => (await h.counts())['search.dlq'] === 1);
    const [dead] = await h.dlqMessages();
    expect(dead.properties.headers?.['x-reason']).toBe('poison');
    expect(dead.properties.headers?.['x-attempt']).toBeUndefined();
    expect((await h.counts())['search.retry']).toBe(0);
  });

  it('retries when Elasticsearch is unreachable and parks the event after maxAttempts', async () => {
    h = await createHarness({ esUrl: 'http://127.0.0.1:5998', maxAttempts: 2, retryTtlMs: 150 });

    await h.publish(createdEvent({ messageId: 'lost' }));

    await waitFor(async () => (await h.counts())['search.dlq'] === 1, 15000);
    const [dead] = await h.dlqMessages();
    expect(dead.properties.headers?.['x-reason']).toBe('retries-exhausted');
    expect(dead.properties.headers?.['x-attempt']).toBe(1);
  });

  it('creates the index with its explicit mapping before consuming', async () => {
    h = await createHarness();
    const mapping = await h.es.indices.getMapping({ index: h.config.esIndex });
    expect(mapping[h.config.esIndex].mappings.properties?.content).toMatchObject({ type: 'text' });
  });
});
