import { Client } from '@elastic/elasticsearch';
import { esClient, resetIndex } from '../../test/es';

describe('Elasticsearch connection', () => {
  let client: Client;

  beforeAll(() => {
    client = esClient();
  });

  afterAll(async () => {
    await client.close();
  });

  it('pings the cluster', async () => {
    await expect(client.ping()).resolves.toBe(true);
  });

  it('resetIndex leaves no index behind', async () => {
    const index = process.env.ES_INDEX as string;
    await client.indices.create({ index }, { ignore: [400] });
    await resetIndex(client, index);
    await expect(client.indices.exists({ index })).resolves.toBe(false);
  });
});
