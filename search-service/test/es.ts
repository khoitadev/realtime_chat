import { Client } from '@elastic/elasticsearch';

export function esClient(): Client {
  return new Client({ node: process.env.ES_URL ?? 'http://localhost:9200' });
}

export async function resetIndex(client: Client, index: string): Promise<void> {
  if (await client.indices.exists({ index })) {
    await client.indices.delete({ index });
  }
}

export async function refresh(client: Client, index: string): Promise<void> {
  await client.indices.refresh({ index });
}
