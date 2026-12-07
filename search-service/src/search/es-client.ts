import { Inject, Injectable, OnApplicationShutdown } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';

export const ES_CLIENT = Symbol('ES_CLIENT');

@Injectable()
export class EsClientCloser implements OnApplicationShutdown {
  constructor(@Inject(ES_CLIENT) private readonly client: Client) {}

  async onApplicationShutdown(): Promise<void> {
    await this.client.close().catch(() => undefined);
  }
}
