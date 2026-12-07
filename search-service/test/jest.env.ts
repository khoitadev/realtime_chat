import { config } from 'dotenv';
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });

process.env.AMQP_URL ??= 'amqp://chat:chat@localhost:5672/chat_test';
process.env.ES_URL ??= 'http://localhost:9200';
process.env.ES_INDEX = 'messages_test'; // forced: resetIndex deletes this index
process.env.INTERNAL_SECRET ??= 'test-internal-secret';
process.env.CHAT_SERVICE_URL ??= 'http://localhost:3000';
process.env.AUTH_JWKS_URL ??= 'http://localhost:3010/.well-known/jwks.json';
