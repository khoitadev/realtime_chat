import { config } from 'dotenv';
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });

process.env.AMQP_URL ??= 'amqp://chat:chat@localhost:5672/chat_test';
process.env.INTERNAL_SECRET ??= 'test-internal-secret';
