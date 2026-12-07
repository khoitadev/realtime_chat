import { Test } from '@nestjs/testing';
import { INestApplication, Logger } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  SubscribeMessage,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { Server, Socket } from 'socket.io';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { RedisIoAdapter } from './redis-io.adapter';
import { sleep, waitFor } from '../../test/helpers';
import { closedPort } from '../../test/tcp-faults';

@WebSocketGateway({ cors: true, transports: ['websocket'] })
class EchoGateway {
  @WebSocketServer() server!: Server;

  @SubscribeMessage('join')
  join(@ConnectedSocket() client: Socket, @MessageBody() room: string) {
    client.join(room);
  }

  @SubscribeMessage('broadcast')
  broadcast(@MessageBody() payload: { room: string; text: string }) {
    this.server.to(payload.room).emit('echo', payload.text);
  }
}

async function boot() {
  const moduleRef = await Test.createTestingModule({
    imports: [RedisModule],
    providers: [EchoGateway],
  }).compile();
  const app = moduleRef.createNestApplication();
  const redis = app.get<Redis>(REDIS);
  app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
  await app.listen(0);
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, url: `http://localhost:${port}` };
}

function connect(url: string): Promise<ClientSocket> {
  return new Promise((resolve, reject) => {
    const socket = io(url, { transports: ['websocket'], reconnection: false, forceNew: true });
    socket.on('connect', () => resolve(socket));
    socket.on('connect_error', reject);
  });
}

describe('RedisIoAdapter', () => {
  it('fans out .to(room).emit() across two separate app instances', async () => {
    const instanceA = await boot();
    const instanceB = await boot();

    const socketOnA = await connect(instanceA.url);
    const socketOnB = await connect(instanceB.url);
    socketOnB.emit('join', 'room-1');
    await sleep(100); // let the join propagate through the adapter

    const received = new Promise<string>((resolve) => socketOnB.once('echo', resolve));
    socketOnA.emit('broadcast', { room: 'room-1', text: 'hello cross-instance' });

    expect(await received).toBe('hello cross-instance');

    socketOnA.disconnect();
    socketOnB.disconnect();
    await instanceA.app.close();
    await instanceB.app.close();
  });
});

describe('RedisIoAdapter with Redis unreachable', () => {
  it('logs pub/sub connection errors and failed adapter commands as rate-limited warns', async () => {
    const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
    const consoleWarn = jest.spyOn(console, 'warn').mockImplementation(() => undefined);
    const redis = new Redis(`redis://127.0.0.1:${await closedPort()}`, { maxRetriesPerRequest: 3 });
    redis.on('error', () => undefined);
    const moduleRef = await Test.createTestingModule({ providers: [EchoGateway] }).compile();
    const app = moduleRef.createNestApplication();
    app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
    try {
      await app.init();
      const warned = () => warn.mock.calls.map((c) => String(c[0]));
      // The adapter's SUBSCRIBE at start is rejected once maxRetriesPerRequest is exhausted.
      await waitFor(() => warned().some((m) => m.includes('max retries per request')), 5000);

      const commandWarns = warned().filter((m) => m.includes('max retries per request'));
      expect(commandWarns).toHaveLength(1); // several rejected commands, same message: logged once
      expect(warned().filter((m) => m.includes('ECONNREFUSED')).length).toBeGreaterThanOrEqual(1);
      expect(warned().every((m) => !m.includes('\n'))).toBe(true);
      // Our listener on pub/sub silences the adapter's own "missing 'error' handler" console line.
      const missing = consoleWarn.mock.calls.filter((c) => String(c[0]).includes("missing 'error' handler"));
      expect(missing).toEqual([]);
    } finally {
      await app.close();
      redis.disconnect();
      warn.mockRestore();
      consoleWarn.mockRestore();
    }
  }, 10000);
});
