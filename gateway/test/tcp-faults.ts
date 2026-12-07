import { AddressInfo, createConnection, createServer, Server, Socket } from 'net';

/** A port on which nothing listens. */
export async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

export interface TcpFault {
  port: number;
  /** Destroys every connection and stops listening (the dependency "dies"). */
  kill(): Promise<void>;
}

async function listen(server: Server, sockets: Set<Socket>): Promise<TcpFault> {
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => undefined);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    port: (server.address() as AddressInfo).port,
    kill: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

/** A TCP server that accepts connections and never replies. */
export function hangingServer(): Promise<TcpFault> {
  return listen(createServer(), new Set());
}

export interface TcpRelay extends TcpFault {
  /** From now on bytes are swallowed in both directions; the connections stay open (a hung dependency). */
  freeze(): void;
}

/** A TCP relay in front of a real dependency, so a test can kill or freeze it without touching the dependency. */
export async function tcpRelay(targetHost: string, targetPort: number): Promise<TcpRelay> {
  const sockets = new Set<Socket>();
  let frozen = false;
  const server = createServer((client) => {
    const upstream = createConnection(targetPort, targetHost);
    sockets.add(upstream);
    upstream.on('close', () => sockets.delete(upstream));
    upstream.on('error', () => client.destroy());
    client.on('error', () => upstream.destroy());
    client.on('data', (chunk) => frozen || upstream.write(chunk));
    upstream.on('data', (chunk) => frozen || client.write(chunk));
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
  });
  const fault = await listen(server, sockets);
  return {
    ...fault,
    freeze: () => {
      frozen = true;
    },
  };
}
