import { createServer, IncomingMessage, ServerResponse } from 'http';
import { AddressInfo } from 'net';

export type ChatStubMode = 'ok' | 'error500' | 'redirect' | 'hang' | 'raw';

export interface ChatStub {
  url: string;
  /** Configures the response for GET /internal/rooms/:roomId/members/:userId. */
  setMember(roomId: string, userId: string, isMember: boolean): void;
  /** ok: normal answers; error500: 500; redirect: 302; hang: never answers. */
  setDown(mode: ChatStubMode): void;
  /** Switches to 'raw' mode: every request answers with this status and body verbatim. */
  setRaw(status: number, body: string): void;
  /** Raw request path (still percent-encoded) of the most recent request. */
  lastPath(): string | undefined;
  /** Decoded `userId` path segment of the most recent members request. */
  lastUserId(): string | undefined;
  lastSecret(): string | undefined;
  /** Total requests received. */
  hits(): number;
  close(): Promise<void>;
}

export async function startChatStub(): Promise<ChatStub> {
  const members = new Map<string, boolean>(); // `${roomId}:${userId}` -> isMember
  let mode: ChatStubMode = 'ok';
  let lastPath: string | undefined;
  let lastUserId: string | undefined;
  let lastSecret: string | undefined;
  let hits = 0;
  let raw = { status: 200, body: '' };

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    hits++;
    lastPath = req.url;
    lastSecret = req.headers['x-internal-secret'] as string | undefined;

    if (mode === 'hang') return;
    if (mode === 'raw') {
      res.statusCode = raw.status;
      res.end(raw.body);
      return;
    }
    if (mode === 'error500') {
      res.statusCode = 500;
      res.end();
      return;
    }
    if (mode === 'redirect') {
      res.statusCode = 302;
      res.setHeader('Location', '/elsewhere');
      res.end();
      return;
    }

    const url = new URL(req.url ?? '/', 'http://stub');
    const m = url.pathname.match(/^\/internal\/rooms\/([^/]+)\/members\/([^/]+)$/);
    if (m) {
      const roomId = decodeURIComponent(m[1]);
      const userId = decodeURIComponent(m[2]);
      lastUserId = userId;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ isMember: members.get(`${roomId}:${userId}`) ?? false }));
      return;
    }
    res.statusCode = 404;
    res.end();
  });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;

  return {
    url: `http://127.0.0.1:${port}`,
    setMember: (roomId, userId, isMember) => members.set(`${roomId}:${userId}`, isMember),
    setDown: (next) => {
      mode = next;
    },
    setRaw: (status, body) => {
      mode = 'raw';
      raw = { status, body };
    },
    lastPath: () => lastPath,
    lastUserId: () => lastUserId,
    lastSecret: () => lastSecret,
    hits: () => hits,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}
