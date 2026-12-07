import { Inject, Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayInit,
  SubscribeMessage,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import { randomUUID } from 'crypto';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, PresenceOptions, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';

/** Upper bound for the presence cleanup of connected sockets during shutdown. */
export const PRESENCE_CLEANUP_TIMEOUT_MS = 2000;

interface AckResponse {
  success: boolean;
  error?: string;
}

@Injectable()
@WebSocketGateway({ cors: true, transports: ['websocket'] })
export class EventsGateway implements OnGatewayInit, OnModuleDestroy {
  private readonly logger = new Logger(EventsGateway.name);
  private heartbeatTimer?: NodeJS.Timeout;

  @WebSocketServer()
  server!: Server;

  constructor(
    private readonly wsTicketService: WsTicketService,
    private readonly presenceService: PresenceService,
    private readonly internalChatClient: InternalChatClient,
    @Inject(PRESENCE_OPTIONS) private readonly presenceOptions: PresenceOptions,
  ) {}

  afterInit(server: Server): void {
    server.use(async (socket: Socket, next: (err?: Error) => void) => {
      try {
        const ticket = socket.handshake.auth?.ticket as string | undefined;
        const userId = ticket ? await this.wsTicketService.consume(ticket) : null;

        if (!userId) {
          next(new Error('Unauthorized'));
          return;
        }

        socket.data.userId = userId;
        next();
      } catch {
        next(new Error('Unauthorized'));
      }
    });

    server.on('connection', (socket: Socket) => void this.handleConnection(socket));
    server.on('connection', (socket: Socket) =>
      socket.on('disconnect', () => void this.handleDisconnect(socket)),
    );

    this.heartbeatTimer = setInterval(
      () => void this.refreshHeartbeats(),
      this.presenceOptions.refreshIntervalMs,
    );
    this.heartbeatTimer.unref();
  }

  private async refreshHeartbeats(): Promise<void> {
    const local = [...this.server.sockets.sockets.values()].filter((s) => s.data.userId);
    const results = await Promise.allSettled(
      local.map((s) => this.presenceService.touch(s.data.userId as string, s.id)),
    );
    for (const r of results) {
      if (r.status === 'rejected') {
        this.logger.error(`presence heartbeat failed: ${(r.reason as Error).message}`);
      }
    }
  }

  async onModuleDestroy(): Promise<void> {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    const local = [...(this.server?.sockets?.sockets.values() ?? [])];
    // Bounded: on a Redis that accepts commands but never answers, the presence commands never
    // settle and would hold shutdown forever (the Redis clients are only closed after this hook).
    // Presence keys left behind expire on their own TTL.
    let timer: NodeJS.Timeout | undefined;
    const timedOut = new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), PRESENCE_CLEANUP_TIMEOUT_MS);
    });
    const done = await Promise.race([
      Promise.all(local.map((s) => this.handleDisconnect(s))).then(() => true),
      timedOut,
    ]);
    clearTimeout(timer);
    if (!done) {
      this.logger.warn(
        `presence cleanup of ${local.length} socket(s) did not finish within ${PRESENCE_CLEANUP_TIMEOUT_MS} ms; shutting down anyway`,
      );
    }
  }

  private async handleConnection(client: Socket): Promise<void> {
    try {
      const userId = client.data.userId as string;
      const cameOnline = await this.presenceService.connect(userId, client.id);
      if (cameOnline) await this.broadcastPresence(userId, true);
    } catch (err) {
      this.logger.error(`presence connect failed: ${(err as Error).message}`);
    }
  }

  private async handleDisconnect(client: Socket): Promise<void> {
    const userId = client.data.userId as string | undefined;
    if (!userId) return;
    try {
      const wentOffline = await this.presenceService.disconnect(userId, client.id);
      if (wentOffline) await this.broadcastPresence(userId, false);
    } catch (err) {
      this.logger.error(`presence disconnect failed: ${(err as Error).message}`);
    }
  }

  /**
   * A user just joined `roomId`. If they are online, the room's open sockets must re-sync
   * presence: joining is a REST call, so no connect event would have announced them.
   * Every gateway instance receives the pub/sub message, so each emits to its local sockets only.
   */
  async announceMemberJoined(roomId: string, userId: string): Promise<void> {
    if (!(await this.presenceService.isOnline(userId))) return;
    this.server.local.to(roomId).emit('presence:update', { userId, online: true });
  }

  /** Tells every room the user belongs to (on any instance, via the adapter). */
  private async broadcastPresence(userId: string, online: boolean): Promise<void> {
    const roomIds = await this.internalChatClient.listRoomIds(userId);
    if (roomIds.length === 0) return;
    this.server.to(roomIds).emit('presence:update', { userId, online });
  }

  @SubscribeMessage('room:subscribe')
  async handleSubscribe(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string },
  ): Promise<AckResponse> {
    try {
      const isMember = await this.internalChatClient.checkMembership(body.roomId, client.data.userId);
      if (!isMember) {
        return { success: false, error: 'Not a member of this room' };
      }
      await client.join(body.roomId);
      return { success: true };
    } catch (err) {
      this.logger.error(`room:subscribe failed: ${(err as Error).message}`);
      return { success: false, error: 'Service unavailable' };
    }
  }

  @SubscribeMessage('message:send')
  async handleMessageSend(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string; content: string },
  ): Promise<AckResponse> {
    if (!body?.content || typeof body.content !== 'string' || !body.content.trim()) {
      return { success: false, error: 'content must not be empty' };
    }

    try {
      return await this.internalChatClient.sendMessage(
        body.roomId,
        client.data.userId,
        body.content,
        randomUUID(),
      );
    } catch (err) {
      this.logger.error(`message:send failed: ${(err as Error).message}`);
      return { success: false, error: 'Service unavailable' };
    }
  }

  @SubscribeMessage('room:unsubscribe')
  async handleUnsubscribe(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string },
  ): Promise<AckResponse> {
    await client.leave(body.roomId);
    return { success: true };
  }
}
