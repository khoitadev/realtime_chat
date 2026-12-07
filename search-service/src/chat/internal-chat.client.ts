export class ChatUnavailableError extends Error {
  constructor(reason: string) {
    super(`chat-service unavailable: ${reason}`);
    this.name = 'ChatUnavailableError';
  }
}

const isDotSegment = (s: string) => s === '.' || s === '..';

export const DEFAULT_CHAT_TIMEOUT_MS = 5000;

export class InternalChatClient {
  constructor(
    private readonly baseUrl: string,
    private readonly secret: string,
    private readonly timeoutMs: number = DEFAULT_CHAT_TIMEOUT_MS,
  ) {}

  /** Throws ChatUnavailableError on timeout, network error, non-2xx (3xx included) or malformed body. */
  async checkMembership(roomId: string, userId: string): Promise<boolean> {
    // encodeURIComponent leaves '.' alone and fetch normalizes dot segments, so '..' would
    // escape the intended path. No real id looks like this: it is simply not a member.
    if (isDotSegment(roomId) || isDotSegment(userId)) return false;
    let res: Response;
    try {
      res = await fetch(
        `${this.baseUrl}/internal/rooms/${encodeURIComponent(roomId)}/members/${encodeURIComponent(userId)}`,
        {
          headers: { 'x-internal-secret': this.secret },
          signal: AbortSignal.timeout(this.timeoutMs),
          redirect: 'manual',
        },
      );
    } catch (err) {
      throw new ChatUnavailableError(err instanceof Error ? err.message : String(err));
    }
    if (!res.ok) {
      throw new ChatUnavailableError(`responded ${res.status}`);
    }
    try {
      const body = (await res.json()) as { isMember?: unknown };
      if (typeof body.isMember !== 'boolean') throw new Error('isMember is not a boolean');
      return body.isMember;
    } catch (err) {
      throw new ChatUnavailableError(`malformed body: ${err instanceof Error ? err.message : String(err)}`);
    }
  }
}
