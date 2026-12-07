import {
  CanActivate,
  ExecutionContext,
  ForbiddenException,
  Injectable,
  Logger,
  ServiceUnavailableException,
} from '@nestjs/common';
import { ChatUnavailableError, InternalChatClient } from './internal-chat.client';

@Injectable()
export class MembershipGuard implements CanActivate {
  private readonly logger = new Logger(MembershipGuard.name);

  constructor(private readonly chat: InternalChatClient) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
    const req = context.switchToHttp().getRequest<{ user: { id: string }; params: { roomId: string } }>();
    let isMember: boolean;
    try {
      isMember = await this.chat.checkMembership(req.params.roomId, req.user.id);
    } catch (err) {
      if (err instanceof ChatUnavailableError) {
        this.logger.warn(`membership check failed for room=${req.params.roomId} user=${req.user.id}: ${err.message}`);
        throw new ServiceUnavailableException('Membership check unavailable');
      }
      throw err;
    }
    if (!isMember) {
      throw new ForbiddenException('Not a member of this room');
    }
    return true;
  }
}
