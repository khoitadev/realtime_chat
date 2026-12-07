import {
  CanActivate,
  ExecutionContext,
  ForbiddenException,
  Injectable,
  ServiceUnavailableException,
} from '@nestjs/common';
import { ChatUnavailableError, InternalChatClient } from './internal-chat.client';

@Injectable()
export class MembershipGuard implements CanActivate {
  constructor(private readonly chat: InternalChatClient) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
    const req = context.switchToHttp().getRequest<{ user: { id: string }; params: { roomId: string } }>();
    let isMember: boolean;
    try {
      isMember = await this.chat.checkMembership(req.params.roomId, req.user.id);
    } catch (err) {
      if (err instanceof ChatUnavailableError) {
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
