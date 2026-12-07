import {
  BadRequestException,
  Controller,
  Get,
  Param,
  Query,
  ServiceUnavailableException,
  UseGuards,
  ValidationPipe,
} from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { MembershipGuard } from '../chat/membership.guard';
import { InvalidCursorError } from './cursor';
import { MessageIndex } from './message-index';
import { SearchQueryDto } from './search.dto';

@Controller('rooms/:roomId/search')
@UseGuards(JwtAuthGuard, MembershipGuard)
export class SearchController {
  constructor(private readonly index: MessageIndex) {}

  @Get()
  async search(
    @Param('roomId') roomId: string,
    @Query(new ValidationPipe({ transform: true, forbidUnknownValues: false })) query: SearchQueryDto,
  ) {
    try {
      return await this.index.search({ roomId, q: query.q, limit: query.limit, cursor: query.cursor });
    } catch (err) {
      if (err instanceof InvalidCursorError) {
        throw new BadRequestException('Invalid cursor');
      }
      throw new ServiceUnavailableException('Search unavailable');
    }
  }
}
