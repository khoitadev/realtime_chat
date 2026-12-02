import { Controller, Get, Param, UseGuards } from '@nestjs/common';
import { AnalyticsRepository, RoomStats } from '../analytics/analytics.repository';
import { InternalSecretGuard } from './internal-secret.guard';

@Controller('rooms')
@UseGuards(InternalSecretGuard)
export class StatsController {
  constructor(private readonly repository: AnalyticsRepository) {}

  @Get(':roomId/stats')
  stats(@Param('roomId') roomId: string): Promise<RoomStats> {
    return this.repository.getRoomStats(roomId);
  }
}
