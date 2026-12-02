import { PrismaService } from '../src/prisma/prisma.service';

export async function cleanDatabase(prisma: PrismaService): Promise<void> {
  await prisma.readState.deleteMany();
  await prisma.analyticsMessage.deleteMany();
}
