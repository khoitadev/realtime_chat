import { NextRequest, NextResponse } from 'next/server';
import { nestFetch } from '../../../lib/nest-fetch';

// Resolves sender ids to display names: GET /api/users?ids=a,b -> [{ id, displayName }]
export async function GET(request: NextRequest) {
  const ids = request.nextUrl.searchParams.get('ids') ?? '';
  const nestResponse = await nestFetch(`/auth/users?ids=${encodeURIComponent(ids)}`);
  return NextResponse.json(await nestResponse.json(), { status: nestResponse.status });
}
