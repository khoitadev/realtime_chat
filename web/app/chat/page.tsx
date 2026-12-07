import { cookies } from 'next/headers';
import { redirect } from 'next/navigation';
import { GATEWAY_URL } from '../../lib/gateway';
import { ChatClient } from './chat-client';

interface Room {
  id: string;
  name: string;
}

interface Me {
  id: string;
  displayName: string;
}

export default async function ChatPage() {
  const accessToken = cookies().get('access_token')?.value;
  if (!accessToken) {
    redirect('/login');
  }

  const headers = { Authorization: `Bearer ${accessToken}` };
  const [roomsRes, meRes] = await Promise.all([
    fetch(`${GATEWAY_URL}/rooms`, { headers, cache: 'no-store' }),
    fetch(`${GATEWAY_URL}/auth/me`, { headers, cache: 'no-store' }),
  ]);

  if (!roomsRes.ok || !meRes.ok) {
    redirect('/login');
  }

  const rooms: Room[] = await roomsRes.json();
  const { id, displayName }: Me = await meRes.json();

  return <ChatClient initialRooms={rooms} me={{ id, displayName }} />;
}
