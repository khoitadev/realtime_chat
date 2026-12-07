'use client';
import { useEffect, useRef, useState } from 'react';
import { io, Socket } from 'socket.io-client';

interface Room {
  id: string;
  name: string;
}

interface Message {
  id: string;
  roomId: string;
  senderId: string;
  content: string;
  createdAt: string;
}

export function ChatClient({ initialRooms }: { initialRooms: Room[] }) {
  const [rooms, setRooms] = useState<Room[]>(initialRooms);
  const [activeRoomId, setActiveRoomId] = useState<string | null>(null);
  const [messages, setMessages] = useState<Message[]>([]);
  const [newRoomName, setNewRoomName] = useState('');
  const [joinRoomId, setJoinRoomId] = useState('');
  const [draft, setDraft] = useState('');
  const [onlineUserIds, setOnlineUserIds] = useState<string[]>([]);
  const socketRef = useRef<Socket | null>(null);
  const activeRoomIdRef = useRef<string | null>(null);

  useEffect(() => {
    activeRoomIdRef.current = activeRoomId;
  }, [activeRoomId]);

  useEffect(() => {
    // Unlike the previous "fetch ticket then create socket" shape, io(...) is
    // called synchronously here and the ticket is fetched fresh on every
    // connection attempt (initial connect AND reconnect) via the auth
    // callback below. There's no async gap before the socket exists, so a
    // fast unmount is handled entirely by calling socket.disconnect() in the
    // cleanup below, which is safe to call regardless of connection state.
    const socket = io(process.env.NEXT_PUBLIC_GATEWAY_URL ?? 'http://localhost:3020', {
      transports: ['websocket'], // no sticky sessions needed behind a load balancer
      auth: (cb) => {
        fetch('/api/ws-ticket')
          .then((res) => res.json())
          .then(({ ticket }) => cb({ ticket }))
          .catch(() => cb({}));
      },
    });

    socket.on('message:new', (message: Message) => {
      if (message.roomId === activeRoomIdRef.current) {
        setMessages((prev) => [...prev, message]);
      }
    });

    // The event may concern a user outside the active room (sockets stay subscribed
    // to every room they opened), so re-sync from the API instead of patching locally.
    socket.on('presence:update', () => {
      const roomId = activeRoomIdRef.current;
      if (roomId) void loadPresence(roomId);
    });

    socket.on('connect', () => {
      const roomId = activeRoomIdRef.current;
      if (roomId) {
        socket.emit('room:subscribe', { roomId });
        void loadPresence(roomId); // deltas may have been missed while disconnected
      }
    });

    socketRef.current = socket;

    return () => {
      socket.disconnect();
    };
  }, []);

  async function loadPresence(roomId: string) {
    const res = await fetch(`/api/rooms/${roomId}/presence`);
    if (!res.ok) return;
    const { onlineUserIds: ids } = await res.json();
    if (roomId === activeRoomIdRef.current) setOnlineUserIds(ids);
  }

  async function selectRoom(roomId: string) {
    setActiveRoomId(roomId);
    setOnlineUserIds([]);
    activeRoomIdRef.current = roomId;
    socketRef.current?.emit('room:subscribe', { roomId });
    void loadPresence(roomId);

    const res = await fetch(`/api/rooms/${roomId}/messages`);
    const { items } = await res.json();
    setMessages(items);
  }

  async function createRoom() {
    const res = await fetch('/api/rooms', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name: newRoomName }),
    });
    if (!res.ok) {
      console.error('Failed to create room', res.status);
      return;
    }
    const room: Room = await res.json();
    setRooms((prev) => [...prev, room]);
    setNewRoomName('');
  }

  async function joinRoom() {
    const joinRes = await fetch(`/api/rooms/${joinRoomId}/join`, { method: 'POST' });
    if (!joinRes.ok) {
      console.error('Failed to join room', joinRes.status);
      return;
    }
    const res = await fetch('/api/rooms');
    if (!res.ok) {
      console.error('Failed to list rooms', res.status);
      return;
    }
    setRooms(await res.json());
    setJoinRoomId('');
  }

  function sendMessage() {
    if (!activeRoomId || !draft.trim()) return;
    socketRef.current?.emit('message:send', { roomId: activeRoomId, content: draft }, () => {
      setDraft('');
    });
  }

  function handleDraftKeyDown(e: React.KeyboardEvent<HTMLInputElement>) {
    if (e.key === 'Enter') {
      sendMessage();
    }
  }

  const activeRoom = rooms.find((room) => room.id === activeRoomId) ?? null;

  return (
    <div className="chat-shell">
      <aside className="sidebar">
        <div className="sidebar-title">Realtime Chat</div>
        <ul className="room-list">
          {rooms.map((room) => (
            <li key={room.id}>
              <button
                className={
                  room.id === activeRoomId ? 'room-item room-item--active' : 'room-item'
                }
                onClick={() => selectRoom(room.id)}
              >
                {room.name}
              </button>
            </li>
          ))}
        </ul>
        <div className="sidebar-actions">
          <div className="sidebar-action-group">
            <input
              value={newRoomName}
              onChange={(e) => setNewRoomName(e.target.value)}
              placeholder="New room name"
            />
            <button className="btn-secondary" onClick={createRoom}>
              Create
            </button>
          </div>
          <div className="sidebar-action-group">
            <input
              value={joinRoomId}
              onChange={(e) => setJoinRoomId(e.target.value)}
              placeholder="Room id to join"
            />
            <button className="btn-secondary" onClick={joinRoom}>
              Join
            </button>
          </div>
        </div>
      </aside>
      <main className="main-column">
        <header className="chat-header">
          {activeRoom ? (
            <span className="chat-header-title">{activeRoom.name}</span>
          ) : (
            <span className="chat-header-title chat-header-title--muted">Select a room</span>
          )}
          {activeRoomId && (
            <span className="presence-pill">
              <span className="presence-dot" />
              Online now: {onlineUserIds.length}
            </span>
          )}
        </header>
        {activeRoomId ? (
          <div className="message-list">
            {messages.map((m) => (
              <div className="message-row" key={m.id}>
                <span className="avatar">{m.senderId.charAt(0)}</span>
                <span className="message-content">{m.content}</span>
              </div>
            ))}
          </div>
        ) : (
          <div className="empty-state">Select a room to start chatting</div>
        )}
        {activeRoomId && (
          <div className="composer">
            <input
              value={draft}
              onChange={(e) => setDraft(e.target.value)}
              onKeyDown={handleDraftKeyDown}
            />
            <button className="btn-send" onClick={sendMessage}>
              Send
            </button>
          </div>
        )}
      </main>
    </div>
  );
}
