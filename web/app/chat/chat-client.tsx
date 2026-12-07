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

const USER_LOOKUP_BATCH = 100; // matches auth-service's GET /auth/users cap

// First user-perceived character (Array.from keeps surrogate pairs such as emoji whole).
function initialOf(name: string): string {
  return Array.from(name.trim())[0] ?? '?';
}

export function ChatClient({
  initialRooms,
  me,
}: {
  initialRooms: Room[];
  me: { id: string; displayName: string };
}) {
  const messageListRef = useRef<HTMLDivElement | null>(null);
  const [rooms, setRooms] = useState<Room[]>(initialRooms);
  const [activeRoomId, setActiveRoomId] = useState<string | null>(null);
  const [messages, setMessages] = useState<Message[]>([]);
  const [newRoomName, setNewRoomName] = useState('');
  const [joinRoomId, setJoinRoomId] = useState('');
  const [draft, setDraft] = useState('');
  const [onlineUserIds, setOnlineUserIds] = useState<string[]>([]);
  const [displayNames, setDisplayNames] = useState<Record<string, string>>({});
  const [copied, setCopied] = useState(false);
  const socketRef = useRef<Socket | null>(null);
  const activeRoomIdRef = useRef<string | null>(null);
  // Ids already looked up (or in flight), so each sender is fetched once per page load.
  // Only refs and functional setState here: the socket handler below calls this from a
  // closure created on mount.
  const requestedNamesRef = useRef<Set<string>>(new Set());

  async function loadDisplayNames(senderIds: string[]) {
    const missing = [...new Set(senderIds)].filter((id) => !requestedNamesRef.current.has(id));
    if (missing.length === 0) return;
    missing.forEach((id) => requestedNamesRef.current.add(id));
    for (let i = 0; i < missing.length; i += USER_LOOKUP_BATCH) {
      const batch = missing.slice(i, i + USER_LOOKUP_BATCH);
      const res = await fetch(`/api/users?ids=${encodeURIComponent(batch.join(','))}`);
      if (!res.ok) {
        batch.forEach((id) => requestedNamesRef.current.delete(id)); // retry on a later message
        continue;
      }
      const users: { id: string; displayName: string }[] = await res.json();
      setDisplayNames((prev) => ({
        ...prev,
        ...Object.fromEntries(users.map((u) => [u.id, u.displayName])),
      }));
    }
  }

  useEffect(() => {
    activeRoomIdRef.current = activeRoomId;
  }, [activeRoomId]);

  // Keep the newest message in view.
  useEffect(() => {
    const list = messageListRef.current;
    if (list) list.scrollTop = list.scrollHeight;
  }, [messages]);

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
        void loadDisplayNames([message.senderId]);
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
    const { items } = (await res.json()) as { items: Message[] };
    setMessages(items);
    void loadDisplayNames(items.map((m) => m.senderId));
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
    // While an IME (e.g. Vietnamese Telex/VNI, CJK) is composing, Enter commits the
    // composition; it must not also send a half-typed message. keyCode 229 covers
    // browsers that report the committing keydown without isComposing.
    if (e.key === 'Enter' && !e.nativeEvent.isComposing && e.keyCode !== 229) {
      e.preventDefault();
      sendMessage();
    }
  }

  async function copyRoomId(roomId: string) {
    try {
      await navigator.clipboard.writeText(roomId);
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    } catch {
      console.warn('Clipboard unavailable; select the room id text to copy it');
    }
  }

  const activeRoom = rooms.find((room) => room.id === activeRoomId) ?? null;
  const groups = groupMessages(messages);

  return (
    <div className="chat-shell">
      <aside className="sidebar">
        <div className="brand">
          <span className="brand-mark" aria-hidden="true">
            <ChatIcon />
          </span>
          <span className="sidebar-title">Realtime Chat</span>
        </div>

        <div className="sidebar-section-label">
          Rooms <span className="count">{rooms.length}</span>
        </div>
        {rooms.length === 0 ? (
          <p className="room-list-empty">No rooms yet. Create one or join with an id.</p>
        ) : (
          <ul className="room-list">
            {rooms.map((room) => (
              <li key={room.id}>
                <button
                  className={room.id === activeRoomId ? 'room-item room-item--active' : 'room-item'}
                  onClick={() => selectRoom(room.id)}
                >
                  <span className="room-tile" style={toneStyle(room.id)} aria-hidden="true">
                    {initialOf(room.name)}
                  </span>
                  <span className="room-name">{room.name}</span>
                </button>
              </li>
            ))}
          </ul>
        )}

        <div className="sidebar-actions">
          <form
            className="inline-form"
            onSubmit={(e) => {
              e.preventDefault();
              if (newRoomName.trim()) void createRoom();
            }}
          >
            <input
              value={newRoomName}
              onChange={(e) => setNewRoomName(e.target.value)}
              placeholder="New room name"
              aria-label="New room name"
            />
            <button className="btn-ghost" type="submit">
              Create
            </button>
          </form>
          <form
            className="inline-form"
            onSubmit={(e) => {
              e.preventDefault();
              if (joinRoomId.trim()) void joinRoom();
            }}
          >
            <input
              value={joinRoomId}
              onChange={(e) => setJoinRoomId(e.target.value)}
              placeholder="Room id to join"
              aria-label="Room id to join"
            />
            <button className="btn-ghost" type="submit">
              Join
            </button>
          </form>
        </div>

        <div className="me">
          <span className="avatar avatar--sm" style={toneStyle(me.id)} aria-hidden="true">
            {initialOf(me.displayName)}
          </span>
          <span className="me-name">{me.displayName}</span>
          <span className="me-status" aria-label="online" />
        </div>
      </aside>

      <main className="main-column">
        <header className="chat-header">
          {activeRoom ? (
            <div className="chat-header-room">
              <span className="room-tile room-tile--lg" style={toneStyle(activeRoom.id)} aria-hidden="true">
                {initialOf(activeRoom.name)}
              </span>
              <div className="chat-header-text">
                <span className="chat-header-title">{activeRoom.name}</span>
                <span className="room-id">
                  <code className="room-id-value" title="Share this id so others can join">
                    {activeRoom.id}
                  </code>
                  <button className="btn-copy" onClick={() => copyRoomId(activeRoom.id)}>
                    {copied ? 'Copied' : 'Copy'}
                  </button>
                </span>
              </div>
            </div>
          ) : (
            <span className="chat-header-title chat-header-title--muted">Select a room</span>
          )}
          {activeRoomId && (
            <span className="presence-pill">
              <span className="presence-dot" />
              {onlineUserIds.length} online
            </span>
          )}
        </header>

        {activeRoomId ? (
          <div className="message-list" ref={messageListRef}>
            {messages.length === 0 && (
              <div className="empty-room">No messages yet. Say hello 👋</div>
            )}
            {groups.map((group) => {
              const mine = group.senderId === me.id;
              const name = mine ? me.displayName : displayNames[group.senderId];
              return (
                <div className={mine ? 'message-group message-group--mine' : 'message-group'} key={group.messages[0].id}>
                  {!mine && (
                    <span className="avatar" style={toneStyle(group.senderId)} aria-hidden="true">
                      {name ? initialOf(name) : ''}
                    </span>
                  )}
                  <div className="message-stack">
                    <div className="message-meta">
                      {!mine && <span className="message-sender">{name ?? '…'}</span>}
                      <time className="message-time" dateTime={group.messages[0].createdAt}>
                        {formatTime(group.messages[0].createdAt)}
                      </time>
                    </div>
                    {group.messages.map((m) => (
                      <div className="message-row" key={m.id}>
                        <span className="message-content">{m.content}</span>
                      </div>
                    ))}
                  </div>
                </div>
              );
            })}
          </div>
        ) : (
          <div className="empty-state">
            <span className="empty-state-icon" aria-hidden="true">
              <ChatIcon />
            </span>
            <p className="empty-state-title">Pick a room to start chatting</p>
            <p className="empty-state-hint">Choose one on the left, create a new one, or join with a room id.</p>
          </div>
        )}

        {activeRoomId && (
          <div className="composer">
            <div className="composer-field">
              <input
                value={draft}
                onChange={(e) => setDraft(e.target.value)}
                onKeyDown={handleDraftKeyDown}
                placeholder={`Message ${activeRoom?.name ?? ''}`}
                aria-label="Message"
              />
              <button
                className="btn-send"
                onClick={sendMessage}
                aria-label="Send"
                disabled={!draft.trim()}
              >
                <SendIcon />
              </button>
            </div>
          </div>
        )}
      </main>
    </div>
  );
}

interface MessageGroup {
  senderId: string;
  messages: Message[];
}

const GROUP_WINDOW_MS = 5 * 60 * 1000;

// Consecutive messages from one sender within 5 minutes share one header.
function groupMessages(messages: Message[]): MessageGroup[] {
  const groups: MessageGroup[] = [];
  for (const m of messages) {
    const last = groups[groups.length - 1];
    const prev = last?.messages[last.messages.length - 1];
    if (
      last &&
      last.senderId === m.senderId &&
      new Date(m.createdAt).getTime() - new Date(prev!.createdAt).getTime() < GROUP_WINDOW_MS
    ) {
      last.messages.push(m);
    } else {
      groups.push({ senderId: m.senderId, messages: [m] });
    }
  }
  return groups;
}

function formatTime(iso: string): string {
  return new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

// A stable colour per id, so a person or room keeps its colour everywhere.
const TONES = ['#2f6bff', '#0f9d8a', '#e0702b', '#d63d6b', '#2a9d3f', '#c28a00', '#0d8fc4', '#5b6b82'];
function toneStyle(id: string): React.CSSProperties {
  let h = 0;
  for (let i = 0; i < id.length; i++) h = (h * 31 + id.charCodeAt(i)) | 0;
  return { ['--tone' as string]: TONES[Math.abs(h) % TONES.length] };
}

function ChatIcon() {
  return (
    <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
      <path d="M21 12a8 8 0 0 1-11.6 7.1L4 20l1-4.6A8 8 0 1 1 21 12z" />
    </svg>
  );
}

function SendIcon() {
  return (
    <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
      <path d="M22 2 11 13" />
      <path d="M22 2 15 22l-4-9-9-4z" />
    </svg>
  );
}
