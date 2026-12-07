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
  const [connected, setConnected] = useState(false);
  // Unread counts per room: messages from others in a room you are not looking at
  // (another room, or the active one while the tab is hidden).
  const [unread, setUnread] = useState<Record<string, number>>({});
  const [notifyPermission, setNotifyPermission] = useState<NotificationPermission | 'unsupported'>('default');
  const socketRef = useRef<Socket | null>(null);
  const activeRoomIdRef = useRef<string | null>(null);
  // Mirrors of state read by the socket handlers, which close over the first render.
  const roomsRef = useRef<Room[]>(initialRooms);
  const displayNamesRef = useRef<Record<string, string>>({});
  const notifyQueueRef = useRef<Promise<void>>(Promise.resolve());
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

  useEffect(() => {
    displayNamesRef.current = displayNames;
  }, [displayNames]);

  // Subscribe to every room you belong to (not only the open one), so messages in
  // other rooms arrive and can be counted as unread. Re-run when the list changes.
  useEffect(() => {
    roomsRef.current = rooms;
    if (connected) subscribeAll(socketRef.current, rooms);
  }, [rooms, connected]);

  useEffect(() => {
    setNotifyPermission(typeof Notification === 'undefined' ? 'unsupported' : Notification.permission);
  }, []);

  // Back on the tab: the open room's unread lines have now been seen.
  useEffect(() => {
    function onVisible() {
      const roomId = activeRoomIdRef.current;
      if (document.visibilityState === 'visible' && roomId) {
        setUnread((prev) => (prev[roomId] ? { ...prev, [roomId]: 0 } : prev));
      }
    }
    document.addEventListener('visibilitychange', onVisible);
    return () => document.removeEventListener('visibilitychange', onVisible);
  }, []);

  const totalUnread = Object.values(unread).reduce((a, b) => a + b, 0);
  useEffect(() => {
    document.title = totalUnread > 0 ? `(${totalUnread}) Realtime Chat` : 'Realtime Chat';
  }, [totalUnread]);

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
      const isActive = message.roomId === activeRoomIdRef.current;
      if (isActive) {
        setMessages((prev) => [...prev, message]);
      }
      void loadDisplayNames([message.senderId]);

      if (message.senderId === me.id) return; // your own lines never count as new
      const seen = isActive && document.visibilityState === 'visible';
      if (seen) return;
      setUnread((prev) => ({ ...prev, [message.roomId]: (prev[message.roomId] ?? 0) + 1 }));
      // Queued so notifications appear in arrival order even though the name lookup is async.
      notifyQueueRef.current = notifyQueueRef.current.then(() => notifyDesktop(message));
    });

    // The event may concern a user outside the active room (sockets stay subscribed
    // to every room they opened), so re-sync from the API instead of patching locally.
    socket.on('presence:update', () => {
      const roomId = activeRoomIdRef.current;
      if (roomId) void loadPresence(roomId);
    });

    socket.on('disconnect', () => setConnected(false));

    socket.on('connect', () => {
      setConnected(true);
      subscribeAll(socket, roomsRef.current); // (re)subscribe: a reconnect drops room membership
      const roomId = activeRoomIdRef.current;
      if (roomId) {
        void loadPresence(roomId); // deltas may have been missed while disconnected
      }
    });

    socketRef.current = socket;

    return () => {
      socket.disconnect();
    };
  }, []);

  async function senderName(senderId: string): Promise<string> {
    const known = displayNamesRef.current[senderId];
    if (known) return known;
    try {
      const res = await fetch(`/api/users?ids=${encodeURIComponent(senderId)}`);
      const users: { id: string; displayName: string }[] = res.ok ? await res.json() : [];
      return users[0]?.displayName ?? 'someone';
    } catch {
      return 'someone';
    }
  }

  async function notifyDesktop(message: Message) {
    if (typeof Notification === 'undefined' || Notification.permission !== 'granted') return;
    const room = roomsRef.current.find((r) => r.id === message.roomId);
    const sender = await senderName(message.senderId);
    const n = new Notification(`${sender} in #${room?.name ?? 'room'}`, {
      body: message.content.length > 140 ? `${message.content.slice(0, 140)}…` : message.content,
      tag: `room-${message.roomId}`, // one notification per room, replaced by the newest
    });
    n.onclick = () => {
      window.focus();
      void selectRoom(message.roomId);
      n.close();
    };
  }

  async function enableNotifications() {
    if (typeof Notification === 'undefined') return;
    setNotifyPermission(await Notification.requestPermission());
  }

  async function loadPresence(roomId: string) {
    const res = await fetch(`/api/rooms/${roomId}/presence`);
    if (!res.ok) return;
    const { onlineUserIds: ids } = await res.json();
    if (roomId === activeRoomIdRef.current) setOnlineUserIds(ids);
  }

  async function selectRoom(roomId: string) {
    setActiveRoomId(roomId);
    setOnlineUserIds([]);
    setUnread((prev) => (prev[roomId] ? { ...prev, [roomId]: 0 } : prev));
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
    const content = draft;
    // Clear at once, not in the ack: a late ack would wipe whatever was typed next.
    setDraft('');
    socketRef.current?.emit(
      'message:send',
      { roomId: activeRoomId, content },
      (res?: { success: boolean; error?: string }) => {
        if (res && !res.success) {
          console.error('Failed to send message', res.error);
          setDraft((current) => (current === '' ? content : current)); // give it back to retry
        }
      },
    );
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
      <div className="chat-body">
        <aside className="sidebar">
          <div className="brand">
            <span className="brand-prompt" aria-hidden="true">~/</span>
            <span className="sidebar-title">Realtime Chat</span>
          </div>

          <div className="sidebar-section-label">
            <span>channels</span>
            <span className="count">{rooms.length}</span>
          </div>
          {rooms.length === 0 ? (
            <p className="room-list-empty">
              <span className="comment">{'// no channels yet'}</span>
              <br />
              <span className="comment">{'// $ new <name> or $ join <id>'}</span>
            </p>
          ) : (
            <ul className="room-list">
              {rooms.map((room) => {
                const count = unread[room.id] ?? 0;
                const classes = ['room-item'];
                if (room.id === activeRoomId) classes.push('room-item--active');
                if (count > 0) classes.push('room-item--unread');
                return (
                  <li key={room.id}>
                    <button
                      className={classes.join(' ')}
                      onClick={() => selectRoom(room.id)}
                      aria-label={count > 0 ? `${room.name}, ${count} unread` : room.name}
                    >
                      <span className="room-hash" aria-hidden="true">
                        #
                      </span>
                      <span className="room-name">{room.name}</span>
                      {count > 0 && (
                        <span className="unread-badge" aria-hidden="true">
                          {count > 99 ? '99+' : count}
                        </span>
                      )}
                    </button>
                  </li>
                );
              })}
            </ul>
          )}

          <div className="sidebar-actions">
            <form
              className="cmd-form"
              onSubmit={(e) => {
                e.preventDefault();
                if (newRoomName.trim()) void createRoom();
              }}
            >
              <span className="cmd-prefix" aria-hidden="true">
                $ new
              </span>
              <input
                value={newRoomName}
                onChange={(e) => setNewRoomName(e.target.value)}
                placeholder="New room name"
                aria-label="New room name"
                spellCheck={false}
              />
              <button className="btn-cmd" type="submit">
                Create
              </button>
            </form>
            <form
              className="cmd-form"
              onSubmit={(e) => {
                e.preventDefault();
                if (joinRoomId.trim()) void joinRoom();
              }}
            >
              <span className="cmd-prefix" aria-hidden="true">
                $ join
              </span>
              <input
                value={joinRoomId}
                onChange={(e) => setJoinRoomId(e.target.value)}
                placeholder="Room id to join"
                aria-label="Room id to join"
                spellCheck={false}
              />
              <button className="btn-cmd" type="submit">
                Join
              </button>
            </form>
          </div>

          <div className="me">
            <span className="me-status" aria-hidden="true" />
            <span className="me-name" style={toneStyle(me.id)}>
              {me.displayName}
            </span>
            <span className="me-host">@realtime-chat</span>
          </div>
        </aside>

        <main className="main-column">
          <header className="chat-header">
            {activeRoom ? (
              <div className="chat-header-room">
                <span className="chat-header-title">
                  <span className="room-hash">#</span>
                  {activeRoom.name}
                </span>
                <span className="room-id">
                  <span className="room-id-label">id:</span>
                  <code className="room-id-value" title="Share this id so others can join">
                    {activeRoom.id}
                  </code>
                  <button className="btn-copy" onClick={() => copyRoomId(activeRoom.id)}>
                    {copied ? 'Copied' : 'Copy'}
                  </button>
                </span>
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
              <div className="log-banner">
                <span className="comment">{`// joined #${activeRoom?.name ?? ''}. history loaded.`}</span>
              </div>
              {messages.length === 0 && (
                <div className="empty-room">
                  <span className="comment">{'// no messages yet. say hello.'}</span>
                </div>
              )}
              {groups.map((group) => {
                const mine = group.senderId === me.id;
                const name = mine ? me.displayName : displayNames[group.senderId];
                return (
                  <div
                    className={mine ? 'message-group message-group--mine' : 'message-group'}
                    key={group.messages[0].id}
                  >
                    {group.messages.map((m, i) => (
                      <div className="message-row" key={m.id}>
                        <time className="message-time" dateTime={m.createdAt}>
                          {i === 0 ? formatTime(m.createdAt) : ''}
                        </time>
                        <span className="message-nick" style={toneStyle(group.senderId)}>
                          {i === 0 && (
                            <span className={mine ? 'message-you' : 'message-sender'}>{name ?? '…'}</span>
                          )}
                        </span>
                        <span className="message-content">{m.content}</span>
                      </div>
                    ))}
                  </div>
                );
              })}
            </div>
          ) : (
            <div className="empty-state">
              <div className="empty-state-art" aria-hidden="true">
                realtime-chat <span className="comment">v2</span>
                <span className="cursor" />
              </div>
              <p className="empty-state-title">Pick a room to start chatting</p>
              <p className="empty-state-hint">
                <span className="comment">{'// select a channel on the left, or run '}</span>
                <code>$ new</code> / <code>$ join</code>
              </p>
            </div>
          )}

          {activeRoomId && (
            <div className="composer">
              <div className="composer-field">
                <span className="composer-prompt" aria-hidden="true">
                  ❯
                </span>
                <input
                  value={draft}
                  onChange={(e) => setDraft(e.target.value)}
                  onKeyDown={handleDraftKeyDown}
                  placeholder={`message #${activeRoom?.name ?? ''}`}
                  aria-label="Message"
                  spellCheck={false}
                />
                <button className="btn-send" onClick={sendMessage} aria-label="Send" disabled={!draft.trim()}>
                  ↵ send
                </button>
              </div>
            </div>
          )}
        </main>
      </div>

      <footer className="status-bar">
        <span className={connected ? 'status-item status-ok' : 'status-item status-off'}>
          <span className="status-dot" aria-hidden="true" />
          {connected ? 'ws connected' : 'ws disconnected'}
        </span>
        {activeRoom && <span className="status-item">#{activeRoom.name}</span>}
        {activeRoom && <span className="status-item">{messages.length} msgs</span>}
        {totalUnread > 0 && <span className="status-item status-unread">{totalUnread} unread</span>}
        <span className="status-spacer" />
        {notifyPermission === 'default' && (
          <button className="status-item status-button" onClick={enableNotifications}>
            🔔 enable notifications
          </button>
        )}
        {notifyPermission === 'granted' && <span className="status-item">🔔 notifications on</span>}
        {notifyPermission === 'denied' && (
          <span className="status-item" title="Allow notifications for this site in your browser settings">
            🔕 notifications blocked
          </span>
        )}
        <span className="status-item">{me.displayName}</span>
        <span className="status-item">utf-8</span>
      </footer>
    </div>
  );
}

// room:subscribe is idempotent on the gateway (Socket.IO join), so re-sending for
// rooms already joined is harmless.
function subscribeAll(socket: Socket | null, rooms: Room[]) {
  if (!socket?.connected) return;
  for (const room of rooms) socket.emit('room:subscribe', { roomId: room.id });
}

interface MessageGroup {
  senderId: string;
  messages: Message[];
}

const GROUP_WINDOW_MS = 5 * 60 * 1000;

// Consecutive messages from one sender within 5 minutes share one nick/time.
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
  return new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
}

// A stable nick colour per id (terminal palette), so a person keeps their colour everywhere.
const TONES = ['#58a6ff', '#3fb950', '#d29922', '#f778ba', '#56d4dd', '#ffa657', '#ff7b72', '#a5d6ff'];
function toneStyle(id: string): React.CSSProperties {
  let h = 0;
  for (let i = 0; i < id.length; i++) h = (h * 31 + id.charCodeAt(i)) | 0;
  return { ['--tone' as string]: TONES[Math.abs(h) % TONES.length] };
}
