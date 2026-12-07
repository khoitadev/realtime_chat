'use client';
import { useState } from 'react';
import { useRouter } from 'next/navigation';
import { AuthLayout } from '../auth-layout';

export default function RegisterPage() {
  const router = useRouter();
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [displayName, setDisplayName] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [pending, setPending] = useState(false);

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    setPending(true);
    try {
      const res = await fetch('/api/register', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ email, password, displayName }),
      });
      if (!res.ok) {
        const body = await res.json();
        setError(body.message ?? 'Register failed');
        return;
      }
      router.push('/chat');
    } finally {
      setPending(false);
    }
  }

  return (
    <AuthLayout
      command="realtime-chat register"
      title="Create your account"
      subtitle="make a room, share its id, chat in real time"
      footer={
        <>
          Already have an account? <a href="/login">Login</a>
        </>
      }
    >
      <form className="auth-form" onSubmit={handleSubmit}>
        {error && <p className="error-banner">{error}</p>}
        <label className="field">
          <span>Email</span>
          <input
            type="email"
            autoComplete="email"
            placeholder="you@example.com"
            value={email}
            onChange={(e) => setEmail(e.target.value)}
          />
        </label>
        <label className="field">
          <span>Display name</span>
          <input
            autoComplete="nickname"
            placeholder="How others see you"
            value={displayName}
            onChange={(e) => setDisplayName(e.target.value)}
          />
        </label>
        <label className="field">
          <span>Password</span>
          <input
            type="password"
            autoComplete="new-password"
            placeholder="At least 8 characters"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
          />
        </label>
        <button className="btn-primary" type="submit" disabled={pending}>
          {pending ? 'Creating account…' : 'Register'}
        </button>
      </form>
    </AuthLayout>
  );
}
