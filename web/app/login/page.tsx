'use client';
import { useState } from 'react';
import { useRouter } from 'next/navigation';
import { AuthLayout } from '../auth-layout';

export default function LoginPage() {
  const router = useRouter();
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [pending, setPending] = useState(false);

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    setPending(true);
    try {
      const res = await fetch('/api/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ email, password }),
      });
      if (!res.ok) {
        const body = await res.json();
        setError(body.message ?? 'Login failed');
        return;
      }
      router.push('/chat');
    } finally {
      setPending(false);
    }
  }

  return (
    <AuthLayout
      command="realtime-chat login"
      title="Welcome back"
      subtitle="sign in to pick up your conversations"
      footer={
        <>
          No account? <a href="/register">Register</a>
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
          <span>Password</span>
          <input
            type="password"
            autoComplete="current-password"
            placeholder="Your password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
          />
        </label>
        <button className="btn-primary" type="submit" disabled={pending}>
          {pending ? 'Signing in…' : 'Login'}
        </button>
      </form>
    </AuthLayout>
  );
}
