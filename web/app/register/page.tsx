'use client';
import { useState } from 'react';
import { useRouter } from 'next/navigation';

export default function RegisterPage() {
  const router = useRouter();
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [displayName, setDisplayName] = useState('');
  const [error, setError] = useState<string | null>(null);

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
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
  }

  return (
    <div className="auth-shell">
      <div className="auth-wordmark">Realtime Chat</div>
      <div className="auth-card">
        <h1>Register</h1>
        <form className="auth-form" onSubmit={handleSubmit}>
          {error && <p className="error-banner">{error}</p>}
          <label className="field">
            <span>Email</span>
            <input
              placeholder="you@example.com"
              value={email}
              onChange={(e) => setEmail(e.target.value)}
            />
          </label>
          <label className="field">
            <span>Display name</span>
            <input
              placeholder="Display name"
              value={displayName}
              onChange={(e) => setDisplayName(e.target.value)}
            />
          </label>
          <label className="field">
            <span>Password</span>
            <input
              placeholder="Password"
              type="password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
            />
          </label>
          <button className="btn-primary" type="submit">
            Register
          </button>
        </form>
        <p className="auth-secondary">
          Already have an account? <a href="/login">Login</a>
        </p>
      </div>
    </div>
  );
}
