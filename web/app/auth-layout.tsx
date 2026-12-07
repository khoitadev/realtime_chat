// Shared frame for the login and register pages: a terminal window.
export function AuthLayout({
  command,
  title,
  subtitle,
  footer,
  children,
}: {
  command: string;
  title: string;
  subtitle: string;
  footer: React.ReactNode;
  children: React.ReactNode;
}) {
  return (
    <div className="auth-shell">
      <div className="auth-card">
        <div className="term-titlebar">
          <span className="term-dots" aria-hidden="true">
            <span />
            <span />
            <span />
          </span>
          <span className="term-title">guest@realtime-chat: ~</span>
        </div>
        <div className="term-body">
          <p className="term-line">
            <span className="term-prompt">$</span> {command}
          </p>
          <h1>{title}</h1>
          <p className="auth-subtitle">
            <span className="comment">{`// ${subtitle}`}</span>
          </p>
          {children}
          <p className="auth-secondary">{footer}</p>
        </div>
      </div>
    </div>
  );
}
