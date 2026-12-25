# ADR 0005: Authentication, rotating refresh sessions, CSRF and RBAC

## Status
Accepted. Implemented and verified by integration tests.

## Decision
- Passwords are hashed with Argon2id in PHC string format (defaults 64 MiB, t=3, p=2; valid ranges
  enforced when parsing). Tests use lower memory parameters for speed.
- Access tokens are HS256 JWTs with the signing algorithm pinned on parse, plus issuer, audience,
  token type and lifetime validation. Defaults: 15 minutes access, 7 days refresh. Claims carry user id,
  organization id, role and email.
- Refresh tokens are opaque 256-bit random strings. Only their SHA-256 hash is stored, grouped in a
  family. Every refresh rotates: the presented token is marked revoked with `replaced_by`, a successor is
  issued. Presenting an already rotated token is treated as theft: the whole family is revoked and
  `refresh_token_reused` is returned (and audited). Tokens revoked without a successor (logout or an
  earlier family revocation) simply return `invalid_refresh_token`.
- Browser sessions use cookies `spindle_at` and `spindle_rt` (HttpOnly, SameSite=Lax, Secure in
  production) plus a readable `spindle_csrf` cookie. State-changing requests authenticated by cookie
  must present `X-CSRF-Token` equal to the CSRF cookie. API clients use `Authorization: Bearer` and are
  not subject to CSRF checks.
- Roles: `viewer` reads; `developer` also creates workflows/versions/runs/schedules and cancels or
  retries runs; `admin` also reads audit logs; `owner` can do everything, including creating
  organizations from the console.
- Registration creates a personal organization with the user as owner. Users can create more
  organizations and switch the organization embedded in their session (a new refresh family is issued).

## Consequences
- Stolen refresh tokens are detectable through reuse and revoking the family limits damage.
- Access tokens are stateless: logout and reuse revocation do not invalidate outstanding access tokens
  before their short expiry. Operators should keep the access TTL short.
- Cookie-based flows need the CSRF header; the console reads the CSRF cookie on each request.
