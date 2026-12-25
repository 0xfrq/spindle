# Security Policy

## Reporting a vulnerability

Report suspected vulnerabilities privately to the project maintainers (for example through a private
GitHub security advisory on the repository). Include reproduction steps, affected versions or commits,
and impact. Do not open a public issue for unpatched vulnerabilities.

## Security model

Every resource is scoped to the organization embedded in the access token. Queries filter by
`organization_id`, and cross-organization identifiers return 404.

Passwords are hashed with Argon2id (64 MiB, t=3, p=2 by default; tests use lighter parameters). Access
tokens are HS256 JWTs with pinned algorithm, issuer and audience and a 15 minute default lifetime.
Refresh tokens are opaque 256-bit random values stored as SHA-256 hashes, rotated on every use, with
reuse detection that revokes the whole token family.

Access and refresh tokens for the console live in HttpOnly, SameSite=Lax cookies (`spindle_at`,
`spindle_rt`). State-changing requests authenticated by cookie require a matching `X-CSRF-Token` header
and `spindle_csrf` cookie (double submit).

RBAC roles are `viewer` (read), `developer` (create workflows, runs, schedules and run actions), `admin`
(plus audit logs) and `owner` (all).

The WorkerControl gRPC service requires a shared bearer token compared in constant time. Production
configuration rejects `SPINDLE_GRPC_INSECURE=true`; provide TLS certificates, optionally requiring client
certificates via `SPINDLE_GRPC_TLS_CA_FILE`.

Rate limiting is a fixed window per client IP in Redis. Redis is fail-open: if it is unavailable,
requests are allowed and `spindle_redis_failures_total` is incremented.

Security-relevant actions (registration, login, failed login, refresh reuse, workflow and version
creation, run creation/cancel/retry, schedules, organization changes) are appended to `audit_logs`.

Never commit real secrets. The Compose `.env.example`, Kubernetes secret example and Helm `values.yaml`
contain placeholders only.

## Production checklist

- Set `SPINDLE_ENV=production`, real `SPINDLE_JWT_SECRET` (32+ random characters) and a long
  `SPINDLE_WORKER_TOKEN`.
- Use TLS for the API (ingress/load balancer), gRPC (certificates, `SPINDLE_GRPC_INSECURE=false`), and
  set `SPINDLE_COOKIE_SECURE=true`.
- Use PostgreSQL with TLS and restricted network access. Back up the database; it is the source of truth.
- Run at least two API and scheduler replicas; multiple scheduler replicas coordinate with row locks.
- Rotate credentials and review audit logs. Replace the demo worker with your own handler binary and set
  `SPINDLE_DEMO_HANDLERS=false`.
