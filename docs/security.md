# Security notes

See [`SECURITY.md`](../SECURITY.md) for reporting and the security model. This page adds
operational details.

## Authentication details

- Access tokens: HS256 JWT, 15 minute default TTL, claims `sub` (user id), `org`, `role`, `email`,
  `iss`, `aud`, `exp`, `iat`, `typ=access`. The parser pins the algorithm, issuer, audience and token
  type.
- Refresh tokens: opaque random values, sent to `POST /api/v1/auth/refresh` in the body (API clients)
  or via the `spindle_rt` cookie (console, requires `X-CSRF-Token`). Only SHA-256 hashes are stored. Every
  refresh rotates the token. Reusing a rotated token revokes the family.
- Console cookies: `spindle_at` (Path=/, HttpOnly), `spindle_rt` (Path=/api/v1/auth, HttpOnly),
  `spindle_csrf` (Path=/, readable). SameSite=Lax; Secure controlled by `SPINDLE_COOKIE_SECURE`.
- Workers authenticate to gRPC with `authorization: Bearer <SPINDLE_WORKER_TOKEN>`; the server compares
  SHA-256 hashes in constant time.

## TLS and mTLS verification

`TestWorkerStackTLS` runs the real WorkerControl gRPC server, scheduler loops and worker runtime with
generated CA, server and client certificates in two modes: server certificate only (the worker trusts
the CA) and mutual TLS (the server additionally requires a client certificate signed by the CA). It
also checks that a plaintext client cannot register against the TLS server and that a TLS client with
no client certificate cannot register against the mTLS server. The certificates are test-only files in
a temporary directory; the shipped Kubernetes/Helm manifests still need real secrets and were not
deployed.

## Hardening checklist

- Run with `SPINDLE_ENV=production` so dev secrets are rejected and TLS/secure cookies are mandatory.
- Generate long random `SPINDLE_JWT_SECRET` and `SPINDLE_WORKER_TOKEN` values from a secret manager.
- Terminate TLS at the ingress/load balancer and use TLS (optionally mutual TLS with
  `SPINDLE_GRPC_TLS_CA_FILE`) between workers and the API gRPC endpoint.
- NATS in the shipped manifests/Compose has no authentication. Restrict it to the private network or
  enable NATS accounts/TLS; the application uses `SPINDLE_NATS_URL` and supports credentials in the URL.
- Restrict PostgreSQL, Redis and object storage to the cluster network; use dedicated least-privilege
  credentials for the S3 bucket.
- Limit exposure of `/metrics` and admin listeners to the monitoring network.
- Replace the demonstration handlers and placeholder secrets in deployment examples before production.

## Known limitations relevant to security

- No email verification, password reset or MFA flow.
- No per-user access token revocation list; revoked sessions keep working with access tokens until the
  15 minute expiry.
- Rate limiting keys on the TCP peer IP and does not trust `X-Forwarded-For`.
- The audit log is append-only by convention; database-level immutability is not enforced.
- Multi-tenant isolation is enforced in application queries (organization id filters and checks) rather
  than row-level security policies. Review any new query for organization scoping.
