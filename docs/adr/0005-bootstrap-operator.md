# 0005. The first operator comes from configuration

**Context.** Only an operator can create users, but the PRD does not say where
the first operator comes from, nor does its route list contain any for users and
keys (FR-US-01 and FR-US-02 need them).

**Decision.**
- `make up` generates `BOOTSTRAP_OPERATOR_API_KEY` into the git-ignored `.env`.
  user-service creates that operator at start if it does not exist yet. The key
  is never logged; only its SHA-256 hash is stored.
- Added operator-only routes: `POST /v1/admin/users`, and the creation and
  revocation of a user's API keys. A new key is shown once, in the response.
- Operators can see every container and saga. Other people's objects are 404,
  not 403, for developers, so that IDs cannot be probed.

**Consequences.** SHA-256 without salt is enough here, unlike for passwords: a
key has 32 random characters, so it cannot be guessed from its hash. The gateway
caches a key for 60 s, which means a revoked key works for up to another minute.
