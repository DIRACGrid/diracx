# AuthDB internals

DiracX acts as the OAuth2 authorization server for DIRAC and DiracX clients (see [Auth in DiracX](../../admin/explanations/auth-with-diracx.md)). Like any authorization server it must keep a small amount of state across HTTP requests and restarts: in-flight login flows, and the status of every long-lived (refresh) token it has issued. That state lives in a dedicated SQL database, `DiracXAuthDB`, implemented in `diracx-db/src/diracx/db/sql/auth/` and accessed through the `AuthDB` class.

!!! warning "This is not the DIRAC AuthDB"

    Legacy DIRAC also has an `AuthDB`, with an entirely different schema and purpose. The `DiracX` prefix exists solely to avoid the name clash: in code, in connection settings (`DIRACX_DB_URL_AUTHDB`) and in the helm values (`sqlDbs.dbs.AuthDB.internalName`) the logical name is simply `AuthDB`.

## Design principle: store as little as possible

Access tokens are self-contained JWTs validated by signature, so they are **never stored** — a request that carries an access token is authenticated without any database access. What the database persists is exactly the two things that cannot be stateless:

1. the short-lived authorization flows that span browser redirects (device flows and authorization-code flows), and
2. the lifecycle state of refresh tokens (valid / revoked), which cannot be derived from the token itself.

Everything else (user identity, group, properties) is re-derived from the [configuration](../../admin/explanations/configuration.md) at token-issuance time.

## The tables

### `DeviceFlows`

One row per in-flight [OAuth2 device authorization flow](https://datatracker.ietf.org/doc/html/rfc8628) (CLI logins):

| Column                              | Content                                                                                                           |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `UserCode`                          | 8-character code the user types in the browser (vowel-free alphabet, per the RFC) — primary key                   |
| `DeviceCode`                        | **Hash** of the code the client polls with (unique)                                                               |
| `Status`                            | `PENDING` → `READY` → `DONE`, or `ERROR`                                                                          |
| `ClientID`, `Scope`, `CreationTime` | What the client asked for, and when                                                                               |
| `IDToken`                           | Claims received from the external IdP once the user has authenticated, until they are exchanged for DiracX tokens |

### `AuthorizationFlows`

One row per in-flight [authorization-code flow with PKCE](https://datatracker.ietf.org/doc/html/rfc6749#section-4.1) (web logins, and the DiracX↔IdP leg of every flow). Same status machine as `DeviceFlows`, plus the `CodeChallenge`/`CodeChallengeMethod`, `RedirectURI`, and the hashed authorization `Code` once the flow is `READY`.

Both flow tables store their secrets (device codes, authorization codes) **hashed**, so a database leak does not allow completing a flow. Flow rows are read with `SELECT … FOR UPDATE` so a code can be redeemed exactly once, and they are deleted by the cleanup job once older than `DIRACX_SERVICE_AUTH_COMPLETED_FLOW_RETENTION_MINUTES`.

### `RefreshTokens`

One row per refresh token ever issued (within the retention period).
There is deliberately no `EXPIRED` status: expiry is derived from the creation time encoded in the `JTI` (see below).

## The JTI is the refresh token's identity

The `jti` of a DiracX refresh token is a [uuid7](https://www.ietf.org/archive/id/draft-ietf-uuidrev-rfc4122bis-02.html#name-uuid-version-7) generated *before* the row is inserted, and the same value is embedded in the JWT handed to the client. Three things follow from this:

- **Lookup**: on a `refresh_token` grant, the `jti` claim of the presented token is the key into this table — no token-to-row mapping is needed.
- **Creation time**: uuid7 embeds the generation timestamp, so `uuid7_to_datetime(JTI)` is the token's creation time. Its expiry is `creation + refresh_token_expire_minutes` (where `refresh_token_expire_minutes` is the full window for a token issued at interactive login, or the *remaining* window for a rotated token — see [Rotation and lifetime](../../admin/explanations/auth-with-diracx.md#rotation-and-lifetime)).
- **Partitioning**: on MySQL (the production dialect) the table is `PARTITION BY RANGE COLUMNS(JTI)` with one monthly partition (`p_YYYY_M`). Since JTIs sort by time, a whole month of expired tokens is cleaned up by *dropping one partition* instead of deleting rows. `AuthDB.post_create` creates partitions 2 years ahead; the cleanup job keeps ~12 months of future partitions so the `p_future` catch-all never fills.

## Rotation state machine

On every `refresh_token` grant (`diracx-logic/src/diracx/logic/auth/token.py`):

1. The presented `jti` is looked up with `SELECT … FOR UPDATE`.
2. If its status is already `REVOKED`, a stolen-and-replayed token is assumed: **all** refresh tokens of the subject are revoked and the request is rejected (theft detection per [RFC 6749 section 10.4](https://datatracker.ietf.org/doc/html/rfc6749#section-10.4)).
3. Otherwise the row is flipped to `REVOKED` and a new row (`Status = CREATED`) is inserted for the replacement token, whose expiry inherits the replaced token's remaining lifetime.

Revoked rows are retained rather than deleted: they are the evidence the theft-detection check relies on, and they are removed eventually by the monthly partition drop, `DIRACX_SERVICE_AUTH_REFRESH_TOKEN_RETENTION_MONTHS` later. Refresh tokens minted via the legacy exchange endpoint are the one exception: they are never rotated, and therefore never revoked on refresh.

## What is not stored (and the consequences)

The security model only asks "is this token current?", "was it revoked?", and "which user is it?" — so the schema answers exactly those. Things it cannot answer, on purpose:

- **Which access token was issued, and when.** Access tokens leave no trace, so the database has no record of API usage. Per-request analytics belong to [OpenTelemetry](../../admin/explanations/opentelemetry.md), not to this table.
- **Token lineage.** When a refresh token is rotated, the old→new link is known at that instant but is not recorded: there is no `ParentJTI`/successor column, and no revocation timestamp. The theft check above needs the per-token status, not a chain. Consequences for anyone analyzing the data:
    - *Answerable per subject*: how many refreshes happened, when each refresh token was created (uuid7 gives precise timestamps), and the final deadline of a chain.
    - *Not reliably answerable per session*: which rotation replaced which (two concurrent sessions of the same user with the same scope produce indistinguishable, interleaved rows), and when a chain actually stopped being used or was revoked.
- **History beyond retention.** Rows older than `DIRACX_SERVICE_AUTH_REFRESH_TOKEN_RETENTION_MONTHS` are dropped with their partition.

## Operations

- The database itself is created by hand (it has no DIRAC counterpart): [Creating the DiracXAuthDB](../../admin/how-to/install/installing.md#create-the-diracxauthdb). The tables are created by `python -m diracx.db init-sql`.
- The connection URL comes from `DIRACX_DB_URL_AUTHDB`; the helm chart maps the logical `AuthDB` to the physical `DiracXAuthDB` via `sqlDbs.dbs.AuthDB.internalName`.
- Cleanup runs as a Kubernetes CronJob (`cleanupAuthDB` in the helm chart, monthly by default) and executes `cleanup_expired_data` from `diracx-logic/src/diracx/logic/auth/management.py`: it maintains the `RefreshTokens` partitions and deletes old rows from the two flow tables. It must not be disabled: it is both the disk-space hygiene and the retention guarantee for token data.
- Partition maintenance is MySQL-only; on SQLite (development/testing) the table is unpartitioned and expired rows simply accumulate.
