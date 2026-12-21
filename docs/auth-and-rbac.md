# Authentication (AuthN) & Authorization (AuthZ) in SpectraGQL

SpectraGQL enforces **zero-trust authentication and authorization at the gateway edge** before GraphQL queries hit your upstream resolvers (Mode A) or GraphQL mutations enter your append-only event sink (Mode B). All hot-path security checks are designed for sub-millisecond overhead: cryptographically verified tokens are cached in a bounded L1 LRU cache, CEL keys are pre-allocated once via `LazyLock`, and identity headers are unconditionally stripped and re-injected to prevent spoofing.

---

## 1. High-Level Security Pipeline

```mermaid
flowchart LR
    Req["Incoming Request"] --> Strip["Strip Spoofable Identity Headers\n(x-user-id, x-tenant-id, x-user-roles)"]
    Strip --> AuthN["1. Edge AuthN\nService Token | OIDC/JWKS (RS256/Ed25519) | HS256 | WASM"]
    AuthN --> RBAC["2. Operation RBAC\nPolicyMode Continuum + Role Grants"]
    RBAC --> ABAC["3. Declarative ABAC (CEL)\nclaims.* + variables + request.*"]
    ABAC --> Pool["4. Upstream Pool Zero-Trust\nCIDR Allowlist + require_auth + allowed_roles"]
    Pool --> Inject["Inject Verified Headers\n(x-user-id, x-tenant-id, x-user-roles)"]
    Inject --> Target["Mode A Upstream / Mode B Event Sink"]
```

### Hot-Path Performance Guarantees
* **Bounded L1 Token Cache:** Verified JWT claims are cached in a bounded `LruCache` (default capacity **10,000** entries, **60s** TTL clamped to token `exp + 60s` clock skew leeway) so signature verification does not run on every request.
* **Lock-Free Service Token Lookup:** Machine-to-machine service tokens are stored as SHA-256 hashes inside an `ArcSwap` registry and verified in constant time.
* **Zero-Allocation CEL Evaluation:** CEL expressions are compiled once on startup/reload and bind `claims`/`auth` keys using compile-time `LazyLock<cel::objects::Key>`.
* **Out-of-Band Audit Events:** Edge rejections publish structured CloudEvents audit records to the active event broker (`interceptors.rejected.<operation_name>` or `interceptors.rejected.upstream.<pool_name>`).

---

## 2. Authentication (AuthN) Mechanisms

SpectraGQL supports **four edge AuthN mechanisms** plus dedicated **control-plane AuthN** (deployment and admin APIs).

> [!NOTE]
> **Scope of Edge AuthN:** SpectraGQL performs **stateless token verification** at the edge. It does not host OAuth2/OIDC login flows, issue user passwords, or manage browser session cookies—user login and token issuance are handled by your external OIDC Identity Provider (Clerk, Auth0, Keycloak, Cognito, Supabase) or by **SpectraFlux** (the built-in `authn` Fluxcell). Mutual TLS (mTLS) client certificates and WebSocket `connection_init` auth enforcement are not currently implemented.

### 2.1 External OIDC / Remote JWKS (`RS256`, `EdDSA` / `Ed25519`)
Configure `jwks_url` on an `rbac` (or `auth`) interceptor to verify asymmetric JWTs issued by any OIDC-compliant provider:

* **Supported Algorithms:** `RS256` (`kty: "RSA"`) and `EdDSA` / `Ed25519` (`kty: "OKP"`, `crv: "Ed25519"`), verified with `ring`.
  *(Note: `RS384`, `RS512`, and `ES256`/`EC` keys are not currently supported.)*
* **JWKS Refresh:** SpectraGQL runs a background Tokio refresh loop every **3600 seconds (1 hour)** to rotate keys automatically.
* **Token Extraction & Claims:** RFC 6750 case-insensitive `Authorization: Bearer <token>` extraction; RFC 7519 `exp` and `nbf` validation with a **60-second** clock skew leeway.

```toml
[interceptors.rbac_guard]
type = "rbac" # alias: "auth"
stage = "request"
jwks_url = "https://your-idp.example.com/.well-known/jwks.json"
mutations_default = "deny_unlisted"
queries_default = "pass_all"
unauthenticated_ops = ["IntrospectionQuery", "__schema"]

# Claim extraction paths (supports top-level keys and dot-separated nested JSON paths)
subject_path = "sub"
tenant_path = "org_id"
roles_path = "roles"
permissions_path = "permissions"

[interceptors.rbac_guard.roles]
admin = ["*"]
editor = ["createPost", "updatePost", "getPosts"]
viewer = ["getPosts"]

[gql]
interceptors = ["rbac_guard"]
```

#### Common IdP Claim Mapping Recipes
| Identity Provider | `subject_path` | `tenant_path` | `roles_path` | `permissions_path` |
| :--- | :--- | :--- | :--- | :--- |
| **Clerk** | `"sub"` | `"org_id"` | `"org_role"` (or custom `"roles"`) | `"org_permissions"` |
| **Auth0** | `"sub"` | `"org_id"` | `"https://your-app.com/roles"` | `"permissions"` |
| **Keycloak** | `"sub"` | `"tenant_id"` | `"realm_access.roles"` | `"scope"` |
| **SpectraFlux `authn`** | `"sub"` | `"org_id"` | `"roles"` | `"permissions"` |

Both `roles_path` and `permissions_path` accept either a JSON array of strings (`["admin", "editor"]`) or a comma/whitespace-delimited string (`"admin,editor"`).

---

### 2.2 Symmetric HMAC (`HS256`) JWTs (Pairing with SpectraFlux `authn` in HS256 Mode)
For self-contained deployments using SpectraFlux's built-in `authn` Fluxcell in symmetric `HS256` mode (or any internal `HS256` token issuer), configure `secret` instead of `jwks_url`. Use the `env:` prefix to load the shared secret from an environment variable rather than committing it to `spectra.toml`:

```toml
[interceptors.rbac_guard]
type = "rbac"
stage = "request"
secret = "env:SPECTRA_JWT_SECRET"
mutations_default = "deny_unlisted"
queries_default = "pass_all"
unauthenticated_ops = ["IntrospectionQuery", "requestMagicLink", "verifyMagicLink"]

[interceptors.rbac_guard.roles]
admin = ["*"]
viewer = ["getProfile", "listItems"]
```

*(Ensure `SPECTRA_JWT_SECRET` matches the `SPECTRA_JWT_SECRET` configured on your SpectraFlux runtime.)*

---

### 2.3 Scoped Machine-to-Machine (M2M) Service Tokens
For CI/CD pipelines, cron jobs, and backend services, SpectraGQL provides non-JWT scoped **Service Tokens** (`ServiceTokenRegistry`):

* **Token Format:** `st_<uuidv7_simple>_<12_hex_chars>` (plaintext is shown once at creation time).
* **Storage & Verification:** Stored as SHA-256 hex hashes (`token_hash`) in `[[service_tokens]]` inside a lock-free `ArcSwap` map and compared in constant time.
* **3-Dimensional Scoping (Fail-Closed):**
  1. `app_id`: Case-insensitive match against the resolved app ID or `x-spectra-app` header (fails closed if scoped and the request lacks an app ID).
  2. `allowed_upstreams`: Case-insensitive match against `target_upstream_pool` (supports `"*"`; fails closed if non-empty and no upstream is targeted).
  3. `allowed_operations`: Exact operation name match or `"*"`.
* **Synthesized Claims:** A valid service token populates `AuthClaims` with `subject = "service:<name>"`, `roles = ["service_account"]`, `tenant_id = app_id`, and `permissions = allowed_operations`.
* **Interaction with Interceptors:**
  * `RbacRequestInterceptor` automatically checks `ServiceTokenRegistry` **before** JWT verification; if a service token matches all 3 scope dimensions, RBAC role grants are bypassed (`is_service_token = true`).
  * You can also attach the standalone passive `type = "native"`, `kind = "service_tokens"` interceptor (`ServiceTokenInterceptor`) to populate `claims` and `x-user-id` for CEL or Upstream Zero-Trust evaluation without running full RBAC.

#### Static TOML Configuration (`spectra.toml`)
```toml
[[service_tokens]]
id = "tok_ci_runner"
name = "ci-deployer"
token_hash = "<64-char-sha256-hex>"
app_id = "your-app"
allowed_upstreams = ["spectral_flux"]
allowed_operations = ["deployFluxcell", "activateFluxcell"]
revoked = false
```

#### Live Lifecycle Management via Admin API
All mutation endpoints below require `SPECTRA_ADMIN_TOKEN` (when configured) and persist changes back to the active `ConfigStore`:
* `GET /admin/api/v1/tokens` — List service tokens (hashes masked).
* `POST /admin/api/v1/tokens` — Create a new service token (returns plaintext `token` once).
* `POST /admin/api/v1/tokens/{id}/revoke` — Instantly revoke a token lock-free.
* `DELETE /admin/api/v1/tokens/{id}` (or `POST /admin/api/v1/tokens/{id}/delete`) — Permanently delete a token.

---

### 2.4 Custom WASM Auth Interceptors
For proprietary token formats, API-key lookups, or custom header verification, attach a WebAssembly interceptor (`type = "wasm"`):

```toml
[wasm]
strict_aot = false # Set true in production to require pre-compiled .cwasm
allow_jit = true
epoch_tick_interval_ms = 1

[interceptors.custom_api_key_auth]
stage = "request"
type = "wasm"
module = "modules/api_key_auth.cwasm"
function = "spectragql_intercept_request"
timeout_ms = 5
max_memory_bytes = 16777216 # 16 MB
fail_mode = "fail_closed"   # "fail_closed" (default) | "fail_open"
circuit_breaker_failures = 5
circuit_breaker_reset_ms = 30000
```

WASM request interceptors receive a JSON envelope (`{ request_id, operation_name, operation_type, uri, method, headers, body }`) and return `{ verdict: "pass" | "reject" | "transform", ... }`. *(Note: WASM interceptors receive raw `headers`, not parsed `AuthClaims`.)*

---

## 3. Authorization (AuthZ) Mechanisms

### 3.1 Operation-Level RBAC (`RbacRequestInterceptor`)
Operation-level RBAC is evaluated independently for GraphQL **mutations** (`mutations_default`) and **queries** (`queries_default`) along a four-stage **Policy Mode Continuum**:

| Policy Mode | Aliases | Behavior | Default For |
| :--- | :--- | :--- | :--- |
| `pass_all` | `permissive` | Never blocks; still verifies token and injects identity headers if a valid Bearer token is present. | `queries_default` |
| `audit_only` | — | Evaluates rules and emits `AUTH_AUDIT` warnings/events without blocking traffic. Ideal for safe rollouts. | `mutations_default` |
| `allow_authenticated` | — | Requires a valid token (`401 AUTHENTICATION_REQUIRED`); permits any unmapped operation once authenticated. | — |
| `deny_unlisted` | `strict`, `zero_trust` | Requires a valid token (`401`) **and** an explicit role grant in `[interceptors.<name>.roles]` (`403 FORBIDDEN`) unless listed in `unauthenticated_ops`. | Recommended for production mutations |

* **Default `unauthenticated_ops`:** Always pre-seeded with `IntrospectionQuery`, `__schema`, `requestMagicLink`, and `verifyMagicLink`. Any entries in `unauthenticated_ops = [...]` are appended to this set.
* **Wildcard Role:** A user holding role `"*"` matches any required operation role.

---

### 3.2 Attribute-Based Access Control (ABAC) via CEL
Chain a `type = "cel"` interceptor **after** `rbac_guard` in `[gql] interceptors = ["rbac_guard", "tenant_abac"]` (or on a specific `[gql.routes.<name>]`) to enforce fine-grained rules combining verified claims, GraphQL variables, and HTTP headers.

#### CEL Request Variables
| Variable | Fields / Type | Description |
| :--- | :--- | :--- |
| `claims` / `auth` | `sub`, `subject`, `tenant_id`, `org_id`, `roles`, `permissions`, `is_authenticated`, `raw` | Verified `AuthClaims` populated by `rbac_guard` or `service_tokens`. (`claims` and `auth` are identical aliases.) |
| `operation_name` | `string` | Parsed GraphQL operation name |
| `variables` | `map` | Parsed GraphQL `variables` JSON object |
| `query` | `string` | Raw GraphQL query string |
| `request` | `method`, `uri`, `path`, `headers` | HTTP request metadata |
| `headers` | `map<string, string>` | Lowercased HTTP request headers |
| `body` / `raw_body` | `map` / `string` | Parsed JSON body / raw body string |

*(In `stage = "response"` CEL interceptors, `status`, `duration_ms`, `request_id`, `operation_name`, `headers`, `body`, `raw_body`, `response`, and top-level JSON keys like `data`/`errors` are bound; `claims`/`auth` are not bound at the response stage.)*

#### Actions: `reject` vs. `audit`
* **`action = "reject"` (default — Invariant Mode):** Expression must evaluate to `true` to pass; `false` or evaluation error rejects with `status_code` (default `403` for request, `500` for response), `code` (default `POLICY_VIOLATION`), and `message`.
* **`action = "audit"` (alias `"flag"`):** Emits an audit verdict when the expression evaluates to `true` without blocking the request.

#### Example: Multi-Tenant Isolation & Resource Ownership
```toml
[interceptors.tenant_abac]
stage = "request"
type = "cel"
expression = "!claims.is_authenticated || !('tenantId' in variables) || variables['tenantId'] == claims.tenant_id || 'admin' in claims.roles"
status_code = 403
code = "TENANT_ISOLATION_VIOLATION"
message = "Cross-tenant access is forbidden"

[gql]
interceptors = ["rbac_guard", "tenant_abac"]
```

---

### 3.3 Upstream Pool Zero-Trust Access Policies
Before SpectraGQL opens any backend TCP socket to an upstream pool, it evaluates `[upstream.access]` or `[upstreams.<name>.access]` (`CompiledUpstreamAccess`):

```toml
[upstreams.internal_billing]
addr = "billing.internal:5000"
name = "internal_billing"

[upstreams.internal_billing.access]
policy = "deny_unlisted" # "pass_all" (default) | "audit_only" | "allow_authenticated" | "deny_unlisted" | "deny_all"
require_auth = true
allowed_roles = ["admin", "billing_service", "service_account"]
allowed_cidrs = ["10.0.0.0/8", "172.16.0.0/12", "::1/128"]
```

**Evaluation Order:**
1. **`policy == "deny_all"`** → `403 UPSTREAM_ACCESS_DENIED`.
2. **`allowed_cidrs`** (IPv4, IPv6, and IPv4-mapped IPv6 bitwise CIDR check) → `403 UPSTREAM_CIDR_DENIED` (or audit in `audit_only`).
3. **Authentication check** (triggered if `require_auth = true`, `policy` is `allow_authenticated` / `deny_unlisted`, or `allowed_roles` is non-empty) → `401 UPSTREAM_AUTH_REQUIRED` if unauthenticated.
4. **`allowed_roles`** (case-insensitive role match or `"*"`) → `403 UPSTREAM_ROLE_DENIED`.

* **Hierarchical Shard Propagation:** For `algorithm = "sharded_consistent"`, pool access policies propagate recursively to child shard pools (up to depth 8).
* **Audit Events:** Rejections publish CloudEvents payloads to `interceptors.rejected.upstream.<pool_name>`.
* *(Note: `attestation = true` is accepted in config and surfaced in `/admin/api/v1/security`, but cryptographic upstream request signing is not yet active.)*

---

## 4. Defense-in-Depth Identity Header Contract

To prevent clients from spoofing downstream identity headers:
1. **Unconditional Stripping:** Before running auth evaluation, SpectraGQL strips any client-supplied `x-user-id`, `x-tenant-id`, and `x-user-roles` headers.
2. **Verified Re-Injection:** Upon successful JWT or service-token verification, SpectraGQL injects:
   * `x-user-id` — from `claims.subject` (or `service:<name>`)
   * `x-tenant-id` — from `claims.tenant_id` (if present)
   * `x-user-roles` — comma-separated list of `claims.roles`

*(Note: `x-user-email` is **not** injected by SpectraGQL. Downstream services and SpectraFlux Fluxcells should read `x-user-id`, `x-tenant-id`, and `x-user-roles`—see SpectraFlux's `docs/authz.md`.)*

---

## 5. Control Plane & Operational Security

### 5.1 Remote Fluxcell Deployment Auth (`DeployAuthInterceptor`)
Deployment mutations (`deployFluxcell`, `activateFluxcell`, `removeFluxcell`) are disabled by default (`enabled = false` in `spectra.toml`) and guarded by `DeployAuthInterceptor` (`type = "native"`, `kind = "deploy_auth"`):

* **Token Resolution Precedence (12-Factor First):**
  1. `SPECTRA_DEPLOY_TOKEN` environment variable
  2. `SPECTRAGQL_DEPLOY_TOKEN` environment variable
  3. `[interceptors.<name>].token` in `spectra.toml`
  4. `[admin].deploy_token` in `spectra.toml`
* **Fail-Closed Guarantee:** If no token is configured in any of the 4 sources, all deployment operations are unconditionally rejected with **`HTTP 401 DEPLOY_UNAUTHORIZED`**.
* **Accepted Request Headers:** `Authorization: Bearer <token>` or `x-spectra-deploy-key: <token>` (compared in constant time).

### 5.2 Admin Control Plane Security (`/admin/*`)
SpectraGQL protects `/admin` and `/admin/api/v1/*` with two layers:

1. **Layer 1 — IP/CIDR Allowlist (`[admin].allowed_ips`):**
   Checked on **every** `/admin` request; unauthorized IPs receive `HTTP 403 Forbidden`. Defaults to loopback and RFC 1918 private ranges (`127.0.0.1`, `::1`, `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`).
   *(Note: Client IP is extracted from `X-Forwarded-For` → `X-Real-IP` → TCP peer address; ensure your outer load balancer strips/overwrites `X-Forwarded-For` from untrusted clients.)*
2. **Layer 2 — Write-Operation Admin Token:**
   * **Precedence:** `SPECTRA_ADMIN_TOKEN` → `SPECTRA_DEPLOY_TOKEN` → `SPECTRAGQL_DEPLOY_TOKEN` → `[admin].deploy_token`.
   * **Accepted Headers:** `Authorization: Bearer <token>`, `x-spectra-admin-token`, `x-spectra-deploy-token`, or `x-spectra-deploy-key` (constant-time comparison).
   * **Fail-Open Dev Behavior:** If **no** token is configured in env or TOML, SpectraGQL logs a warning and permits write operations from allowed IPs. **Always set `SPECTRA_ADMIN_TOKEN` in production.**

| Admin Endpoint Group | Protection |
| :--- | :--- |
| `POST/PUT /admin/api/v1/config`, `POST /admin/api/v1/config/reload`, `POST /admin/api/v1/dns/rescan`, `GET/POST /admin/api/v1/auth/verify`, `POST /admin/api/v1/tokens`, `POST /admin/api/v1/tokens/{id}/revoke`, `DELETE/POST /admin/api/v1/tokens/{id}`, `POST/DELETE /admin/api/v1/schedules*` | IP/CIDR allowlist **+ Admin Write Token** |
| `GET /admin`, `GET /admin/security`, `GET /admin/api/v1/security`, `GET /admin/api/v1/config`, `GET /admin/api/v1/tokens`, `GET /admin/api/v1/traffic`, `POST /admin/api/v1/schema/refresh`, `POST /admin/api/v1/traffic/clear`, `POST /admin/api/v1/telemetry/report`, `POST /admin/api/v1/config/validate` | IP/CIDR allowlist only |

* **Zero-Trust Security Workbench:** Visit `GET /admin/security` (backed by `GET /admin/api/v1/security`) to inspect active RBAC interceptors, upstream Zero-Trust pool policies, service token counts, and whether `admin_auth_required` is active.

### 5.3 Outbound Scheduler Auth & PII Redaction
* **Outbound Scheduler (`[scheduler].auth_token`):** Sent as `Authorization: Bearer <token>` on outbound calls to an external scheduler service.
* **Compile-Time Type-State Credential Redaction:** `Sanitizer` automatically redacts keys matching `password`, `pass`, `token`, `secret`, `apikey`, `api_key`, `auth`, `authorization`, `ssn`, `credit_card`, `cvv`, `cvc`, and `pin` to `[REDACTED]` before telemetry or event-sink emission.

---

## 6. Environment Variable Quick Reference

| Environment Variable | Purpose |
| :--- | :--- |
| `SPECTRA_ADMIN_TOKEN` | Primary Admin API write-operation token (highest precedence) |
| `SPECTRA_DEPLOY_TOKEN` | Primary Fluxcell `DeployAuthInterceptor` token; also fallback for Admin API writes |
| `SPECTRAGQL_DEPLOY_TOKEN` | Legacy alias for `SPECTRA_DEPLOY_TOKEN` |
| `SPECTRA_JWT_SECRET` (or any custom var) | Referenced via `secret = "env:SPECTRA_JWT_SECRET"` on `rbac`/`auth` interceptors |
| `SPECTRA_*` / `SPECTRAGQL_*` | Generic config overrides with `_` separator (e.g., `SPECTRA_ADMIN_ENABLED`) |
