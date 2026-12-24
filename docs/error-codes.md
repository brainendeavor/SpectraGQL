<!-- GENERATED FROM diagnostics/catalog.toml — DO NOT EDIT BY HAND -->
# SpectraGQL Diagnostic & Error Code Reference

Canonical diagnostic catalog (`spectra.diagnostic-catalog/v1`) for **SpectraGQL** (`GQL-*`). Every code has an immutable permalink under `https://fullspectra.io/~/err/<CODE>`.

## Quick-Reference Index

| Code | Domain | Kind | Severity | Stage | Title |
| :--- | :--- | :--- | :--- | :--- | :--- |
| [`GQL-CFG-0001`](#gql-cfg-0001) | `cfg` | `error` | `error` | HTTP 401 (Admin API) | Admin API Token Required or Invalid |
| [`GQL-CFG-0002`](#gql-cfg-0002) | `cfg` | `error` | `error` | HTTP 401 (Admin API) | Admin API Fail-Closed on Non-Loopback Interface |
| [`GQL-CFG-0003`](#gql-cfg-0003) | `cfg` | `error` | `error` | HTTP 401 (Deploy Guard) | Deploy Token Not Configured or Invalid |
| [`GQL-CFG-0004`](#gql-cfg-0004) | `cfg` | `error` | `critical` | Startup / Reload | Gateway Config File Unreadable |
| [`GQL-CFG-0005`](#gql-cfg-0005) | `cfg` | `error` | `critical` | Startup / Reload | Invalid Gateway TOML Configuration |
| [`GQL-CFG-0006`](#gql-cfg-0006) | `cfg` | `error` | `error` | Startup / Routing | Upstream Address or DNS Resolution Error |
| [`GQL-CFG-0007`](#gql-cfg-0007) | `cfg` | `error` | `error` | Startup / Mode B Dispatch | Event Sink Configuration Error |
| [`GQL-CFG-0008`](#gql-cfg-0008) | `cfg` | `error` | `error` | Integration / Hooks | Invalid SPECTRA_ADMIN_URL Configuration |
| [`GQL-AUTH-0001`](#gql-auth-0001) | `auth` | `error` | `error` | HTTP 401 (Edge Auth) | Authentication Required or Invalid Token |
| [`GQL-AUTH-0002`](#gql-auth-0002) | `auth` | `error` | `error` | HTTP 403 (Edge RBAC) | Insufficient Role or Permission |
| [`GQL-AUTH-0003`](#gql-auth-0003) | `auth` | `error` | `error` | HTTP 403 (Zero-Trust Upstream) | Upstream Zero-Trust Access or CIDR Denied |
| [`GQL-REQ-0001`](#gql-req-0001) | `req` | `error` | `error` | HTTP 400 (Request Parse) | Invalid GraphQL Syntax or UTF-8 Payload |
| [`GQL-REQ-0002`](#gql-req-0002) | `req` | `error` | `error` | HTTP 413 (Edge Limit) | Request Payload Exceeds Size Limit |
| [`GQL-REQ-0003`](#gql-req-0003) | `req` | `error` | `warning` | HTTP 409 (Idempotency) | Mutation Idempotency Conflict |
| [`GQL-REQ-0004`](#gql-req-0004) | `req` | `error` | `error` | HTTP 403 (Route Policy) | Operation Route Disabled by Gateway Policy |
| [`GQL-REQ-0005`](#gql-req-0005) | `req` | `error` | `error` | HTTP 415/400 (Protocol Headers) | Invalid Content-Type or WebSocket Handshake Rejected |
| [`GQL-RUN-0001`](#gql-run-0001) | `run` | `error` | `critical` | HTTP 503 (Mode B Dispatch) | Mode B Event-Sink Dispatch Failed |
| [`GQL-RUN-0002`](#gql-run-0002) | `run` | `error` | `error` | HTTP 502 (Upstream Proxy) | Upstream Service Unreachable or No Route Available |
| [`GQL-RUN-0003`](#gql-run-0003) | `run` | `error` | `error` | HTTP 503/504 (WASM Interceptor) | WASM Edge Interceptor Failed, Timed Out, or Circuit Open |
| [`GQL-DEP-0001`](#gql-dep-0001) | `dep` | `error` | `warning` | HTTP 403 (Deploy Killswitch) | Remote Fluxcell Deployment Locked Down |
| [`GQL-SEC-0001`](#gql-sec-0001) | `sec` | `error` | `critical` | HTTP 500 (Response Guard) | Sensitive Response Data Leak Prevented |
| [`GQL-SEC-0002`](#gql-sec-0002) | `sec` | `error` | `error` | HTTP 403 (CEL/ABAC Policy) | Edge Policy Interceptor Rejected Request |
| [`GQL-SEC-0003`](#gql-sec-0003) | `sec` | `alert` | `error` | Edge Security Detection (V1) | Spoofed Client Identity Header Stripped |
| [`GQL-SEC-0004`](#gql-sec-0004) | `sec` | `alert` | `error` | Edge Security Detection (V2) | JWT Issuer, Audience, or App ID Mismatch |
| [`GQL-SEC-0005`](#gql-sec-0005) | `sec` | `alert` | `warning` | Edge Security Detection (V4) | Concurrent Multi-IP JWT Session Reuse Detected |
| [`GQL-SEC-0006`](#gql-sec-0006) | `sec` | `alert` | `error` | Edge Security Detection (V6) | Unauthenticated REST Write Passed Edge Pipeline |
| [`GQL-SEC-0007`](#gql-sec-0007) | `sec` | `alert` | `warning` | Edge Security Detection (V7) | Unknown JWKS Key ID (kid) Verification Failure |
| [`GQL-SEC-0008`](#gql-sec-0008) | `sec` | `alert` | `error` | Control-Plane Security Detection (V10) | Unauthorized Admin API or CIDR Denial Detected |
| [`GQL-SEC-0009`](#gql-sec-0009) | `sec` | `alert` | `warning` | Subscription Security Detection (V11) | Unauthenticated WebSocket Subscription Attempt |
| [`GQL-SEC-0010`](#gql-sec-0010) | `sec` | `alert` | `warning` | Mode B Security Detection (V11) | Unauthenticated Mode B Async Mutation Dispatched |
| [`GQL-ALT-0001`](#gql-alt-0001) | `alt` | `alert` | `critical` | Event Sink Alert (Consumer Lag) | Broker Consumer Group Stalled (High Pending Lag) |
| [`GQL-ALT-0002`](#gql-alt-0002) | `alt` | `alert` | `warning` | Event Sink Alert (Redeliveries) | Broker Consumer Redelivery Storm Detected |
| [`GQL-ALT-0003`](#gql-alt-0003) | `alt` | `alert` | `warning` | Worker Registry Alert (Heartbeat) | Registered Worker Heartbeat Offline |
| [`GQL-ALT-0004`](#gql-alt-0004) | `alt` | `alert` | `warning` | DNS Refresh Alert | Configured Upstream DNS Unresolved |

---

<a id="gql-cfg-0001"></a>

### `GQL-CFG-0001` — Admin API Token Required or Invalid

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** HTTP 401 (Admin API)
- **Permalink:** https://fullspectra.io/~/err/GQL-CFG-0001

**Nature:** SpectraGQL rejected a request to /admin/api/v1/* because SPECTRA_ADMIN_TOKEN is active and the caller's Bearer token was missing or did not match.

**Common Causes:**
- SpectraConsole does not have SPECTRA_ADMIN_TOKEN configured (SC-CFG-0001).
- SPECTRA_ADMIN_TOKEN differs between SpectraGQL and SpectraConsole (SC-CFG-0002).
- Direct HTTP call omitted Authorization: Bearer <SPECTRA_ADMIN_TOKEN>.

**Remediation:**
- Configure the exact same SPECTRA_ADMIN_TOKEN value on both SpectraGQL and SpectraConsole.
- For curl/scripts, pass -H "Authorization: Bearer $SPECTRA_ADMIN_TOKEN".

**Verification:** GET /admin/api/v1/auth/verify with the token returns HTTP 200 { "authenticated": true }.

**Related:** [`SC-CFG-0001`](https://fullspectra.io/~/err/SC-CFG-0001), [`SC-CFG-0002`](https://fullspectra.io/~/err/SC-CFG-0002), [`GQL-CFG-0002`](https://fullspectra.io/~/err/GQL-CFG-0002)

---

<a id="gql-cfg-0002"></a>

### `GQL-CFG-0002` — Admin API Fail-Closed on Non-Loopback Interface

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** HTTP 401 (Admin API)
- **Permalink:** https://fullspectra.io/~/err/GQL-CFG-0002

**Nature:** SpectraGQL rejected an unauthenticated admin request arriving over a non-loopback interface because SPECTRA_ADMIN_TOKEN is unset.

**Common Causes:**
- Running SpectraGQL in Docker, Kubernetes, or Railway bound to 0.0.0.0:8000 without setting SPECTRA_ADMIN_TOKEN.

**Remediation:**
- Set a strong random SPECTRA_ADMIN_TOKEN in SpectraGQL's environment.
- Set the identical SPECTRA_ADMIN_TOKEN in SpectraConsole's environment.

**Verification:** Verify /admin/api/v1/status reports auth_required: true and SpectraConsole loads Live Traffic.

**Related:** [`GQL-CFG-0001`](https://fullspectra.io/~/err/GQL-CFG-0001), [`SC-CFG-0001`](https://fullspectra.io/~/err/SC-CFG-0001)

---

<a id="gql-cfg-0003"></a>

### `GQL-CFG-0003` — Deploy Token Not Configured or Invalid

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** HTTP 401 (Deploy Guard)
- **Permalink:** https://fullspectra.io/~/err/GQL-CFG-0003

**Nature:** A remote Fluxcell deployment operation (deployFluxcell, activateFluxcell, removeFluxcell) was rejected with DEPLOY_UNAUTHORIZED.

**Common Causes:**
- No deploy token is configured in SPECTRA_DEPLOY_TOKEN, [interceptors.deploy_guard].token, or [admin].deploy_token (fail-closed default).
- Caller presented an expired or mismatched deploy token.

**Remediation:**
- Set SPECTRA_DEPLOY_TOKEN (highest precedence) in SpectraGQL's environment.
- Pass the matching token from your CI/CD deployment pipeline.

**Verification:** Re-run the staged deployment operation and verify it enters Staged state.

---

<a id="gql-cfg-0004"></a>

### `GQL-CFG-0004` — Gateway Config File Unreadable

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Startup / Reload
- **Permalink:** https://fullspectra.io/~/err/GQL-CFG-0004

**Nature:** SpectraGQL could not read spectra.toml from disk.

**Common Causes:**
- Missing volume mount, wrong SPECTRA_CONFIG path, or insufficient file permissions.

**Remediation:**
- Mount spectra.toml at the configured path with readable permissions (0644).

**Verification:** Restart SpectraGQL and inspect /admin/api/v1/config.

**Related:** [`GQL-CFG-0005`](https://fullspectra.io/~/err/GQL-CFG-0005)

---

<a id="gql-cfg-0005"></a>

### `GQL-CFG-0005` — Invalid Gateway TOML Configuration

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `HTTP 400` | **Stage:** Startup / Reload
- **Permalink:** https://fullspectra.io/~/err/GQL-CFG-0005

**Nature:** spectra.toml failed TOML syntax parsing or route/upstream schema validation.

**Common Causes:**
- Malformed TOML, duplicate route names, or invalid mode/interceptor identifiers.

**Remediation:**
- Validate via POST /admin/api/v1/config/validate before hot-reloading.

**Verification:** POST /admin/api/v1/config/reload returns HTTP 200 with incremented config version.

**Related:** [`GQL-CFG-0004`](https://fullspectra.io/~/err/GQL-CFG-0004)

---

<a id="gql-cfg-0006"></a>

### `GQL-CFG-0006` — Upstream Address or DNS Resolution Error

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `true` | **HTTP Status:** `HTTP 502` | **Stage:** Startup / Routing
- **Permalink:** https://fullspectra.io/~/err/GQL-CFG-0006

**Nature:** An upstream host:port configured in spectra.toml could not be parsed or resolved via DNS.

**Common Causes:**
- Typo in internal DNS name (e.g. *.railway.internal) or missing port.
- Upstream service restarted with a new internal IP before DNS cache refreshed.

**Remediation:**
- Fix the upstream address in spectra.toml.
- Trigger POST /admin/api/v1/dns/rescan (or click Rescan DNS in SpectraConsole's Routes & Upstreams view).

**Verification:** Confirm the upstream shows healthy in Routes & Upstreams -> Upstreams & DNS.

---

<a id="gql-cfg-0007"></a>

### `GQL-CFG-0007` — Event Sink Configuration Error

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `true` | **HTTP Status:** `HTTP 503` | **Stage:** Startup / Mode B Dispatch
- **Permalink:** https://fullspectra.io/~/err/GQL-CFG-0007

**Nature:** SpectraGQL could not initialize or publish to the configured Mode B event sink (NATS, Kafka, Redis, Iggy, or SierraDB).

**Common Causes:**
- Wrong broker URL/port, missing auth credentials, or unreachable broker host.

**Remediation:**
- Verify event sink URL/credentials in environment variables and confirm broker connectivity.

**Verification:** Inspect Routes & Upstreams -> Event Sink and confirm healthy status.

---

<a id="gql-cfg-0008"></a>

### `GQL-CFG-0008` — Invalid SPECTRA_ADMIN_URL Configuration

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 400` | **Stage:** Integration / Hooks
- **Permalink:** https://fullspectra.io/~/err/GQL-CFG-0008

**Nature:** A downstream service or deployment hook configured SPECTRA_ADMIN_URL with a /admin suffix or omitted scheme/port.

**Common Causes:**
- Setting SPECTRA_ADMIN_URL=http://spectragql.railway.internal:8000/admin (causes /admin/admin/api/...).
- Omitting http:// or :8000 (e.g. bare Railway private domain).

**Remediation:**
- Set SPECTRA_ADMIN_URL to the base origin and port only: http://${{SpectraGQL.RAILWAY_PRIVATE_DOMAIN}}:8000.

**Verification:** Confirm telemetry reports and DNS rescan hooks return HTTP 200.

---

<a id="gql-auth-0001"></a>

### `GQL-AUTH-0001` — Authentication Required or Invalid Token

- **Domain:** `auth` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** HTTP 401 (Edge Auth)
- **Permalink:** https://fullspectra.io/~/err/GQL-AUTH-0001

**Nature:** The request did not present a valid JWT or service token required by the route or upstream zero-trust policy.

**Common Causes:**
- Missing Authorization header on a protected operation or upstream.
- Expired, malformed, or untrusted JWT signature.
- Revoked or expired SpectraGQL service token.

**Remediation:**
- Obtain a fresh token from your identity provider or mint a service token via SpectraConsole -> Service Tokens.
- Verify JWT issuer/audience/JWKS configuration in spectra.toml.

**Verification:** Retry the request with a valid Bearer token and confirm HTTP 200.

**Related:** [`GQL-AUTH-0002`](https://fullspectra.io/~/err/GQL-AUTH-0002), [`GQL-AUTH-0003`](https://fullspectra.io/~/err/GQL-AUTH-0003)

---

<a id="gql-auth-0002"></a>

### `GQL-AUTH-0002` — Insufficient Role or Permission

- **Domain:** `auth` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 403` | **Stage:** HTTP 403 (Edge RBAC)
- **Permalink:** https://fullspectra.io/~/err/GQL-AUTH-0002

**Nature:** The authenticated caller's roles or scopes do not authorize this operation or upstream.

**Common Causes:**
- Caller JWT lacks the required role in the RBAC policy.
- Service token is scoped to a different app, upstream, or operation.

**Remediation:**
- Inspect the operation's RBAC/upstream role requirements in spectra.toml.
- Issue a token with the required role or update the service token scope.

**Verification:** Retry with an authorized principal and confirm the operation succeeds.

**Related:** [`GQL-AUTH-0001`](https://fullspectra.io/~/err/GQL-AUTH-0001), [`GQL-AUTH-0003`](https://fullspectra.io/~/err/GQL-AUTH-0003)

---

<a id="gql-auth-0003"></a>

### `GQL-AUTH-0003` — Upstream Zero-Trust Access or CIDR Denied

- **Domain:** `auth` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 403` | **Stage:** HTTP 403 (Zero-Trust Upstream)
- **Permalink:** https://fullspectra.io/~/err/GQL-AUTH-0003

**Nature:** SpectraGQL blocked access to the target upstream because the client IP or access policy did not satisfy the upstream's zero-trust rules.

**Common Causes:**
- Client source IP is outside the upstream's configured allowed_cidrs.
- Upstream access policy denies external or unauthenticated traffic.

**Remediation:**
- Add the caller's CIDR block to [upstreams.<name>].allowed_cidrs in spectra.toml if traffic is legitimately authorized.
- Route internal service traffic over the private network.

**Verification:** Retry from an allowed CIDR and confirm the upstream responds.

**Related:** [`GQL-AUTH-0001`](https://fullspectra.io/~/err/GQL-AUTH-0001), [`GQL-AUTH-0002`](https://fullspectra.io/~/err/GQL-AUTH-0002)

---

<a id="gql-req-0001"></a>

### `GQL-REQ-0001` — Invalid GraphQL Syntax or UTF-8 Payload

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 400` | **Stage:** HTTP 400 (Request Parse)
- **Permalink:** https://fullspectra.io/~/err/GQL-REQ-0001

**Nature:** The incoming request body could not be decoded as valid UTF-8 or failed GraphQL document parsing.

**Common Causes:**
- Syntax error in the GraphQL document (missing braces, invalid tokens).
- Malformed JSON envelope or non-UTF-8 bytes in request body.

**Remediation:**
- Validate the GraphQL query syntax locally before sending.
- Ensure Content-Type: application/json and UTF-8 encoding.

**Verification:** Re-send the corrected query and confirm HTTP 200.

**Related:** [`GQL-REQ-0002`](https://fullspectra.io/~/err/GQL-REQ-0002), [`GQL-REQ-0005`](https://fullspectra.io/~/err/GQL-REQ-0005)

---

<a id="gql-req-0002"></a>

### `GQL-REQ-0002` — Request Payload Exceeds Size Limit

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 413` | **Stage:** HTTP 413 (Edge Limit)
- **Permalink:** https://fullspectra.io/~/err/GQL-REQ-0002

**Nature:** The incoming HTTP request body exceeded SpectraGQL's maximum allowed payload size (10 MB).

**Common Causes:**
- Large inline base64 blobs or oversized batch mutation arrays sent through the gateway.

**Remediation:**
- Upload binary assets directly to object storage (S3/R2) using presigned URLs instead of inline GraphQL variables.
- Paginate or chunk bulk mutation inputs.

**Verification:** Send a payload under 10 MB and confirm the gateway accepts it.

**Related:** [`GQL-REQ-0001`](https://fullspectra.io/~/err/GQL-REQ-0001)

---

<a id="gql-req-0003"></a>

### `GQL-REQ-0003` — Mutation Idempotency Conflict

- **Domain:** `req` | **Kind:** `error` | **Severity:** `warning` | **Retryable:** `true` | **HTTP Status:** `HTTP 409` | **Stage:** HTTP 409 (Idempotency)
- **Permalink:** https://fullspectra.io/~/err/GQL-REQ-0003

**Nature:** A mutation with the same idempotency key is already in flight or collided with an active command.

**Common Causes:**
- Concurrent client retry using the same Idempotency-Key while the first mutation is still executing.

**Remediation:**
- Back off and poll the original commandId/trace_id before retrying.
- Use a unique Idempotency-Key per logical user action.

**Verification:** Confirm the original command completed in SpectraConsole -> Causal Traces.

**Related:** [`GQL-RUN-0001`](https://fullspectra.io/~/err/GQL-RUN-0001)

---

<a id="gql-req-0004"></a>

### `GQL-REQ-0004` — Operation Route Disabled by Gateway Policy

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 403` | **Stage:** HTTP 403 (Route Policy)
- **Permalink:** https://fullspectra.io/~/err/GQL-REQ-0004

**Nature:** The matched GraphQL operation or route is explicitly disabled (enabled = false) in spectra.toml.

**Common Causes:**
- Deployment or administrative routes default to enabled = false.
- An operator disabled the route during maintenance or incident response.

**Remediation:**
- Set enabled = true on the target [[routes]] entry in spectra.toml and hot-reload via POST /admin/api/v1/config/reload.

**Verification:** Verify the route shows enabled in SpectraConsole -> Routes & Upstreams.

**Related:** [`GQL-DEP-0001`](https://fullspectra.io/~/err/GQL-DEP-0001)

---

<a id="gql-req-0005"></a>

### `GQL-REQ-0005` — Invalid Content-Type or WebSocket Handshake Rejected

- **Domain:** `req` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 415` | **Stage:** HTTP 415/400 (Protocol Headers)
- **Permalink:** https://fullspectra.io/~/err/GQL-REQ-0005

**Nature:** The request did not supply an accepted Content-Type header or failed WebSocket subscription upgrade validation.

**Common Causes:**
- Missing or unsupported Content-Type header on a GraphQL POST request.
- Disallowed Origin header or missing Sec-WebSocket-Key on a WebSocket upgrade.

**Remediation:**
- Set Content-Type: application/json on GraphQL requests.
- Configure allowed WebSocket origins in spectra.toml if connecting from a browser.

**Verification:** Retry with valid protocol headers and confirm HTTP 200 or 101 Switching Protocols.

**Related:** [`GQL-REQ-0001`](https://fullspectra.io/~/err/GQL-REQ-0001)

---

<a id="gql-run-0001"></a>

### `GQL-RUN-0001` — Mode B Event-Sink Dispatch Failed

- **Domain:** `run` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `true` | **HTTP Status:** `HTTP 503` | **Stage:** HTTP 503 (Mode B Dispatch)
- **Permalink:** https://fullspectra.io/~/err/GQL-RUN-0001

**Nature:** SpectraGQL accepted the Mode B mutation at the edge but failed to publish the command envelope to the configured event sink (NATS, Kafka, Redis, Iggy, or SierraDB).

**Common Causes:**
- Event broker (NATS JetStream, Kafka, Redis Streams) is unreachable, restarting, or rejecting writes.
- Stream/topic quota exceeded or authentication credentials expired.

**Remediation:**
- Inspect GET /admin/api/v1/eventsink for broker connection and stream status.
- Verify broker health and retry the mutation safely using the same Idempotency-Key.

**Verification:** Confirm GET /admin/api/v1/eventsink reports status='online' and a test mutation returns ACCEPTED.

**Related:** [`GQL-CFG-0007`](https://fullspectra.io/~/err/GQL-CFG-0007), [`GQL-REQ-0003`](https://fullspectra.io/~/err/GQL-REQ-0003)

---

<a id="gql-run-0002"></a>

### `GQL-RUN-0002` — Upstream Service Unreachable or No Route Available

- **Domain:** `run` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `true` | **HTTP Status:** `HTTP 502` | **Stage:** HTTP 502 (Upstream Proxy)
- **Permalink:** https://fullspectra.io/~/err/GQL-RUN-0002

**Nature:** SpectraGQL could not route or connect to the configured upstream service for this request.

**Common Causes:**
- Upstream container crashed, is still booting, or has no healthy resolved IP addresses.
- No upstream configured for the requested app or route.

**Remediation:**
- Check upstream health in SpectraConsole -> Routes & Upstreams -> Upstreams & DNS.
- Trigger POST /admin/api/v1/dns/rescan after upstream deploys.

**Verification:** Confirm the upstream resolves cleanly in /admin/api/v1/dns and proxies HTTP 200.

**Related:** [`GQL-CFG-0006`](https://fullspectra.io/~/err/GQL-CFG-0006)

---

<a id="gql-run-0003"></a>

### `GQL-RUN-0003` — WASM Edge Interceptor Failed, Timed Out, or Circuit Open

- **Domain:** `run` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `true` | **HTTP Status:** `HTTP 503` | **Stage:** HTTP 503/504 (WASM Interceptor)
- **Permalink:** https://fullspectra.io/~/err/GQL-RUN-0003

**Nature:** A configured WebAssembly edge interceptor plugin trapped, timed out, was missing, or had its circuit breaker tripped open.

**Common Causes:**
- WASM interceptor exceeded its execution deadline or trapped at runtime.
- Repeated failures tripped the WASM interceptor circuit breaker open.
- Configured WASM plugin file is missing.

**Remediation:**
- Inspect the causal trace and SpectraGQL logs for the plugin name and trap reason.
- Fix or roll back the WASM interceptor binary and reload configuration.

**Verification:** Confirm the WASM interceptor executes cleanly and circuit state returns to closed.

**Related:** [`GQL-SEC-0002`](https://fullspectra.io/~/err/GQL-SEC-0002)

---

<a id="gql-dep-0001"></a>

### `GQL-DEP-0001` — Remote Fluxcell Deployment Locked Down

- **Domain:** `dep` | **Kind:** `error` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `HTTP 403` | **Stage:** HTTP 403 (Deploy Killswitch)
- **Permalink:** https://fullspectra.io/~/err/GQL-DEP-0001

**Nature:** A deployment mutation (deployFluxcell, activateFluxcell, removeFluxcell) was blocked because the gateway's emergency deployment lockdown killswitch is active.

**Common Causes:**
- An administrator triggered POST /admin/api/v1/security/lockdown or disabled external_deploy_enabled/dev_upload_enabled.

**Remediation:**
- Verify whether an active security lockdown is intentional before re-enabling deployments.
- Re-enable deployment killswitches via configuration reload or restart once cleared.

**Verification:** Confirm GET /admin/api/v1/security reports deployment killswitches enabled.

**Related:** [`GQL-CFG-0003`](https://fullspectra.io/~/err/GQL-CFG-0003), [`GQL-REQ-0004`](https://fullspectra.io/~/err/GQL-REQ-0004)

---

<a id="gql-sec-0001"></a>

### `GQL-SEC-0001` — Sensitive Response Data Leak Prevented

- **Domain:** `sec` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `HTTP 500` | **Stage:** HTTP 500 (Response Guard)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0001

**Nature:** SpectraGQL's response interceptor blocked an upstream payload because it matched a sensitive data leak prevention rule.

**Common Causes:**
- An upstream GraphQL/REST resolver accidentally serialized credentials, API keys, or restricted PII fields.

**Remediation:**
- Audit the upstream query/resolver identified by the trace_id and strip sensitive fields from the response schema.

**Verification:** Re-run the query after fixing the upstream resolver and confirm it passes without triggering DATA_LEAK_PREVENTED.

**Related:** [`GQL-SEC-0002`](https://fullspectra.io/~/err/GQL-SEC-0002)

---

<a id="gql-sec-0002"></a>

### `GQL-SEC-0002` — Edge Policy Interceptor Rejected Request

- **Domain:** `sec` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 403` | **Stage:** HTTP 403 (CEL/ABAC Policy)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0002

**Nature:** A configured CEL/ABAC edge policy rule evaluated to false or failed evaluation and rejected the request.

**Common Causes:**
- Request arguments, headers, or JWT claims violated a configured CEL/ABAC policy expression.

**Remediation:**
- Check the rejection reason and trace_id in SpectraConsole -> Live Traffic.
- Adjust the request or update the CEL rule in spectra.toml if policy intent changed.

**Verification:** Confirm compliant requests pass the CEL interceptor with HTTP 200.

**Related:** [`GQL-AUTH-0001`](https://fullspectra.io/~/err/GQL-AUTH-0001), [`GQL-AUTH-0002`](https://fullspectra.io/~/err/GQL-AUTH-0002)

---

<a id="gql-sec-0003"></a>

### `GQL-SEC-0003` — Spoofed Client Identity Header Stripped

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Edge Security Detection (V1)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0003

**Nature:** An incoming client request arrived already containing x-user-id, x-tenant-id, or x-user-roles headers. SpectraGQL stripped them prior to authentication.

**Common Causes:**
- A malicious client attempted to spoof downstream identity headers at the gateway edge.
- A misconfigured reverse proxy forwarded internal identity headers from an untrusted hop.

**Remediation:**
- Inspect recent alerts in GET /admin/api/v1/security/detections to identify the source URI and pattern.
- Enable [upstreams.<name>.access] attestation = true with SPECTRA_ATTESTATION_SECRET for defense-in-depth.

**Verification:** Confirm spoofed_identity_headers stops incrementing and no upstream accepts unattested direct traffic.

**Related:** [`GQL-AUTH-0001`](https://fullspectra.io/~/err/GQL-AUTH-0001), [`GQL-SEC-0002`](https://fullspectra.io/~/err/GQL-SEC-0002)

---

<a id="gql-sec-0004"></a>

### `GQL-SEC-0004` — JWT Issuer, Audience, or App ID Mismatch

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** Edge Security Detection (V2)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0004

**Nature:** A cryptographically valid JWT failed native issuer (iss), audience (aud), or app_id enforcement in RbacRequestInterceptor.

**Common Causes:**
- A token minted for one application or environment was replayed against another app sharing a JWKS endpoint.
- Issuer or audience configuration in spectra.toml does not match the Identity Provider.

**Remediation:**
- Use per-app JWKS URLs (/authn/apps/<app>/.well-known/jwks.json) alongside issuer, audience, and enforce_app_id = true.

**Verification:** Authenticate with a token issued for the target app and confirm HTTP 200 without GQL-SEC-0004 alerts.

**Related:** [`GQL-AUTH-0001`](https://fullspectra.io/~/err/GQL-AUTH-0001), [`GQL-SEC-0007`](https://fullspectra.io/~/err/GQL-SEC-0007)

---

<a id="gql-sec-0005"></a>

### `GQL-SEC-0005` — Concurrent Multi-IP JWT Session Reuse Detected

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Edge Security Detection (V4)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0005

**Nature:** The same JWT session identifier (sid) was observed across multiple distinct client IP addresses within the L1 tracker window.

**Common Causes:**
- A stolen Bearer access token is being replayed from another network.
- A legitimate mobile client switched networks (Wi-Fi to cellular) mid-session.

**Remediation:**
- Correlate the sid_prefix with SpectraFlux session logs and revoke sessions if suspicious.
- Keep access_ttl_secs short (5-15 minutes).

**Verification:** Confirm unauthorized IPs cease accessing the gateway after token expiry or session revocation.

**Related:** [`GQL-AUTH-0001`](https://fullspectra.io/~/err/GQL-AUTH-0001)

---

<a id="gql-sec-0006"></a>

### `GQL-SEC-0006` — Unauthenticated REST Write Passed Edge Pipeline

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Edge Security Detection (V6)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0006

**Nature:** A non-/authn REST write request (POST, PUT, PATCH, or DELETE) passed through SpectraGQL without verified authentication claims under permissive queries_default.

**Common Causes:**
- Global [gql].interceptors ran on a REST route with queries_default = 'pass_all' and no upstream Zero-Trust policy.

**Remediation:**
- Add [upstreams.<name>.access] require_auth = true on non-public REST upstreams.

**Verification:** Send an unauthenticated POST to the protected REST path and confirm HTTP 401.

**Related:** [`GQL-AUTH-0002`](https://fullspectra.io/~/err/GQL-AUTH-0002), [`GQL-AUTH-0003`](https://fullspectra.io/~/err/GQL-AUTH-0003)

---

<a id="gql-sec-0007"></a>

### `GQL-SEC-0007` — Unknown JWKS Key ID (kid) Verification Failure

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `true` | **HTTP Status:** `HTTP 401` | **Stage:** Edge Security Detection (V7)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0007

**Nature:** A Bearer JWT referenced a key ID (kid) not present in SpectraGQL's cached JWKS set, triggering a rate-limited on-demand refresh.

**Common Causes:**
- The Identity Provider rotated signing keys and SpectraGQL had not yet polled the new JWKS.
- An attacker presented a forged JWT with an arbitrary kid.

**Remediation:**
- Verify active signing keys on the IdP / SpectraFlux and click Flush JWKS Cache in SpectraConsole Security Hub.

**Verification:** Confirm active_kids in GET /admin/api/v1/security/detections matches the IdP's current JWKS.

**Related:** [`GQL-AUTH-0001`](https://fullspectra.io/~/err/GQL-AUTH-0001), [`GQL-SEC-0004`](https://fullspectra.io/~/err/GQL-SEC-0004)

---

<a id="gql-sec-0008"></a>

### `GQL-SEC-0008` — Unauthorized Admin API or CIDR Denial Detected

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** Control-Plane Security Detection (V10)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0008

**Nature:** SpectraGQL rejected an administrative API request due to an invalid/missing SPECTRA_ADMIN_TOKEN (401) or disallowed client IP CIDR (403).

**Common Causes:**
- SpectraConsole or CI/CD sent a stale or missing SPECTRA_ADMIN_TOKEN.
- An unauthorized host probed the /admin control plane.

**Remediation:**
- Confirm SPECTRA_ADMIN_TOKEN matches between SpectraGQL and SpectraConsole.
- Ensure /admin is never exposed on public ingress and inspect client_ip in GET /admin/api/v1/security/detections.

**Verification:** Confirm admin_auth_failures and admin_cidr_denials stop incrementing.

**Related:** [`GQL-CFG-0001`](https://fullspectra.io/~/err/GQL-CFG-0001), [`GQL-CFG-0002`](https://fullspectra.io/~/err/GQL-CFG-0002)

---

<a id="gql-sec-0009"></a>

### `GQL-SEC-0009` — Unauthenticated WebSocket Subscription Attempt

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** Subscription Security Detection (V11)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0009

**Nature:** A client initiated a GraphQL WebSocket subscription upgrade without an Authorization: Bearer header.

**Common Causes:**
- A client opened a subscription socket without attaching a Bearer token.
- An unauthorized scanner probed the WebSocket endpoint.

**Remediation:**
- Set [subscriptions] require_auth = true in spectra.toml for authenticated realtime streams.

**Verification:** Confirm unauthenticated WebSocket upgrades return HTTP 401 when require_auth = true.

**Related:** [`GQL-AUTH-0001`](https://fullspectra.io/~/err/GQL-AUTH-0001)

---

<a id="gql-sec-0010"></a>

### `GQL-SEC-0010` — Unauthenticated Mode B Async Mutation Dispatched

- **Domain:** `sec` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `false` | **HTTP Status:** `N/A` | **Stage:** Mode B Security Detection (V11)
- **Permalink:** https://fullspectra.io/~/err/GQL-SEC-0010

**Nature:** An asynchronous Mode B mutation was dispatched to the event broker without verified edge AuthClaims.

**Common Causes:**
- mutations_default is set to audit_only or pass_all, or the mutation is listed in unauthenticated_ops.

**Remediation:**
- Enforce mutations_default = 'deny_unlisted' and consume ce-spectrauserid / x-user-id in downstream workers.

**Verification:** Confirm Mode B CloudEvents include ce-spectrauserid and mode_b_unauthenticated_mutations remains 0.

**Related:** [`GQL-AUTH-0002`](https://fullspectra.io/~/err/GQL-AUTH-0002), [`GQL-SEC-0006`](https://fullspectra.io/~/err/GQL-SEC-0006)

---

<a id="gql-alt-0001"></a>

### `GQL-ALT-0001` — Broker Consumer Group Stalled (High Pending Lag)

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `critical` | **Retryable:** `true` | **HTTP Status:** `N/A` | **Stage:** Event Sink Alert (Consumer Lag)
- **Permalink:** https://fullspectra.io/~/err/GQL-ALT-0001

**Nature:** An event-sink consumer group has accumulated more than 1,000 pending unacknowledged messages.

**Common Causes:**
- Downstream consumer workers crashed, scaled to zero, or are blocked on slow database writes.

**Remediation:**
- Inspect GET /admin/api/v1/eventsink and GET /admin/api/v1/workers in SpectraConsole.
- Scale consumer workers or fix the failing Fluxcell/database bottleneck.

**Verification:** Confirm consumer status transitions from 'stalled' to 'healthy' in /admin/api/v1/eventsink.

**Related:** [`GQL-ALT-0002`](https://fullspectra.io/~/err/GQL-ALT-0002), [`GQL-ALT-0003`](https://fullspectra.io/~/err/GQL-ALT-0003)

---

<a id="gql-alt-0002"></a>

### `GQL-ALT-0002` — Broker Consumer Redelivery Storm Detected

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `true` | **HTTP Status:** `N/A` | **Stage:** Event Sink Alert (Redeliveries)
- **Permalink:** https://fullspectra.io/~/err/GQL-ALT-0002

**Nature:** A consumer group is experiencing repeated message redeliveries (num_redelivered > 0), indicating downstream processing failures or ACK timeouts.

**Common Causes:**
- Fluxcell execution traps, timeouts, or downstream database errors causing NACK/retry loops.

**Remediation:**
- Open SpectraFlux -> Traces in SpectraConsole to inspect failing commandIds.
- Fix the failing handler or allow poison messages to route to DLQ.

**Verification:** Confirm num_redelivered stops increasing and consumer status returns to 'healthy'.

**Related:** [`GQL-ALT-0001`](https://fullspectra.io/~/err/GQL-ALT-0001), [`FLUX-RUN-0005`](https://fullspectra.io/~/err/FLUX-RUN-0005)

---

<a id="gql-alt-0003"></a>

### `GQL-ALT-0003` — Registered Worker Heartbeat Offline

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `true` | **HTTP Status:** `N/A` | **Stage:** Worker Registry Alert (Heartbeat)
- **Permalink:** https://fullspectra.io/~/err/GQL-ALT-0003

**Nature:** A registered telemetry worker missed its 15-second heartbeat liveness window and was marked offline.

**Common Causes:**
- Worker process exited, OOM-killed, or cannot reach SpectraGQL's admin endpoint.

**Remediation:**
- Inspect container logs for the affected worker and verify SPECTRA_ADMIN_URL / SPECTRA_ADMIN_TOKEN.

**Verification:** Confirm the worker returns to 'online' in GET /admin/api/v1/workers.

**Related:** [`GQL-CFG-0008`](https://fullspectra.io/~/err/GQL-CFG-0008), [`GQL-ALT-0001`](https://fullspectra.io/~/err/GQL-ALT-0001)

---

<a id="gql-alt-0004"></a>

### `GQL-ALT-0004` — Configured Upstream DNS Unresolved

- **Domain:** `alt` | **Kind:** `alert` | **Severity:** `warning` | **Retryable:** `true` | **HTTP Status:** `N/A` | **Stage:** DNS Refresh Alert
- **Permalink:** https://fullspectra.io/~/err/GQL-ALT-0004

**Nature:** One or more upstream hostnames configured in spectra.toml failed DNS resolution or returned zero IP addresses.

**Common Causes:**
- Upstream container is stopped or internal DNS hostname is misspelled.

**Remediation:**
- Check GET /admin/api/v1/dns for the failing upstream hostname.
- Trigger POST /admin/api/v1/dns/rescan once the upstream service is running.

**Verification:** Confirm resolved=true for all upstreams in GET /admin/api/v1/dns.

**Related:** [`GQL-CFG-0006`](https://fullspectra.io/~/err/GQL-CFG-0006), [`GQL-RUN-0002`](https://fullspectra.io/~/err/GQL-RUN-0002)

