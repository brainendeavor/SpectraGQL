<!-- GENERATED FROM diagnostics/catalog.toml — DO NOT EDIT BY HAND -->
# SpectraGQL Diagnostic & Error Code Reference

Canonical diagnostic catalog (`spectra.diagnostic-catalog/v1`) for **SpectraGQL** (`GQL-*`). Every code has an immutable permalink under `https://fullspectra.io/x/err/<CODE>`.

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

---

<a id="gql-cfg-0001"></a>

### `GQL-CFG-0001` — Admin API Token Required or Invalid

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** HTTP 401 (Admin API)
- **Permalink:** https://fullspectra.io/x/err/GQL-CFG-0001

**Nature:** SpectraGQL rejected a request to /admin/api/v1/* because SPECTRA_ADMIN_TOKEN is active and the caller's Bearer token was missing or did not match.

**Common Causes:**
- SpectraConsole does not have SPECTRA_ADMIN_TOKEN configured (SC-CFG-0001).
- SPECTRA_ADMIN_TOKEN differs between SpectraGQL and SpectraConsole (SC-CFG-0002).
- Direct HTTP call omitted Authorization: Bearer <SPECTRA_ADMIN_TOKEN>.

**Remediation:**
- Configure the exact same SPECTRA_ADMIN_TOKEN value on both SpectraGQL and SpectraConsole.
- For curl/scripts, pass -H "Authorization: Bearer $SPECTRA_ADMIN_TOKEN".

**Verification:** GET /admin/api/v1/auth/verify with the token returns HTTP 200 { "authenticated": true }.

**Related:** [`SC-CFG-0001`](https://fullspectra.io/x/err/SC-CFG-0001), [`SC-CFG-0002`](https://fullspectra.io/x/err/SC-CFG-0002), [`GQL-CFG-0002`](https://fullspectra.io/x/err/GQL-CFG-0002)

---

<a id="gql-cfg-0002"></a>

### `GQL-CFG-0002` — Admin API Fail-Closed on Non-Loopback Interface

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** HTTP 401 (Admin API)
- **Permalink:** https://fullspectra.io/x/err/GQL-CFG-0002

**Nature:** SpectraGQL rejected an unauthenticated admin request arriving over a non-loopback interface because SPECTRA_ADMIN_TOKEN is unset.

**Common Causes:**
- Running SpectraGQL in Docker, Kubernetes, or Railway bound to 0.0.0.0:8000 without setting SPECTRA_ADMIN_TOKEN.

**Remediation:**
- Set a strong random SPECTRA_ADMIN_TOKEN in SpectraGQL's environment.
- Set the identical SPECTRA_ADMIN_TOKEN in SpectraConsole's environment.

**Verification:** Verify /admin/api/v1/status reports auth_required: true and SpectraConsole loads Live Traffic.

**Related:** [`GQL-CFG-0001`](https://fullspectra.io/x/err/GQL-CFG-0001), [`SC-CFG-0001`](https://fullspectra.io/x/err/SC-CFG-0001)

---

<a id="gql-cfg-0003"></a>

### `GQL-CFG-0003` — Deploy Token Not Configured or Invalid

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `false` | **HTTP Status:** `HTTP 401` | **Stage:** HTTP 401 (Deploy Guard)
- **Permalink:** https://fullspectra.io/x/err/GQL-CFG-0003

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
- **Permalink:** https://fullspectra.io/x/err/GQL-CFG-0004

**Nature:** SpectraGQL could not read spectra.toml from disk.

**Common Causes:**
- Missing volume mount, wrong SPECTRA_CONFIG path, or insufficient file permissions.

**Remediation:**
- Mount spectra.toml at the configured path with readable permissions (0644).

**Verification:** Restart SpectraGQL and inspect /admin/api/v1/config.

**Related:** [`GQL-CFG-0005`](https://fullspectra.io/x/err/GQL-CFG-0005)

---

<a id="gql-cfg-0005"></a>

### `GQL-CFG-0005` — Invalid Gateway TOML Configuration

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `critical` | **Retryable:** `false` | **HTTP Status:** `HTTP 400` | **Stage:** Startup / Reload
- **Permalink:** https://fullspectra.io/x/err/GQL-CFG-0005

**Nature:** spectra.toml failed TOML syntax parsing or route/upstream schema validation.

**Common Causes:**
- Malformed TOML, duplicate route names, or invalid mode/interceptor identifiers.

**Remediation:**
- Validate via POST /admin/api/v1/config/validate before hot-reloading.

**Verification:** POST /admin/api/v1/config/reload returns HTTP 200 with incremented config version.

**Related:** [`GQL-CFG-0004`](https://fullspectra.io/x/err/GQL-CFG-0004)

---

<a id="gql-cfg-0006"></a>

### `GQL-CFG-0006` — Upstream Address or DNS Resolution Error

- **Domain:** `cfg` | **Kind:** `error` | **Severity:** `error` | **Retryable:** `true` | **HTTP Status:** `HTTP 502` | **Stage:** Startup / Routing
- **Permalink:** https://fullspectra.io/x/err/GQL-CFG-0006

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
- **Permalink:** https://fullspectra.io/x/err/GQL-CFG-0007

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
- **Permalink:** https://fullspectra.io/x/err/GQL-CFG-0008

**Nature:** A downstream service or deployment hook configured SPECTRA_ADMIN_URL with a /admin suffix or omitted scheme/port.

**Common Causes:**
- Setting SPECTRA_ADMIN_URL=http://spectragql.railway.internal:8000/admin (causes /admin/admin/api/...).
- Omitting http:// or :8000 (e.g. bare Railway private domain).

**Remediation:**
- Set SPECTRA_ADMIN_URL to the base origin and port only: http://${{SpectraGQL.RAILWAY_PRIVATE_DOMAIN}}:8000.

**Verification:** Confirm telemetry reports and DNS rescan hooks return HTTP 200.

