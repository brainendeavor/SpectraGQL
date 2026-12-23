# Full-Stack AuthN & AuthZ Interoperation Guide

This guide explains how authentication and authorization work end-to-end across the full Spectra ecosystem: **`SpectraGQL`** (edge gateway), **`SpectraFlux`** (WASM chassis & built-in `authn` Fluxcell), **External OIDC Identity Providers** (e.g., **Clerk**, Auth0, Keycloak, Supabase), **Upstream Services** secured behind `SpectraGQL`, **`SpectraPG`** (PGv3 wire pooler & PostgREST RLS), and **`SpectraConsole`** (3-appliance control-plane BFF).

---

## 1. Master Security Topology (Data Plane vs. Control Plane)

```mermaid
flowchart TB
    subgraph DataPlane["Data Plane (End-User & M2M Traffic)"]
        Client["Browser / Mobile / CLI Client"]
        Clerk["External IdP (e.g., Clerk / Auth0 / Keycloak)\n/.well-known/jwks.json (RS256/EdDSA)"]
        GQL["SpectraGQL Edge (:8000)\n1. Strip spoofed x-user-* (GQL-SEC-0003)\n2. Bearer JWT/JWKS (L1 LRU) | HS256 | Service Token\n3. RBAC + CEL ABAC + Upstream Pool Zero-Trust\n4. Inject verified x-user-id / x-tenant-id / x-user-roles\n5. Optional HMAC X-Spectra-Attestation"]
        Upstream["Upstream GraphQL / REST Services\n(Private Mesh Only — Zero Crypto)"]
        FluxAuth["SpectraFlux authn Fluxcell (/authn)\nArgon2id · Magic-Link · WebAuthn Passkeys\nRotating Refresh Tokens · RS256/EdDSA JWKS"]
        FluxWork["SpectraFlux Worker Fluxcells\n(HTTP & Mode B Broker Consumers)"]
        Broker["Event Broker\n(NATS / Kafka / Redis / Iggy)\nCloudEvents + ce-spectrauserid"]
        PGWire["SpectraPG Wire (:6432)\nPool-Terminated Trust + allowed_users\nOutbound SCRAM-SHA-256 -> Postgres"]
        PGRest["SpectraPG PostgREST (:3000)\nHS256 / Gateway-Trusted Mode\nSET LOCAL role & request.jwt.claims (RLS)"]

        Client -->|"Bearer JWT (GraphQL/REST) or /authn/*"| GQL
        Client -.->|"OIDC Login (Mode 3)"| Clerk
        GQL -.->|"1h JWKS Poll + On-Demand Refresh"| Clerk
        GQL -->|"Proxy /authn/* + X-Spectra-App + Cookie"| FluxAuth
        GQL -.->|"JWKS Poll /authn/apps/:app/.well-known/jwks.json"| FluxAuth
        GQL -->|"Mode A + Verified Headers + Attestation"| Upstream
        GQL -->|"Mode A + Verified Headers + Attestation"| FluxWork
        GQL -->|"Mode B CloudEvents (ce-spectra*)"| Broker
        Broker --> FluxWork
        GQL -->|"Private Proxy -> RLS"| PGRest
        Upstream --> PGWire
        FluxAuth --> PGWire
        FluxWork --> PGWire
    end

    subgraph ControlPlane["Control Plane (Isolated from Data Plane)"]
        Op["Operator Browser"]
        IAP["Zero-Trust Perimeter\n(Cloudflare Access / Tailscale)"]
        Console["SpectraConsole BFF (:9090)\nSPECTRA_CONSOLE_TOKEN\n/_proxy/{target}/* + /_console/api/v1/security/detections"]

        Op --> IAP --> Console
        Console -->|"SPECTRA_ADMIN_TOKEN (Private)"| GQL
        Console -->|"FLUX_ADMIN_TOKEN (Private)"| FluxAuth
        Console -->|"SPECTRA_PG_ADMIN_TOKEN (Private)"| PGWire
    end
```

---

## 2. AuthN Mode Decision Matrix

| Mode | Token Issuer | Edge Verification (`SpectraGQL`) | Key Distribution | Best For |
| :--- | :--- | :--- | :--- | :--- |
| **Mode 1 (Recommended Self-Hosted)** | `SpectraFlux` `authn` Fluxcell (`/authn`) | `jwks_url` (`RS256` / `EdDSA`) | Public JWKS (`/authn/apps/:app/.well-known/jwks.json`); private PEM stays in `auth_signing_keys` | Full self-hosted auth (passwords, passkeys, magic-link, rotating refresh) with zero shared secret blast radius |
| **Mode 2 (Simple Shared Secret)** | `SpectraFlux` `authn` or `magic-link` | `secret = "env:SPECTRA_JWT_SECRET"` (`HS256`) | Shared symmetric secret (per-app `FLUX_JWT_SECRET_<APP>` recommended) | Single-app prototypes or direct HS256 parity with `SpectraPG` PostgREST |
| **Mode 3 (External OIDC IdP)** | **Clerk**, Auth0, Keycloak, Cognito, Supabase | `jwks_url` (`RS256` / `EdDSA`) + `issuer`/`audience` + `ClaimsMapping` | IdP's `/.well-known/jwks.json` | Teams wanting managed social OAuth, enterprise SAML/SSO, and pre-built UI components |
| **Mode 4 (M2M & Custom)** | `SpectraGQL` Service Tokens (`st_*`) or custom WASM | `ServiceTokenRegistry` (`ArcSwap` SHA-256) or `type = "wasm"` | Admin API / `[[service_tokens]]` | CI/CD deployers, cron jobs, backend-to-backend services, or proprietary API keys |

---

## 3. End-to-End Sequence Diagrams

### Flow 1: Self-Hosted `SpectraFlux authn` Login → `SpectraGQL` Edge Verification

```mermaid
sequenceDiagram
    participant Client as Browser / App
    participant GQL as SpectraGQL Edge
    participant Flux as SpectraFlux (authn)
    participant PG as PostgreSQL
    participant Kevy as internal-storage (Kevy)

    Client->>GQL: POST /authn/login (email, password)
    GQL->>GQL: Resolve [[apps]] -> overwrite X-Spectra-App
    GQL->>Flux: Proxy /authn/login + X-Spectra-App
    Flux->>Kevy: INCR authn:rl:login_ip:<app>:<ip_hash>
    Flux->>PG: SELECT auth_users + Argon2id constant-time verify
    Flux->>PG: SELECT auth_user_roles (expand role_permissions)
    Flux->>Kevy: SET authn:refresh:<sha256>, authn:family:<fid>, authn:session:<sid>
    Flux->>Flux: Sign RS256/EdDSA Access JWT (15m) via auth_signing_keys
    Flux-->>GQL: 200 { access_token } + Set-Cookie: spectra_refresh (HttpOnly; Path=/authn)
    GQL-->>Client: Forward 200 + Set-Cookie

    Client->>GQL: POST /graphql (Authorization: Bearer <access_token>)
    GQL->>GQL: Strip spoofed x-user-* (emit GQL-SEC-0003 if present)
    GQL->>GQL: Verify JWT (16-shard L1 LRU -> JWKS RS256/EdDSA + iss/aud/app_id)
    GQL->>GQL: Evaluate RBAC + CEL ABAC + Upstream Pool Zero-Trust
    GQL->>GQL: Inject x-user-id, x-tenant-id, x-user-roles (+ X-Spectra-Attestation)
    GQL-->>Client: Mode A response or Mode B Command Receipt
```

### Flow 2: Rotating Refresh Token & Reuse-Detection Family Revocation

```mermaid
sequenceDiagram
    participant Client as Browser
    participant GQL as SpectraGQL
    participant Flux as SpectraFlux (authn)
    participant Kevy as internal-storage (Kevy)
    participant PG as PostgreSQL

    Client->>GQL: POST /authn/refresh (Cookie: spectra_refresh=<tok1>)
    GQL->>Flux: Proxy /authn/refresh + Cookie + Sec-Fetch-Site
    Flux->>Flux: Block if cookie auth + Sec-Fetch-Site == cross-site (FLUX-SEC-0006)
    Flux->>Kevy: Lookup authn:refresh:<sha256(tok1)>
    alt Token unused (normal rotation)
        Flux->>Kevy: Mark tok1 used=true, write tok2, touch authn:session:<sid>
        Flux->>PG: Re-verify auth_users.status == active & reload auth_user_roles
        Flux-->>Client: 200 fresh access_token + Set-Cookie: spectra_refresh=<tok2>
    else Token already used (REPLAY / THEFT DETECTED)
        Flux->>Kevy: Revoke entire authn:family:<fid> + delete active tokens
        Flux->>Flux: Record FLUX-SEC-0005 Critical Alert (REFRESH_TOKEN_REUSED)
        Flux-->>Client: 401 REFRESH_TOKEN_REUSED
    end
```

### Flow 3: External OIDC IdP (**Clerk**) + `SpectraGQL` + `SpectraFlux` + `SpectraPG`

```mermaid
sequenceDiagram
    participant Client as Browser (Clerk SDK)
    participant Clerk as Clerk IdP
    participant GQL as SpectraGQL Edge
    participant Upstream as Upstream Service
    participant Flux as SpectraFlux Workers
    participant PG as SpectraPG PostgREST (:3000)

    Client->>Clerk: User signs in (Passkey / OAuth / Password)
    Clerk-->>Client: Short-lived RS256 Session JWT (sub, org_id, org_role, org_permissions)
    Client->>GQL: POST /graphql (Authorization: Bearer <clerk_jwt>)
    GQL->>GQL: Verify RS256 via Clerk /.well-known/jwks.json + iss/aud
    GQL->>GQL: Map sub -> x-user-id, org_id -> x-tenant-id, org_role -> x-user-roles
    GQL->>Upstream: Mode A HTTP + x-user-id / x-tenant-id / x-user-roles / x-spectra-app
    GQL->>Flux: Mode B CloudEvent (ce-spectrauserid, ce-spectratenantid, ce-spectrauserroles)
    GQL->>PG: Private Proxy /db/app_db/items + verified Bearer JWT
    PG->>PG: BEGIN; SET LOCAL role; SET LOCAL request.jwt.claims; SELECT ...; COMMIT;
```

### Flow 4: `SpectraConsole` 3-Appliance Control-Plane BFF

```mermaid
sequenceDiagram
    participant Op as Operator Browser
    participant IAP as Cloudflare Access / Tailscale
    participant Console as SpectraConsole BFF (:9090)
    participant GQL as SpectraGQL (:8000 Private)
    participant Flux as SpectraFlux (:3001 Private)
    participant PG as SpectraPG (:6433 Private)

    Op->>IAP: HTTPS https://console.ops.example.com (SSO + MFA)
    IAP->>Console: Forward + Authorization: Bearer <SPECTRA_CONSOLE_TOKEN>
    Console->>Console: Verify SPECTRA_CONSOLE_TOKEN (constant-time, bind-aware fail-closed)

    par Discovery & Security Hub Fan-Out
        Console->>GQL: GET /admin/api/v1/security/detections (Bearer SPECTRA_ADMIN_TOKEN)
        Console->>Flux: GET /admin/api/v1/security/detections (Bearer FLUX_ADMIN_TOKEN)
        Console->>PG: GET /api/v1/security/detections (Bearer SPECTRA_PG_ADMIN_TOKEN)
    end

    Console->>Console: Merge posture checks, GQL/FLUX/PG-SEC-* alerts, SC-SEC-0001..0003
    Console-->>Op: Unified Security Hub Scorecard & Alerts (3 backend tokens never leave BFF)
```

---

## 4. Key Interop Mechanics & Recipes
* **Multi-App Routing (`[[apps]]` → `X-Spectra-App` → `[auth.apps.<id>]`):** `Host` → `path_prefixes` → `x-app-id`/`x-tenant-id` → `default_app`. `SpectraGQL` unconditionally overwrites `x-spectra-app`.
* **Proxying `/authn/*`:** Add `/authn,/authn/{*path}` to `[rest].paths`, point an `[[apps]]` entry at `spectra_flux`, and keep `queries_default = "pass_all"` on the global `rbac` interceptor while guarding private REST pools with `[upstreams.<name>.access] require_auth = true`.
* **Token Delivery vs. Bearer-Only Edge Auth:** `RbacRequestInterceptor` reads `Authorization: Bearer <token>` only; `authn` stores the rotating refresh token in `HttpOnly; Secure; SameSite=Strict` cookie (`Path=/authn`) while the frontend sends the short-lived access JWT as Bearer.
* **Bridging Clerk / `authn` (`RS256`/`EdDSA`) to `SpectraPG` PostgREST (`:3000`):** Place `SpectraGQL` in front of private `SpectraPG :3000` in Gateway-Trusted Mode (`jwt_secret = ""`); `SpectraGQL` validates the asymmetric JWT at the edge and `SpectraPG` enforces `exp`/`nbf` (`PG-SEC-0003`), blocks superuser roles (`PG-SEC-0004`), and injects `SET LOCAL role` & `SET LOCAL request.jwt.claims` for PostgreSQL RLS.
* **Control-Plane Independence:** Never route `SpectraConsole` login through `SpectraGQL`/`SpectraFlux authn`. See `SpectraConsole/docs/security-and-exposure.md` and `SpectraConsole/docs/security-threat-model.md`.

### Recipe: `SpectraGQL` + `SpectraFlux authn` (`EdDSA` JWKS) + Edge Attestation
```toml
[rest]
paths = "/api,/api/{*path},/authn,/authn/{*path}"

[upstreams.spectra_flux]
addr = "spectraflux.internal:8081"
name = "spectra_flux"
[upstreams.spectra_flux.access]
attestation = true # Signs X-Spectra-Attestation using SPECTRA_ATTESTATION_SECRET

[interceptors.rbac_guard]
type = "rbac"
stage = "request"
jwks_url = "http://spectraflux.internal:8081/authn/apps/example_app/.well-known/jwks.json"
issuer = "https://api.example.com"
audience = "example_app"
enforce_app_id = true
mutations_default = "deny_unlisted"
queries_default = "pass_all"
subject_path = "sub"
tenant_path = "app_id"
roles_path = "roles"
permissions_path = "permissions"

[interceptors.rbac_guard.roles]
admin = ["*"]
editor = ["createPost", "updatePost"]

[gql]
interceptors = ["rbac_guard"]
```

---

## 5. Related References
* [SpectraGQL Edge Security Threat Model](security-threat-model.md)
* [Diagnostic & Error Code Reference](error-codes.md)
* [Authentication & Authorization Reference](auth-and-rbac.md)
* [Application Integration Guide](app-integration.md)
