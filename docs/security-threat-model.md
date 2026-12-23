# SpectraGQL Edge Security Threat Model & Detection Guide

This document details the attack vectors, implemented mitigations, diagnostic codes (`GQL-SEC-0003..0010`), and live detection mechanisms specific to **`SpectraGQL`**. For the cross-ecosystem master threat model, see `SpectraConsole/docs/security-threat-model.md`.

---

## 1. Live Detection & Control Endpoints

* **`GET /admin/api/v1/security/detections`** — Returns the unified `SecurityDetectionReport` containing static posture checks (`GQL-POSTURE-01..05`), lock-free `AtomicU64` detector counters tagged with `GQL-SEC-*` diagnostic codes, cached JWKS `active_kids`, and up to 200 recent security alerts (non-blocking `.try_write()`).
* **`POST /admin/api/v1/security/jwks/refresh`** — Forces an immediate JWKS refresh and flushes the 16-shard L1 JWT cache across all `RbacRequestInterceptor` instances.
* **`POST /admin/api/v1/security/lockdown`** — Engages atomic deployment killswitches (`external_deploy_enabled = false`, `dev_upload_enabled = false`).

---

## 2. SpectraGQL Attack Surface & Diagnostic Code Matrix

| Vector | Diagnostic Code | Attack | Overall Threat | Ease | Mitigation Effectiveness | Breach Severity | Detection Feasibility | Live Detector |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **V1** | `GQL-SEC-0003` | Client Identity Header Spoofing / Gateway Bypass | **Critical** *(if upstreams exposed)* / **Low** *(private + attested)* | **Trivial** if backend reachable | **Complete** (unconditional strip + `X-Spectra-Attestation` HMAC via `attestation = true`) | **Catastrophic** | **High** | `spoofed_identity_headers` |
| **V2** | `GQL-SEC-0004` | Cross-App / Cross-Issuer JWT Confusion | **High** *(shared JWKS)* | **Easy** | **Complete** (`issuer`, `audience`, `enforce_app_id = true` on `[interceptors.rbac_guard]`) | **High** | **High** | `jwt_claim_mismatch` + `GQL-POSTURE-02` |
| **V4** | `GQL-SEC-0005` / `GQL-AUTH-0001` | Stolen Access JWT Persistence Window | **Medium** | **Moderate** | **Partial** (short `exp` + 60s L1 LRU; flushable via `/security/jwks/refresh`) | **Medium–High** | **Moderate–High** | `jwt_multi_ip_reuse` + `jwt_expired_rejected` |
| **V6** | `GQL-SEC-0006` | REST Auth Bypass (`queries_default = "pass_all"`) & Permissive Defaults | **High** | **Trivial** under defaults | **Complete** (`mutations_default = "deny_unlisted"`, `"*"` role wildcard, upstream `require_auth = true`) | **High–Critical** | **Very High** | `unauthenticated_rest_writes` + `GQL-POSTURE-01`, `GQL-POSTURE-05` |
| **V7** | `GQL-SEC-0007` | Stale Compromised JWKS Key Window (1h Poll) | **Medium** | **Hard** | **High** (60s rate-limited unknown-`kid` refresh + instant `POST /security/jwks/refresh`) | **Critical** | **High** | `jwks_unknown_kid_failures` + `active_kids` |
| **V9** | — | Shared Global `HS256` Secret Blast Radius | **High** *(multi-app HS256)* | **Moderate** | **Complete** (use asymmetric `RS256`/`EdDSA` via `jwks_url`) | **Critical** | **High** *(posture)* | `GQL-POSTURE-03` |
| **V10** | `GQL-SEC-0008` | Admin API Unauthorized Access / CIDR Bypass | **Critical** *(if exposed unset)* / **Low** *(hardened)* | **Trivial** if exposed unset | **Complete** (bind-aware fail-closed `GQL-CFG-0002` + `allowed_ips` CIDR + `api_only` admin) | **Catastrophic** | **Very High** | `admin_auth_failures`, `admin_cidr_denials` + `GQL-POSTURE-04` |
| **V11** | `GQL-SEC-0009`, `GQL-SEC-0010` | Mode B Mutation IDOR & Unauthenticated WebSockets | **High** | **Easy** | **Complete** (Mode B CloudEvents embed `ce-spectra*` + `x-user-*`; `[subscriptions].require_auth = true`) | **High** | **Moderate–High** | `ws_unauthenticated_connections`, `mode_b_unauthenticated_mutations` |
