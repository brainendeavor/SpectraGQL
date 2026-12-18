---
title: SpectraGQL Error Codes (GQL-CFG-*)
description: Configuration, admin authentication, routing, and event sink error code reference for SpectraGQL.
service: spectragql
prefix: GQL-CFG
canonical_url: https://fullspectra.io/docs/errors
---

# SpectraGQL Error Codes (`GQL-CFG-*`)

Every configuration and authentication error in `SpectraGQL` carries a unique `GQL-CFG-*` error code linking directly to its root cause and remedy (also available online at [fullspectra.io/docs/errors](https://fullspectra.io/docs/errors) and offline inside **SpectraConsole → Reference → Error Codes**).

## Quick-Reference Index

| Code | Title | Stage / HTTP |
| :--- | :--- | :--- |
| [`GQL-CFG-0001`](#gql-cfg-0001) | Admin API Token Required or Invalid | HTTP 401 (Admin API) |
| [`GQL-CFG-0002`](#gql-cfg-0002) | Admin API Fail-Closed on Non-Loopback Interface | HTTP 401 (Admin API) |
| [`GQL-CFG-0003`](#gql-cfg-0003) | Deploy Token Not Configured or Invalid | HTTP 401 (Deploy Guard) |
| [`GQL-CFG-0004`](#gql-cfg-0004) | Gateway Config File Unreadable | Startup / Reload |
| [`GQL-CFG-0005`](#gql-cfg-0005) | Invalid Gateway TOML Configuration | Startup / Reload |
| [`GQL-CFG-0006`](#gql-cfg-0006) | Upstream Address or DNS Resolution Error | Startup / Routing |
| [`GQL-CFG-0007`](#gql-cfg-0007) | Event Sink Configuration Error | Startup / Mode B Dispatch |
| [`GQL-CFG-0008`](#gql-cfg-0008) | Invalid `SPECTRA_ADMIN_URL` Configuration | Integration / Hooks |

---

## `GQL-CFG-0001` — Admin API Token Required or Invalid {#gql-cfg-0001}

- **Stage / Status**: `HTTP 401 (Admin API)`
- **Nature**: An Admin API request (`/admin/api/v1/*`) was rejected because `SPECTRA_ADMIN_TOKEN` is configured on SpectraGQL and the caller's `Authorization: Bearer <token>` header was missing or did not match.
- **Common Causes**:
  1. `SpectraConsole` does not have `SPECTRA_ADMIN_TOKEN` set in its environment (`SC-CFG-0001`).
  2. `SPECTRA_ADMIN_TOKEN` was rotated on SpectraGQL without updating SpectraConsole or CI/CD hooks (`SC-CFG-0002`).
  3. Direct `curl` / browser request omitted `Authorization: Bearer <token>`.
- **Recommended Remedy**:
  - Set `SPECTRA_ADMIN_TOKEN` to the exact same value on both SpectraGQL and SpectraConsole, then restart SpectraConsole.
  - For CLI calls, pass `-H "Authorization: Bearer $SPECTRA_ADMIN_TOKEN"`.
- **Verification**: `GET /admin/api/v1/auth/verify` with the token returns `HTTP 200 { "authenticated": true }`.
- **Related**: `SC-CFG-0001`, `SC-CFG-0002`, [`GQL-CFG-0002`](#gql-cfg-0002)

---

## `GQL-CFG-0002` — Admin API Fail-Closed on Non-Loopback Interface {#gql-cfg-0002}

- **Stage / Status**: `HTTP 401 (Admin API)`
- **Nature**: SpectraGQL rejected an unauthenticated admin request arriving over a non-loopback interface while `SPECTRA_ADMIN_TOKEN` was unset.
- **Common Causes**: Running SpectraGQL in Docker, Kubernetes, or Railway bound to `0.0.0.0:8000` without setting `SPECTRA_ADMIN_TOKEN`.
- **Recommended Remedy**: Set a strong random `SPECTRA_ADMIN_TOKEN` in SpectraGQL's environment and configure the identical token in SpectraConsole.
- **Verification**: Verify `/admin/api/v1/status` reports `auth_required: true` and SpectraConsole loads Live Traffic.
- **Related**: [`GQL-CFG-0001`](#gql-cfg-0001), `SC-CFG-0001`

---

## `GQL-CFG-0003` — Deploy Token Not Configured or Invalid {#gql-cfg-0003}

- **Stage / Status**: `HTTP 401 (Deploy Guard)`
- **Nature**: A remote Fluxcell deployment mutation (`deployFluxcell`, `activateFluxcell`, `removeFluxcell`) was rejected with `DEPLOY_UNAUTHORIZED`.
- **Common Causes**: Neither `SPECTRA_DEPLOY_TOKEN`, `[interceptors.deploy_guard].token`, nor `[admin].deploy_token` is configured, or the presented token does not match.
- **Recommended Remedy**: Set `SPECTRA_DEPLOY_TOKEN` in SpectraGQL's environment and supply it in the deployment client.
- **Verification**: Re-run the staged deployment operation and verify it enters `Staged` state.

---

## `GQL-CFG-0004` — Gateway Config File Unreadable {#gql-cfg-0004}

- **Stage / Status**: `Startup / Reload`
- **Nature**: SpectraGQL could not read `spectra.toml` from disk.
- **Common Causes**: Missing volume mount, incorrect `SPECTRA_CONFIG` path, or restrictive file permissions.
- **Recommended Remedy**: Verify the mounted config path and ensure read permissions (`0644`) for the container user.
- **Verification**: Restart SpectraGQL and inspect `/admin/api/v1/config`.

---

## `GQL-CFG-0005` — Invalid Gateway TOML Configuration {#gql-cfg-0005}

- **Stage / Status**: `Startup / Reload`
- **Nature**: `spectra.toml` failed TOML parsing or schema validation.
- **Common Causes**: Malformed TOML syntax, duplicate route names, or invalid mode/interceptor values.
- **Recommended Remedy**: Run `POST /admin/api/v1/config/validate` or inspect startup logs for the exact line and field.
- **Verification**: `POST /admin/api/v1/config/reload` returns HTTP 200 with an incremented config version.

---

## `GQL-CFG-0006` — Upstream Address or DNS Resolution Error {#gql-cfg-0006}

- **Stage / Status**: `Startup / Routing`
- **Nature**: A configured upstream host in `spectra.toml` could not be parsed or resolved via DNS.
- **Common Causes**: Typo in private DNS hostname (e.g. `*.railway.internal`), missing port, or upstream IP changed after redeploy.
- **Recommended Remedy**: Verify the upstream `host:port` address and trigger `POST /admin/api/v1/dns/rescan` (or click **Rescan DNS** in SpectraConsole).
- **Verification**: Confirm the upstream shows `healthy` in **Routes & Upstreams → Upstreams & DNS**.

---

## `GQL-CFG-0007` — Event Sink Configuration Error {#gql-cfg-0007}

- **Stage / Status**: `Startup / Mode B Dispatch`
- **Nature**: SpectraGQL could not initialize or connect to the configured Mode B event sink (NATS JetStream, Kafka/Redpanda, Redis/Valkey, Iggy, or SierraDB).
- **Common Causes**: Incorrect broker URL/port, missing credentials, or unreachable broker container.
- **Recommended Remedy**: Verify the event sink environment variables and confirm broker connectivity over the private network.
- **Verification**: Inspect **Routes & Upstreams → Event Sink** and confirm healthy status.

---

## `GQL-CFG-0008` — Invalid `SPECTRA_ADMIN_URL` Configuration {#gql-cfg-0008}

- **Stage / Status**: `Integration / Hooks`
- **Nature**: A downstream service or deployment hook configured `SPECTRA_ADMIN_URL` with a `/admin` path suffix or missing scheme/port.
- **Common Causes**: Setting `SPECTRA_ADMIN_URL=http://spectragql.railway.internal:8000/admin` (causing `/admin/admin/api/...`) or omitting `http://` and `:8000`.
- **Recommended Remedy**: Set `SPECTRA_ADMIN_URL=http://<host>:<port>` (base origin and port only).
- **Verification**: Confirm telemetry reports and DNS rescan hooks return HTTP 200.
