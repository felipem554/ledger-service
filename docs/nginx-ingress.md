# NGINX Ingress (Reverse Proxy / Gateway)

## Why NGINX Ingress
- Single public entry point (clients never reach pods directly)
- TLS termination
- Request limits and timeouts
- Basic rate limiting
- Simple routing and versioning

## Ledger-specific policies
- Write endpoints require Idempotency-Key
- Avoid proxy retries for POST by default; if enabled, only for network errors AND only when Idempotency-Key is present
- Enforce max request body size (1 MB, sized for the 500-item batch endpoint)
- Enforce max connections / in-flight to protect Postgres pools

## Annotations
The values in use live in the `ledger-infra` Helm chart (`helm/ledger/values.yaml`):
- proxy-body-size: 1m
- proxy-read-timeout: 30s
- proxy-send-timeout: 30s

Not implemented yet: rate limiting (per IP at ingress, per tenant in the app).
