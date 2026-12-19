# Opaque key tokens for controller traffic

Gateway instances derive an opaque HMAC key token from each identity key (using a shared cluster secret) and use only that token in reports, directives, controller state, and truncated log fields; raw IPs, user IDs, and API keys stay on the instance. The controller only needs stable correlation across instances, so hashing preserves share computation and per-offender log analysis without shipping personal data or credentials across the control plane or into logs.

## Consequences

- Gateway instances share a cluster secret; rotating it deliberately resets correlation with existing controller state.
- Logs contain pseudonymous tokens only and are shipped to S3 with a 30-day lifecycle retention; raw identity values are never logged.
