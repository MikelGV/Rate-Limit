# Fail open on limiter faults, default-share fallback on controller outage

When the limiter itself errors, every rule fails open: requests pass without rate-limit headers and the event is counted and alerted. When the controller is unreachable, instances keep applying the last directives until their TTL expires and then fall back to default shares `1/N` for every global rule rather than failing open; operators can set a rule to `shadow` if a skewed load balancer makes default-share rejections worse than disabling enforcement. Invalid or missing config at startup leaves the gateway running with no rules (fail-open) and the controller in `off`; invalid reloads keep the last good config.

## Considered Options

- Fail closed for security-sensitive endpoints such as `/login`: rejected for v1 because a limiter bug would become a login outage; fail-open is already a paging alert.
- Fail open on global rules for non-security endpoints during controller outage: rejected to avoid two outage semantics and to preserve brute-force caps; use rule mode `shadow` instead.

## Consequences

- A limiter bug degrades protection rather than availability; the fail-open alert is the operational signal.
- Controller outage never affects request-path availability or headers, only global accuracy within the default-share bound.
