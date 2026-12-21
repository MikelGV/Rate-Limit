## Rate limiter
----

RateLimit is a rate limiter built in golang (or maybe c++) 

**Main Goal**
1. Desing the rate limiter.
2. Build it in a day (this should be the easiest part). 
3. Practice some coding and practice system design.

**Cool things that can come out of this**
1. Write a blog post of the process of designing it and building it. 
2. Write an indepth blog post where you dive deeper in each task.

**Workflow**
Branching, releases, and versioning follow the git flow in [`docs/git-flow.md`](docs/git-flow.md).

## Request identity

The gateway extracts an `ip` identity key from every request (IPv6 keyed by /64, `X-Forwarded-For` honored only from `trusted_proxies`). Credentials are validated by a stub validator that trusts `Authorization: Bearer <user>` and `X-API-Key: <key>`; after successful validation it attaches `user` and `apikey` identity keys. A request with an API key produces all three keys.

Source CIDRs in `ip_allowlist` skip rules on the `ip` identity key only; `user` and `apikey` rules still apply. Every matching rule is checked atomically, and rate-limit headers describe the selected bucket (smallest fill ratio on allowed requests, longest-wait empty bucket on rejected requests).

## Bucket table, config resilience, and fail-open behavior

- The bucket table is in memory per instance and bounded by `bucket_cap` (default 100,000). At the cap, the least-recently-used bucket is evicted; a recreated bucket starts full. `gateway.Stats()` exposes `ActiveBuckets` and `Evictions`.
- Restarts and rolling deploys reset buckets to full. For local rules, N instances (including old and new instances serving side by side during a rolling deploy) can admit up to about N times the configured limit.
- The config file is polled every 2 seconds. A valid reload swaps rules and `bucket_cap` atomically as one snapshot. An invalid reload is rejected and the last good config remains active; no partial rules or `bucket_cap` changes apply.
- Missing or invalid config at startup leaves the gateway running with no rules and emits a structured `ERROR` log (`reason=config_unavailable` or `reason=invalid_config`) for alerting.
- A limiter internal error fails open: the request passes to the upstream with no rate-limit headers, `gateway.Stats().FailOpenTotal` increments, and an `ERROR` log with `reason=limiter_error` is emitted.

## Rule modes and shadow rollout

- Each rule has a `mode`: `off` (no buckets and no checks), `shadow` (simulate the token bucket without rejecting or adding headers), or `enforce` (default). Modes can be changed by config reload without a deploy.
- Shadow rules use the same bucket math as enforcement: a would-be-allowed request consumes a token, a would-be-rejected request consumes none, and the request always passes. Shadow rules never contribute rate-limit headers; only enforced rules affect response headers and rejections.
- Switching a rule from `shadow` to `enforce` carries over its simulation buckets, so enforcement starts without a reset burst.
- Shadow would-rejections are counted in `ratelimit_would_reject_total{rule}` and emit sampled structured logs with `rule_id`, `identity_type`, `endpoint`, a truncated `key_token`, and `mode=shadow`.

## Observability and privacy-safe logging

- Metrics are exposed in Prometheus text format by `gateway.Metrics()` and `gateway.MetricsHandler()` (the gateway binary serves `/metrics` on `--metrics-listen`, default `:9090`). Metric labels are limited to `rule`, `outcome`, and fail-open `reason`; identity values are never labels.
- Metrics include `ratelimit_decisions_total{rule,outcome}`, the `ratelimit_check_duration_seconds` histogram, `ratelimit_active_buckets`, `ratelimit_evictions_total`, `ratelimit_failopen_total{reason}`, `ratelimit_config_version`, and `ratelimit_config_reload_failures_total`.
- Rejections emit sampled structured JSON logs with `rule_id`, `identity_type`, `endpoint`, and a truncated `key_token`. The sample rate is `rejection_log_sample_rate` in config (default `1`, all rejections). Raw IPs, user IDs, and API keys never appear in logs or metrics.
- Key tokens are hex HMAC-SHA256 tokens of the identity key using the shared cluster secret (`cluster_secret` in config or `--cluster-secret` / `RATELIMIT_CLUSTER_SECRET`), so they are deterministic per secret and opaque. Logs only include the first 16 hex characters.
