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
