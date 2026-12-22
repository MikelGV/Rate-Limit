# Operations: logging, metrics, dashboard, and alerts

This document defines the operational contract for the gateway and controller: what they log, what they expose as metrics, the single operational dashboard, and proposed alert rules. Vocabulary follows [`GLOSSARY.md`](../GLOSSARY.md).

## Logging and privacy model

Both the gateway and controller emit structured **JSON lines on stdout only**. The binaries do not write log files, rotate logs, or ship logs to S3 themselves. Any log collector, forwarding, and S3 bucket are deployment concerns owned by operations.

Log records use `log/slog`'s JSON handler. Stable messages and fields:

| Message | Level | Fields | Meaning |
|---|---|---|---|
| `rate limit rejection` | `WARN` | `rule_id`, `identity_type`, `endpoint`, `key_token` | Sampled rejection log for an enforced rule; `endpoint` is the normalized path. |
| `rate limit would reject` | `WARN` | `rule_id`, `identity_type`, `endpoint`, `key_token`, `mode=shadow` | Sampled shadow-mode would-rejection. |
| `limiter internal error; failing open` | `ERROR` | `reason=limiter_error`, `error` | A limiter internal error; the request passed without rate-limit headers. |
| `startup config unavailable; continuing with no rules` / `startup config invalid; continuing with no rules` | `ERROR` | `reason=config_unavailable` or `reason=invalid_config`, `error` | Gateway started with no rules. |
| `config reload failed; keeping last good config` / `invalid config reload rejected; keeping last good config` | `ERROR` | `reason=config_unavailable` or `reason=invalid_config`, `error` | Gateway rejected a reload; last good config stays active. |
| `control plane exchange failed` | `WARN` | `error` | A missed controller exchange interval; request path is unaffected. |
| `computed refill share` | `INFO` | `rule_id`, `key_token` (truncated), `instance_id`, `share`, `aggregate_demand`, `instance_count` | Controller `observe` share-computation log, emitted for up to `k_directive` identity keys. |
| `controller mode changed` | `INFO` | `from`, `to` | Controller reload changed mode. |
| `controller config unavailable or invalid; starting in off mode` | `ERROR` | `reason`, `path`, `error` | Controller started in `off` with an empty token. |
| `controller config reload failed; keeping current mode` | `ERROR` | `reason`, `path`, `error` | Controller rejected a config reload. |

`rejection_log_sample_rate` (default `1`, all rejections; `0` disables) applies to rejection and shadow would-rejection logs. The gateway's sampled counter is process-local. Process lifecycle and server errors (for example `gateway listening`, `metrics listening`, `invalid upstream URL`, `controller client setup failed`, `gateway server failed`, `controller listening`, and listen/server failures) use the same stdout JSON format with an `error` field where relevant.

### Key-token privacy model

This follows [ADR 0002](adr/0002-opaque-key-tokens.md):

- A **key token** is the hex HMAC-SHA256 of the **identity key** using the shared `cluster_secret`. It is deterministic per secret and opaque; it does not equal or contain the raw IP, user ID, or API key.
- Logs include only the first 16 hex characters of a key token. Reports, directives, and controller soft state carry the full key token and never raw identity values.
- Raw IPs, user IDs, and API keys never appear in logs or metrics. Metric labels are restricted to `rule`, `outcome`, and fail-open `reason`.
- Per-offender investigation belongs in logs (filter by truncated key token), not metrics. Rotating the cluster secret deliberately breaks correlation with existing logs and controller state.

### Collector and S3 retention expectations

The deployment's log collector must:

- Capture the gateway and controller **stdout** streams as one JSON object per line, without requiring the binaries to write to disk.
- Preserve the structured fields above so alerts and investigations can filter on `msg`, `level`, `reason`, `rule_id`, `identity_type`, `endpoint`, and `key_token`. Do not add extra identity values.
- If deployment metadata is needed (environment, region, cluster, instance ID), attach it in the collector/stream pipeline; do not expect the gateway to emit platform metadata.
- Ship both streams to the deployment's S3 bucket. The bucket is private, access-controlled, and encrypted according to deployment policy.
- Apply an S3 lifecycle expiration of **30 days by default** (configurable by deployment policy). The 30-day retention is an S3 lifecycle rule, not a gateway setting. If longer retention is required for incident review, change the lifecycle configuration deliberately.
- Apply sampling only through gateway `rejection_log_sample_rate` unless a deliberate downstream sampling policy exists; rejections are sampled at the source.

Provisioning the collector, S3 bucket, IAM permissions, lifecycle rule, and paging integrations is deployment operations and is out of scope for this repository.

## Metrics endpoints

- Gateway: `--metrics-listen` (default `:9090`), path `/metrics`; set `--metrics-listen ""` to disable.
- Controller: `--metrics-listen` (default `:9092`), path `/metrics`; set `--metrics-listen ""` to disable.
- Both serve Prometheus text format on `GET`/`HEAD`; other methods return 405.

### Gateway metrics

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ratelimit_decisions_total` | counter | `rule`, `outcome` (`allowed` or `rejected`) | Decisions per enforced rule. A multi-identity request records one decision per rule, not per identity key. |
| `ratelimit_would_reject_total` | counter | `rule` | Shadow-mode would-rejections per rule. |
| `ratelimit_check_duration_seconds` | histogram | none | Added latency of limiter checks. |
| `ratelimit_active_buckets` | gauge | none | Current buckets held by this instance. |
| `ratelimit_evictions_total` | counter | none | Buckets evicted from the bounded LRU bucket table. |
| `ratelimit_failopen_total` | counter | `reason` (`limiter_error` pre-initialized) | Times rate-limit protection was bypassed by fail-open. |
| `ratelimit_config_version` | gauge | none | Instance-local count of accepted config changes; increments only when config bytes change. |
| `ratelimit_config_reload_failures_total` | counter | none | Failed startup loads and rejected reloads. |
| `ratelimit_hot_keys` | gauge | none | Hot keys included in the last report (after `k_report` cap). |
| `ratelimit_directives_active` | gauge | none | Unexpired directives held for this instance. |
| `ratelimit_global_sync_age_seconds` | gauge | none | Time since the last successful report/directive exchange. |
| `ratelimit_directives_stale` | gauge | none | `1` when the gateway has a controller client, a non-`off` global rule, and sync age exceeds 10 `sync_interval`s; otherwise `0`. |
| `ratelimit_global_overshoot_ratio` | histogram | `rule` | Per-interval admitted rate divided by effective limit for hot global-rule keys. |

### Controller metrics

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ratelimit_controller_instances_reporting` | gauge | none | Gateway instances seen within the 3-interval liveness window. |

## Operational dashboard

There is one operational dashboard. Usage analytics is a non-goal. Suggested panels and queries (adjust rate windows and selectors for the deployment):

| Panel | Purpose | Example query |
|---|---|---|
| Decisions rate by rule and outcome | See allowed vs rejected traffic per rule | `sum by (rule, outcome) (rate(ratelimit_decisions_total[5m]))` |
| Rejection share by rule | Spot attacks, bugs, or tight rules | `sum by (rule) (rate(ratelimit_decisions_total{outcome="rejected"}[5m])) / clamp_min(sum by (rule) (rate(ratelimit_decisions_total[5m])), 1e-9)` |
| Shadow would-rejection rate | Review would-rejects before enforcement | `sum by (rule) (rate(ratelimit_would_reject_total[5m]))` |
| Check latency p99 | Confirm the added-overhead target | `histogram_quantile(0.99, sum by (le) (rate(ratelimit_check_duration_seconds_bucket[5m])))` |
| Fail-open events | Show protection bypasses by reason | `sum by (reason) (rate(ratelimit_failopen_total[5m]))` and `increase(ratelimit_failopen_total[5m])` |
| Active buckets and evictions | Cardinality and memory health; overlay configured `bucket_cap` per instance | `ratelimit_active_buckets`, `rate(ratelimit_evictions_total[5m])` |
| Config health | Reload failures and config version per instance | `increase(ratelimit_config_reload_failures_total[5m])`, and `ratelimit_config_version` grouped by instance target metadata |
| Global layer health | Sync freshness, directive table, hot-key count | `ratelimit_global_sync_age_seconds`, `ratelimit_directives_stale`, `ratelimit_directives_active`, `ratelimit_hot_keys` |
| Controller reporting instances | Compare to expected live instance count | `ratelimit_controller_instances_reporting` |
| Global overshoot ratio | Experiment signal for global rules | `histogram_quantile(0.95, sum by (rule, le) (rate(ratelimit_global_overshoot_ratio_bucket[10m])))` |

Because metrics describe **instances**, use Prometheus labels/target metadata to compare config version, sync age, and active buckets across instances. `ratelimit_config_version` is an instance-local change counter, not a content hash; version values can differ legitimately after restarts or different reload histories. Pair it with deployment config generation/hash where precise skew detection is required.

## Alert definitions

All thresholds and durations below are **proposed** and should be tuned from shadow-mode data before enforcement. `X` and `Y` are placeholders set from shadow-mode data; the defaults in `cmd/m5` (`X=10%`, `Y=5%`) are placeholders for the validation harness, not production thresholds.

| Alert | Proposed condition | Severity | Meaning and first response |
|---|---|---|---|
| Limiter failing open | `increase(ratelimit_failopen_total[5m]) > 0` sustained 5 min; page if sustained > 15 min | Warn, then Page | Protection is off for some requests. Inspect `limiter internal error; failing open` logs (`reason=limiter_error`) and recent deploys/limiter health. |
| Check latency high | `histogram_quantile(0.99, sum by (le) (rate(ratelimit_check_duration_seconds_bucket[5m]))) > 0.001` for 10 min | Warn | Added check p99 is above the proposed 1ms target; look for contention, bucket pressure, or a leak. |
| Rejection spike | Rejected share on a rule > 20% for 5 min | Warn | Attack, buggy client, or a rule that is too tight. Confirm against shadow data and recent limit changes. |
| Decisions drop to zero | No `ratelimit_decisions_total` increase while gateway HTTP traffic continues (use the deployment's request-rate metric), for 5 min | Warn | Limiter bypassed, rules off/unmatched, or metrics broken. Check config, fail-open, and scrape health. |
| Buckets near cap / evictions rising | `ratelimit_active_buckets > 0.8 × bucket_cap` on an instance, or sustained `rate(ratelimit_evictions_total[10m]) > 0` for 10 min | Warn | Cardinality attack or `bucket_cap` too low; evicted buckets restart full and lose their token counts. Check the hottest identity keys and traffic sources. |
| Config stale or skewed | Reload failures increasing, startup config error logs (`reason=config_unavailable`/`invalid_config`), or `ratelimit_config_version` differing across instances for > 10 min | Warn | Instances are enforcing different rules or a reload is failing. Verify the config file and deployment config generation; an invalid reload keeps the last good config. |
| Directives stale | `ratelimit_directives_stale == 1` or `ratelimit_global_sync_age_seconds > 10 × sync_interval` for 5 min | Warn | Global rules are on default shares after directive TTL expiry; accuracy is degraded to the default-share bound, availability and headers are intact. The stale gauge requires a controller client and a non-`off` global rule. Check controller reachability, token, and network; consider setting a global rule to `shadow` only if default-share false rejections outweigh enforcing. |
| Instances not reporting | `ratelimit_controller_instances_reporting` below the expected live gateway instance count for 5 min | Warn | Some instances are missing from share computation (Liveness window is 3 sync intervals). Check instance IDs, controller auth token, and connectivity. |
| Overshoot above criteria | `histogram_quantile(0.95, sum by (rule, le) (rate(ratelimit_global_overshoot_ratio_bucket[10m]))) > 1 + X` on a global rule for 10 min | Warn | Experiment criterion violated in production. Tune hot-key threshold, sync interval, or share floor; if it persists, follow the off-ramp in the [rollout runbook](rollout-runbook.md). |

Config and controller startup failures should also be confirmed from the deployment's log alerting on `level=ERROR` with `reason=config_unavailable` or `reason=invalid_config`, because these events are emitted as structured logs rather than counters specific to startup.
