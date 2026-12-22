# Configuration reference

Both binaries read a local YAML file polled every 2 seconds. Gateway config is shown in [`config.example.yaml`](../config.example.yaml); controller config is shown in [`controller.example.yaml`](../controller.example.yaml). Vocabulary follows [`GLOSSARY.md`](../GLOSSARY.md).

## Gateway config

```yaml
bucket_cap: 100000
cluster_secret: change-me
sync_interval: 1s
instance_id: gateway-1
instance_count_hint: 1
hot_key_threshold: 0.5
hot_key_cooldown_intervals: 3
k_report: 1000
rejection_log_sample_rate: 1
trusted_proxies: []
ip_allowlist:
  - 10.0.0.0/8
controller:
  address: 127.0.0.1:9091
  token: change-me
  timeout: 500ms
rules:
  - id: login-burst
    identity: ip
    capacity: 10
    refill_rate: 10
    scope: local
    mode: enforce
    endpoints:
      - exact: /login
```

Unknown fields are rejected. An empty or malformed YAML file is rejected as a whole.

### Top-level fields

| Field | Default | Validation | Meaning |
|---|---|---|---|
| `rules` | empty | Every entry must be valid; rule IDs unique and non-empty | List of rules. Every matching rule applies; there is no first-match behavior. |
| `bucket_cap` | `100000` | Integer > 0 | Maximum number of buckets held per instance. At the cap the least-recently-used bucket is evicted; the next check trims to a lowered cap. A recreated bucket starts full. |
| `cluster_secret` | Built-in default, overridden by `--cluster-secret` / `RATELIMIT_CLUSTER_SECRET`, and by `cluster_secret` when set (config takes precedence) | Any non-empty string for real correlation | Shared secret used to derive opaque HMAC-SHA256 **key tokens** for logs and control-plane traffic. Rotating it deliberately resets correlation with existing state. |
| `sync_interval` | `1s` | Positive Go duration (`1s`, `500ms`) | Fixed period between an instance's report and directive exchange with the controller. Used for report cadence, the stale-directive threshold, and global-rule validation. |
| `instance_id` | empty | Required when `controller.address` is set | Identifier this gateway instance reports to the controller. |
| `instance_count_hint` | `1` | Integer > 0 | Live instance count `N` used for default shares before the first successful controller exchange. |
| `hot_key_threshold` | `0.5` | Finite number in `(0, 1]` | A global-rule bucket is a **hot key** while its fill ratio is below this threshold or it rejected a request since the last report. |
| `hot_key_cooldown_intervals` | `3` | Integer > 0 | Consecutive reports above the threshold before a **hot key** stops being hot. |
| `k_report` | `1000` | Integer > 0 | Maximum hot keys per report, ordered by local demand. **Identity keys** beyond the cap stay on the default share on that instance. |
| `rejection_log_sample_rate` | `1` | Finite number in `[0, 1]`; `0` disables rejection and shadow would-rejection logs | Fraction of rejections and shadow would-rejections that emit a structured log line. |
| `trusted_proxies` | empty | IP addresses or CIDRs | Immediate peers allowed to supply `X-Forwarded-For`. `X-Forwarded-For` is ignored from any other peer. |
| `ip_allowlist` | empty | IP addresses or CIDRs | Source addresses whose requests skip rules on the `ip` identity key only; `user` and `apikey` rules still apply. |
| `controller` | absent/empty | See below | Control-plane client settings. |

### Controller client fields

| Field | Default | Validation | Meaning |
|---|---|---|---|
| `controller.address` | empty | Non-empty address to enable reporting; expected `host:port`, syntax is not validated during config parsing | Controller gRPC address. When empty, the gateway still enforces global rules on default shares using `instance_count_hint` but does not exchange reports. |
| `controller.token` | empty | Required (non-whitespace) when `controller.address` is set | Shared bearer token sent as gRPC `authorization` metadata. |
| `controller.timeout` | `500ms`, or half of `sync_interval` when `sync_interval` is at most `500ms` | Positive Go duration strictly less than `sync_interval` | Per-exchange RPC deadline. A timeout, late response, or auth failure is a missed interval and never affects the request path. |

The gateway binary reads `controller.address` and `controller.token` at process start to create its gRPC client; changing them requires restarting the instance. If the startup config is missing or invalid, no controller client is created: a later valid reload installs rules, but global rules stay on default shares until the gateway is restarted with a valid controller config. When no controller client is configured, the gateway still enforces global rules on default shares using `instance_count_hint`.

### Rule fields

Each **rule** names exactly one **identity type**, one capacity/refill-rate pair, a scope, an optional endpoint selector, and a mode.

| Field | Default | Validation | Meaning |
|---|---|---|---|
| `id` | none | Non-empty, unique across rules | Rule identifier used in metrics labels and logs. |
| `identity` | none | Exactly one of `user`, `ip`, `apikey` | Identity type whose identity keys this rule is checked against. |
| `capacity` | none | Integer > 0 | Bucket capacity in tokens; maximum burst size. |
| `refill_rate` | none | Finite number > 0, tokens per second | Refill rate for a local rule, or the base `R` for a global rule. Capacity and refill rate are separate parameters. |
| `scope` | `local` | `local` or `global` | `local`: each instance enforces the full refill rate independently. `global`: each instance keeps full capacity `C` and refills at `share × R`, where shares come from directives or the default share `1/N`. |
| `mode` | `enforce` | `off`, `shadow`, or `enforce` | Rule mode. See below. |
| `endpoints` | all endpoints | Each matcher sets exactly one of `exact` or `prefix`, starts with `/`, contains no `?` or `#` | Endpoint selector matched against the normalized request path (`path.Clean`, query string excluded). No matchers means all endpoints. Every matching rule applies. |

Endpoint matcher semantics:

- `exact: /login` matches only `/login` after path normalization.
- `prefix: /api` matches `/api` and paths beginning with `/api/`; it does not match `/apiv2`.
- `prefix: /` matches every path.
- Query strings are not part of the normalized path, so `/login?next=/` matches `exact: /login`.

Global-rule validation additionally requires the **refill window** (`capacity / refill_rate`) to be at least **10 × `sync_interval`**. For example, with `sync_interval: 1s`, capacity `100` at refill rate `100/60 ≈ 1.6667` tokens/s has a 60s refill window and is valid; the 10-token, 10-token/s burst rule has a 1s window and is valid only as `local`. An invalid global rule rejects the entire config.

### Identity keys and request extraction

- Every request with a parseable source address gets an `ip` identity key. IPv4 is keyed by address; IPv6 is keyed by /64 (`ip:2001:db8:.../64`).
- The source address is the immediate peer unless the peer is in `trusted_proxies`, in which case the right-most untrusted address in `X-Forwarded-For` is used. `X-Forwarded-For` from an untrusted peer is ignored.
- After credential validation, a `user` identity key is attached from `Authorization: Bearer <user>` and an `apikey` identity key from `X-API-Key: <api-key>`. The bundled stub validator treats a standalone API key as its own user principal, so a request with both headers produces all three identity keys. Unvalidated credentials never create buckets and consume no tokens.
- A request is checked against every applicable rule for each identity key it owns. A `user` rule does not check unauthenticated requests; an `apikey` rule does not check requests without an API key; an `ip` rule does not check allowlisted requests.
- IP allowlist matching uses the resolved source address. Allowlisting skips only rules on the `ip` identity key.

### Rule modes

| Rule mode | Behavior |
|---|---|
| `off` | No buckets and no checks. Reloading a rule to `off` or removing it prunes its buckets. |
| `shadow` | Simulates the same bucket math as enforcement: a would-be-allowed request consumes a token, a would-be-rejected request consumes none, and the request always passes. Shadow rules never reject and never contribute rate-limit headers. Would-rejections increment `ratelimit_would_reject_total{rule}` and emit sampled logs with `mode=shadow`. |
| `enforce` | Normal enforcement: all applicable buckets must have a token; rejections return 429; headers are derived from the selected bucket. |

Switching a rule from `shadow` to `enforce` carries over its simulation buckets, so enforcement starts without a reset burst. Switching to `off` drops its buckets. Rule modes are reloadable without a deploy.

### Buckets and their tokens

- Buckets are in memory per instance, keyed by `(rule, identity key)`, storing token count, capacity, refill rate, and last-refill time, with lazy refill and no timers.
- Buckets start full after a restart, rolling deploy, or eviction. A rolling deploy can therefore admit up to about `N` times a local rule's capacity during overlap.
- A new bucket for a global rule starts full and refills at the rate from the directive held for `(rule, key token)`, or the default share `1/N` if no live directive exists.
- Applying a new directive share refills the bucket at its old rate up to that moment, then switches the refill rate; the current token count is not reset.
- The bucket table is bounded by `bucket_cap`. At the cap, the least-recently-used bucket is evicted and `ratelimit_evictions_total` increments.

## Controller config

```yaml
mode: apply
listen: :9091
token: change-me
sync_interval: 1s
k_directive: 1000
share_floor: 0.1
directive_ttl_intervals: 3
ewma_intervals: 3
```

| Field | Default | Validation | Meaning |
|---|---|---|---|
| `mode` | `off` | `off`, `observe`, or `apply` | **Controller mode**. See below. |
| `listen` | `:9091` | Non-empty address; fixed at startup | gRPC listen address. `--listen` overrides at startup. |
| `token` | empty | Required (non-whitespace) unless `mode: off`; fixed at startup | Shared bearer token checked against gRPC `authorization` metadata. A missing/empty token rejects every exchange call. |
| `sync_interval` | `1s` | Positive Go duration; fixed at startup | Liveness window is 3 intervals; directive TTL and EWMA are configured in intervals of this duration. |
| `k_directive` | `1000` | Integer > 0; fixed at startup | Maximum directives returned per exchange, ordered by aggregate demand. |
| `share_floor` | `0.1` | Finite number in `[0, 1]`; fixed at startup | Share floor as a fraction of the default share `1/N`. Instances below the floor are clamped and the remainder redistributed; shares always sum to 1. |
| `directive_ttl_intervals` | `3` | Integer > 0; fixed at startup | Directive lifetime in sync intervals. After expiry the instance reverts to the default share. |
| `ewma_intervals` | `3` | Integer > 0; fixed at startup | Demand EWMA time constant in sync intervals. |

### Controller modes

| Controller mode | Behavior |
|---|---|
| `off` | Skips share computation and demand recording; returns live instance count `N` with no directives. Instances stay on default shares. |
| `observe` | Records demand, computes shares, and logs up to `k_directive` shares (`computed refill share` with rule ID, truncated key token, instance ID, share, aggregate demand, instance count), but returns no directives. Instances stay on default shares. |
| `apply` | Records demand, computes shares, and returns directives for the `k_directive` hottest identity keys by aggregate demand, including identity keys an instance has not seen. |

### Share computation

For each `(rule, key token)`, demand per instance is the EWMA-smoothed sum of allowed + rejected counts in reports, with identity keys absent from a report decaying toward zero. `D` is total demand across live instances (instances seen within 3 sync intervals). Shares are allocated proportionally with the floor `share_floor / N`, then renormalized to sum to 1; if `D` is zero every instance gets `1/N`.

## Process flags

| Binary | Flag | Default | Meaning |
|---|---|---|---|
| gateway | `--config` | `config.yaml` | Local YAML config path, polled every 2 seconds. |
| gateway | `--listen` | `:8080` | HTTP proxy listen address. |
| gateway | `--metrics-listen` | `:9090` | Prometheus `/metrics` listen address; empty disables it. |
| gateway | `--upstream` | `http://127.0.0.1:3000` | Upstream URL for allowed requests. |
| gateway | `--cluster-secret` | `RATELIMIT_CLUSTER_SECRET` | Shared cluster secret fallback when `cluster_secret` is not set in config. |
| controller | `--config` | `controller.yaml` | Local YAML config path, polled every 2 seconds for `mode` changes. |
| controller | `--listen` | empty | Startup override for config `listen`. |
| controller | `--metrics-listen` | `:9092` | Prometheus `/metrics` listen address; empty disables it. |

## Reload behavior

### Gateway

- The config file is polled every 2 seconds. A valid reload compiles and validates the whole file, then swaps rules and settings atomically as one snapshot.
- An invalid reload is rejected as a whole: no partial rules or `bucket_cap` changes apply, the last good config remains active, `ratelimit_config_reload_failures_total` increments, and an `ERROR` log is emitted with `reason=invalid_config` (or `reason=config_unavailable` when the file cannot be read).
- Missing or invalid config at startup leaves the gateway running with no rules (fail-open), `ratelimit_config_version` at `0`, and an `ERROR` log with `reason=config_unavailable` or `reason=invalid_config`. A later valid reload recovers and installs rules.
- `ratelimit_config_version` increments only when the config bytes change from the last accepted config.
- A changed valid config prunes buckets for rules that became `off` or were removed, keeps buckets for active rules (carrying shadow simulation tokens into enforce), and applies current global refill rates. `bucket_cap` and the other gateway settings take effect from the same snapshot; existing buckets above a lowered cap are trimmed on the next check.
- The controller gRPC client address and token are fixed at process start (see above). Controller `timeout`, rules, modes, allowlist, trusted proxies, logging settings, and hot-key settings are read from the active snapshot.

### Controller

- The controller polls its config file every 2 seconds. A valid reload changes **only `mode`**; `listen`, `token`, `sync_interval`, and the share-computation tunables are fixed at startup and require a restart to change.
- An invalid reload is rejected, the current mode stays active, and an `ERROR` log is emitted with `reason=invalid_config` or `reason=config_unavailable`.
- A missing or invalid config at startup leaves the controller in `off` with an error log. Because the token is fixed at startup and defaults to empty, exchange calls are rejected as unauthenticated until the controller is restarted with a valid config.
- Switching modes preserves soft state. Returning to `apply` resumes share computation from the last reports; `off` does not record demand while active.
