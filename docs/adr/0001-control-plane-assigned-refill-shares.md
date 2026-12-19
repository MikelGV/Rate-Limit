# Token buckets with control-plane-assigned refill shares

Global and local rate limiting enforce in-memory token buckets locally on each gateway instance instead of centralizing counters or using probabilistic drops. For `global` rules the controller observes hot-key demand reports and assigns each instance a share of the rule's refill rate, while every instance keeps the full burst capacity C; we accept a post-idle burst of up to about N × C in exchange for not rejecting legitimate bursts under uneven load, and retain drop-by-ratio as the documented off-ramp if evaluation criteria fail. This follows Uber GRL's local-enforcement/control-plane shape but deliberately tests token buckets, which Uber moved away from, because deterministic `Retry-After`/`Remaining`/`Reset` values and hard brute-force caps are requirements here.

## Considered Options

- Central store (e.g., Redis) for exact global limits: rejected because it puts a network hop and hard dependency on the request path.
- Control-plane drop-by-ratio (Uber GRL's final design): kept only as the off-ramp; probabilistic drops give no deterministic headers or burst capacity.
- Splitting capacity as well as refill rate: rejected because uneven request placement rejects legitimate bursts.
- Periodic counter sync or token leases: rejected for stale state and central-store dependency.

## Consequences

- Global-rule accuracy depends on report/directive sync and degrades to default shares `1/N` when the controller is unavailable.
- A client idle long enough to fill buckets can burst up to about N × capacity across instances; this is measured in M5.
- The controller protocol stays off the request path; local enforcement never blocks on the network.
