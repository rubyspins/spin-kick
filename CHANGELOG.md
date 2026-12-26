# Changelog

## 0.1.0 (Unreleased)

- Zero-dependency RESP2 `SpinKick::RedisClient` verified on CRuby and Spinel native
  (TCP, pipelining, `EVALSHA`, blocking reads, reconnect, graceful close). Unsupported TLS and named ACL URLs raise before connecting.
- Reliable at-least-once `SpinKick::Queue` and `SpinKick::Worker` using Redis Lists,
  atomic Lua scripts, active lease ZSET, fencing claim tokens, bounded exponential backoff,
  keyed deduplication (`dedupe_ttl_ms`), and exhausted failure retention.
- `Worker#run` and `#drain` can finish a successful job and claim one more in a
  single round trip. `Queue#finish_and_claim` checks the previous lease token first.
- Single-job claims reuse RESP request bytes and decode one bulk reply. Claims
  skip delayed and lease scans when both sets are empty.
- `enqueue_many` writes up to 500 jobs per Lua call. Redis 8 uses exact dedupe
  reservations with per-field expiry. Older Redis versions use expiring keys.
- Jobs with the default retry policy defer separate attempt metadata until claim.
- Optional `SpinKick::Pool` (`require "spin_kick/pool"`) for bounded multi-threaded CRuby
  concurrency with one Redis connection per worker. Pool drains claim one job at a time
  by default so waiting jobs do not consume their leases.
- Hand-written RBS signatures in `sig/spin_kick.rbs` and shared handler example for
  `spin-jobs` and `spin-kick`.
