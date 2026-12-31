# Changelog

## 0.2.1 (2026-12-31)

- The gem's files have no `# frozen_string_literal: true`: run Ruby with `--enable-frozen-string-literal` to freeze string literals, as Spinel does.

## 0.2.0 (2026-12-29)

- Needs Ruby 3.4 or later. Ruby 3.2 has reached the end of its life, and 3.3 does in March 2027.
- `Queue#enqueue_if(marker, from, to, key, handler, payload)` moves a Redis string and enqueues a job in one atomic step,
  for schedulers and outboxes that keep their progress in Redis.
- `lib/spin_kick/codec.rb` says `# strict: true`, and `.strict_todo.yml` keeps the other files from getting slower. The gem's behavior does not change.

## 0.1.2 (2026-12-29)

- Ctrl-C stops a worker or a pool like SIGTERM: running jobs finish. A second Ctrl-C quits at once.

## 0.1.1 (2026-12-28)

- The code is formatted with [spin-lint](https://github.com/rubyspins/spin-lint). The gem's behavior does not change.

## 0.1.0 (2026-12-26)

Initial release.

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
- Optional `SpinKick::Pool` (`require "spin_kick/pool"`) for bounded concurrency on CRuby
  and native Spinel. Each worker owns its Redis connection. Pool drains use
  single-job handoffs by default.
- Hand-written RBS signatures in `sig/spin_kick.rbs` and shared handler example for
  `spin-jobs` and `spin-kick`.
