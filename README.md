# SpinKick

Reliable Redis background jobs for CRuby and native [Spinel](https://github.com/rubyspins/spinel)
binaries. No runtime gem dependencies.

Install with `gem install spin-kick`. The release is tested with Redis 7 and 8.

```ruby
# Gemfile: gem "spin-kick"
require "spin_kick"

url = ENV.fetch("REDIS_URL", "redis://127.0.0.1:6379/0")
redis = SpinKick.connect(url)
jobs = SpinKick::Queue.new(redis)

# Enqueue a keyed notification (deduplicated for dedupe_ttl_ms, default 24 hours):
jobs.enqueue("order-42-notify", "notify", '{"order":42}', correlation_id: "req-42")

# Worker process (or SpinKick::Pool for concurrent threads):
class NotifyHandler
  def perform(job)
    # Same perform(job) and job.payload convention as SpinJobs
    puts "#{job.key}: #{job.payload}"
  end
end

registry = SpinKick::Registry.new.register("notify", NotifyHandler.new)
SpinKick::Worker.new(SpinKick::Queue.new(SpinKick.connect(url)), registry).run # until SIGTERM or Ctrl-C
```

The pool runs on CRuby and native Spinel. Each worker has its own Redis
connection. Register handlers before starting the pool and synchronize any
mutable state they share.

```ruby
require "spin_kick/pool"

pool = SpinKick::Pool.new(url, registry, concurrency: 10)
pool.run # until SIGTERM or Ctrl-C
```

See [`examples/shared_handler.rb`](examples/shared_handler.rb) for a single handler class
running unchanged on both `spin-jobs` and `spin-kick`.

## Throughput

`jobs.enqueue_many("notify", keys, payloads)` returns the number accepted.
Keys and payloads must be parallel arrays of strings. Each group of up to 500
jobs runs in one Lua call. Earlier groups can succeed before a disconnect.
Redis 8 stores reservations as individually expiring hash fields. Older Redis
versions use one expiring key per reservation.

When upgrading producers on Redis 8, stop all older producers for the namespace
before enabling this version. The new version honors their existing reservations.
Older producers cannot read the new reservations. Resume an older producer only
after all hash-field reservations for the namespace have expired.

`Worker#run` and `#drain` acknowledge a success and claim the next job in one
Redis call. Single-job claims reuse the fixed request bytes and return a compact
reply. Each worker leases at most one job at a time. An `on_event`
callback keeps the two calls separate so it can stop the worker after a success.
`work_once` never claims a second job.

`queue.enqueue_if(marker, from, to, key, handler, payload)` enqueues only while the Redis string
`marker` holds `from` (`""` when it isn't set), and moves it to `to` in the same Lua call. It
returns `false` when the marker holds something else. Use it to keep a producer's progress.

For custom loops, `queue.finish_and_claim(job, lease_ms)` returns the next job
or nil if there is no due work or the old token was stale. Use `finish` when
you need the acknowledgement result separately.

## Guarantees and limits

- **Connection.** Use `redis://` on a trusted network. The built-in client supports the
  default Redis user only. It rejects `rediss://` because it does not implement TLS.
- **At-least-once delivery by default.** Claiming atomically moves a job to an active lease
  ZSET with a unique fencing token (`EVALSHA`). If a worker dies or outlives `lease_ms`
  (default 60 s), another worker automatically reclaims it (both under load and when idle).
- **Stale acknowledgements are rejected.** A paused or slow worker whose lease was taken over
  can never acknowledge or fail the newer attempt.
- **Direct Redis enqueue is not SQL-transactional.** Unlike `spin-jobs`, enqueueing directly to
  Redis does not roll back with an application SQL transaction. Handlers must tolerate retries
  and guard external side effects using `job.key` or provider idempotency keys.
- **Key deduplication window.** Keys stay unique in Redis for `dedupe_ttl_ms` (default 24 hours,
  `86_400_000` ms, configurable per queue or per `enqueue` call). After the TTL expires, the
  same key may be enqueued again.
- **Redis durability.** At-least-once recovery assumes Redis retains the data (for example with
  `appendonly yes`).
- **Private errors and payloads.** `info` and `list` redact payloads and show only the exception
  class unless `reveal: true`.

## Design

SpinKick uses **Redis Lists + atomic Lua (`EVALSHA`) + active lease ZSET + fencing tokens**
rather than Redis Streams. See [`docs/design.md`](docs/design.md) for the CRuby and Spinel
native comparison measurements and why Streams lost.

## Operating

`Queue#counts`, `#info(id, reveal: false)`, `#list(state, limit = 50, reveal: false)`,
`#retry_failed(id)`, and `#dismiss(id, note)`.

## Verify

```sh
rbs -I sig validate
ruby -I lib test/spin_kick_test.rb
# Use a disposable Redis instance. Each test writes its own keys.
export REDIS_URL=redis://127.0.0.1:6379/0
ruby integration/redis_client_test.rb
ruby integration/redis_integration_test.rb
ruby integration/pool_test.rb
```

## License

MIT
