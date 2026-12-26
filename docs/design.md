# SpinKick Redis Design Decision

## Queue operations

The worker combines a fenced acknowledgement and one claim inside Lua. A token
mismatch leaves the next job ready. If a reply is lost after execution, the
next lease expires normally. Handlers still need idempotent side effects.

Single-job claims reuse the encoded request header and return one binary-safe
bulk response. The claim script checks delayed and active keys after the
acknowledgement. It scans when either key exists, including during a drain.
The Redis job, retry, and deduplication records use the same formats.

The pool shares a registry across native Spinel threads and connects each
worker separately. A bounded drain reserves execution slots in memory. A
worker leases its next job only as the previous job is acknowledged. When
a pool process dies, a replacement can reclaim its leases after they expire.

Bulk writes reserve IDs once per chunk and add accepted IDs in FIFO order.
Redis 8 first checks legacy reservation keys, then uses
[`HSETEX FNX PX`](https://redis.io/docs/latest/commands/hsetex/) to reserve exact
keys in one hash with independent expiry. If any candidate already exists, it
tries the remaining candidates individually. Older Redis uses `SET NX PX`. For the default five
attempts, the due time is a sixth payload field until claim creates the metadata
entry. Existing five-field jobs retain their separate metadata.

## 500,000-job native pool benchmark

Median drain throughput over three rounds on an 8-vCPU Vultr host with
Redis 8.12.2 and AOF fsync every second. Workers and Redis shared four cores.

| Workers per system | Native SpinKick jobs/s | Sidekiq OSS jobs/s |
| ---: | ---: | ---: |
| 1 | 14,607 | 16,753 |
| 5 | 29,258 | 17,457 |

All runs completed every job. SpinKick used one job per lease and default
24-hour deduplication. In a separate kill test, five workers held five leases,
three jobs stayed ready, and a replacement pool completed all eight. Redis
rejected duplicate submissions after the crash and after completion.
[Benchmark setup and raw results](https://github.com/rubyspins/benchmarks/pull/3)

## Native Spinel Redis Client Verification

Before selecting a queue design, we verified a zero-dependency pure-Ruby RESP2 TCP client
(`lib/spin_kick/redis.rb`, using stdlib `socket` only — no `redis` gem and no `spin-off`)
on both CRuby 4.0.10 and Spinel native (`2026.12.22.1`, `--strict-require`):

- TCP connection (`TCPSocket` + `TCP_NODELAY`): passed on both runtimes.
- Binary-safe RESP2 commands, pipelining, and Lua `EVALSHA` / `SCRIPT LOAD`: passed on both runtimes.
- Blocking reads (`BLMOVE` / `BLPOP` immediate wake-up and clean timeout): passed on both runtimes.
- Disconnect detection (`CLIENT KILL`) and `reconnect!`: passed on both runtimes.
- Graceful `close` / shutdown: passed on both runtimes.
- Output parity: CRuby and native Spinel outputs matched byte for byte (`integration/redis_client_test.rb`).

## Lists vs. Streams Comparison

Both designs were tested behind `bench/design_comparison.rb` against Redis 8.12.2
(`appendonly yes`, `appendfsync everysec`, 5,000 jobs) on CRuby and Spinel native:

| Metric | Design A: Lists + Atomic Lua + Active Lease ZSET | Design B: Streams + `XAUTOCLAIM` + Lua Token Guard |
| --- | ---: | ---: |
| CRuby drain (batch=16) | **39,143 j/s** | 14,584 j/s |
| Spinel native drain (batch=16) | **51,408 j/s** | 16,872 j/s |
| Spinel native drain (batch=1) | **11,874 j/s** | 6,806 j/s |
| Spinel native enqueue (pipelined) | 89,287–111,284 j/s | 144,159 j/s |
| Redis peak memory delta (5,000 jobs) | 803–872 KB | 676–753 KB |
| Stale ack rejected after lease takeover | Yes (single atomic Lua check) | Yes only with extra external token Hash + extra round-trip per entry |
| Disconnect before acknowledgement | Recovered | Not tested |
| Idle recovery (no new enqueues) | Yes (`ZRANGEBYSCORE active -inf now`) | Yes (`XAUTOCLAIM`) |

## Selection: Design A (Lists + Atomic Lua + Active Lease ZSET)

We selected **Design A** and rejected **Design B (Redis Streams)** for three reasons:

1. **Drain throughput (1.7x–3.0x faster).** Design A claims, increments attempts, assigns a
   fencing claim token, and records the lease deadline in a single atomic Lua script. Design B
   requires `XREADGROUP` / `XAUTOCLAIM` plus a separate claim-token write because raw `XACK`
   does not verify which consumer currently owns the PEL entry — a paused original worker calling
   plain `XACK` would silently acknowledge a newer worker's active attempt.
2. **Native delayed retries and deterministic clocks.** Streams have no delayed-delivery primitive;
   exponential backoff retries would still require an external delayed ZSET and re-`XADD`ing jobs
   under new stream IDs. Design A uses one `delayed` ZSET and accepts `now_ms` explicitly, enabling
   deterministic `ManualClock` testing for retries, leases, and stale-claim rejection.
3. **Lower operational complexity.** Streams require consumer group lifecycle management,
   stale consumer pruning (`XGROUP DELCONSUMER`), `XDEL` tombstone trimming, and an external
   fencing-token Hash anyway. Design A keeps all state in plain Lists, ZSETs, and Hashes with
   explicit bounded TTLs for deduplication keys.
