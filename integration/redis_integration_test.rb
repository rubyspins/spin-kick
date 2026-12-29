# End-to-end Redis integration & fault suite for SpinKick.
# Runs identically on CRuby and Spinel native (with --strict-rbs).
require_relative "../lib/spin_kick"

url = ARGV[0] || ENV.fetch("REDIS_URL")
prefix = "sk-#{Process.pid}-#{rand(1_000_000_000)}"
$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{" (expected #{expected})" unless ok}"
end

class NotifyHandler
  attr_reader :seen

  def initialize = @seen = []

  def perform(job) = @seen << "#{job.key}|#{job.payload}|#{job.attempt}|#{job.correlation_id}"
end

class FlakyHandler
  def initialize = @succeed = false

  def succeed! = @succeed = true

  def perform(_job)
    raise ArgumentError, "provider 503 for user@secret.test" unless @succeed
  end
end

class PermanentHandler
  def perform(_job) = raise(SpinKick::Permanent, "invalid recipient")
end

class RetryLaterHandler
  def perform(_job) = raise(SpinKick::RetryLater.new("rate limited", 4500))
end

redis = SpinKick.connect(url)

check "loads without spinoff", defined?(Spinoff).nil?, true

clock = SpinKick::ManualClock.new(1_800_000_000_000)
q = SpinKick::Queue.new(redis, clock, SpinKick::Backoff.new(1000, 10_000), namespace: "#{prefix}:sk_test", dedupe_ttl_ms: 60_000)

# 1. Enqueue + key deduplication + correlation ID
id1 = q.enqueue("notif-1", "notify", '{"user":1}', correlation_id: "req-101")
dup_id = q.enqueue("notif-1", "notify", '{"user":1}')
check "enqueue returns id", !id1.nil?, true
check "duplicate key returns nil", dup_id.nil?, true

# 2. Dispatch to handler + acknowledge
notify = NotifyHandler.new
flaky = FlakyHandler.new
reg = SpinKick::Registry.new
  .register("notify", notify)
  .register("flaky", flaky)
  .register("perm", PermanentHandler.new)
  .register("later", RetryLaterHandler.new)

events = []
worker = SpinKick::Worker.new(q, reg, lease_ms: 5000, poll_ms: 50, on_event: ->(ev, job, detail) { events << "#{ev}:#{job.key}:#{detail}" })
check "work_once completes notification", worker.work_once, :done
check "handler received payload and correlation_id", notify.seen[0], 'notif-1|{"user":1}|1|req-101'
check "events recorded", events.join(","), "start:notif-1:,done:notif-1:"
check "work_once idle when empty", worker.work_once, :idle

# 3. Transient failure + bounded backoff + retry + redacted error
flaky_id = q.enqueue("flaky-1", "flaky", "secret-body", max_attempts: 3)
check "flaky attempt 1 schedules retry", worker.work_once, :retry
check "not due before backoff", worker.work_once, :idle
info_redacted = q.info(flaky_id)
check "redacted payload", info_redacted.payload, "[redacted 11 bytes]"
check "redacted error shows class only", info_redacted.last_error, "ArgumentError"
check "revealed error shows full message", q.info(flaky_id, reveal: true).last_error.include?("provider 503"), true
clock.advance(1000)
flaky.succeed!
check "flaky attempt 2 succeeds after backoff", worker.work_once, :done

# 4. RetryLater respects custom delay > backoff
q.enqueue("later-1", "later", "x", max_attempts: 3)
check "retry_later returns retry", worker.work_once, :retry
clock.advance(2000)
check "still not due at 2000ms", worker.work_once, :idle
clock.advance(2500)
check "due at 4500ms", worker.work_once, :retry

# 5. Exhausted / Permanent failure retained for operator inspection + retry_failed + dismiss
perm_id = q.enqueue("perm-1", "perm", "bad-payload", max_attempts: 5)
check "permanent fails immediately", worker.work_once, :failed
failed_list = q.list(SpinKick::FAILED)
check "failed job retained in list", failed_list.length, 1
check "failed job key", failed_list[0].key, "perm-1"
check "retry_failed moves job back to pending", q.retry_failed(perm_id), true
check "retried permanent fails again", worker.work_once, :failed
check "dismiss removes failed job", q.dismiss(perm_id, "checked"), true
check "failed list empty after dismiss", q.list(SpinKick::FAILED).length, 0

# 6. Paused worker / lease expiry / stale ack & stale failure rejection
q.enqueue("crash-1", "notify", "hello", max_attempts: 3)
stale_job = q.claim(1000)
check "claimed crash-1 attempt 1", "#{stale_job.key}:#{stale_job.attempt}", "crash-1:1"
check "not claimable before lease expires", q.claim(1000).nil?, true
clock.advance(1001)
fresh_job = q.claim(1000)
check "reclaimed crash-1 attempt 2 after lease expiry", "#{fresh_job.key}:#{fresh_job.attempt}", "crash-1:2"
check "stale finish rejected", q.finish(stale_job), false
check "stale record_failure rejected", q.record_failure(stale_job, "late err"), false
check "fresh finish accepted", q.finish(fresh_job), true

# 7. Lease expiry after last attempt transitions directly to failed
last_id = q.enqueue("expire-final", "notify", "p", max_attempts: 1)
claimed_last = q.claim(500)
check "claimed expire-final", claimed_last.key, "expire-final"
clock.advance(501)
check "no job claimed when expired lease exhausted", q.claim(500).nil?, true
check "exhausted expired job moved to failed", q.info(last_id).state, SpinKick::FAILED

# 8. Batch enqueue + batch claim + batch finish
added = q.enqueue_many("notify", %w[b-1 b-2 b-3 b-4], %w[p1 p2 p3 p4])
check "enqueue_many added 4", added, 4
added_dup = q.enqueue_many("notify", %w[b-2 b-5], %w[p2 p5])
check "enqueue_many skipped duplicate key", added_dup, 1
batch = q.claim_batch(3, 5000)
check "claim_batch returns 3", batch.length, 3
fin = q.finish_many(batch)
check "finish_many all true", fin.all?, true
check "drain finishes remaining 2", worker.drain(10), 2

# Compact pending metadata, old records, bounded bulk calls and fused claims.
fast = SpinKick::Queue.new(redis, clock, namespace: "#{prefix}:fast")
due = clock.now_ms + 300
delayed = fast.enqueue("delayed", "notify", "x", run_at_ms: due)
check "pending due time", fast.info(delayed).run_at, due
check "delayed stays pending", fast.claim(100).nil?, true
clock.advance(300)
first = fast.claim(100)
check "running due time", fast.info(delayed).run_at, due
check "running max attempts", fast.info(delayed).max_attempts, 5
clock.advance(101)
replacement = fast.claim(100)
fast.enqueue("next", "notify", "x")
check "stale fused finish claims nothing", fast.finish_and_claim(first, 100).nil?, true
check "newer lease kept", fast.counts[SpinKick::RUNNING], 1
next_job = fast.finish_and_claim(replacement, 100)
check "fused claim next", next_job.key, "next"
check "fused ack counted once", fast.counts[SpinKick::DONE], 1
clock.advance(101)
rescued = fast.claim(1000)
check "lost fused reply recoverable", rescued.attempt, 2
check "old fused token fenced", fast.finish(next_job), false
fast.finish(rescued)

keys = []
values = []
500.times do |i|
  keys << "key-#{i}"
  values << "data-#{i}"
end
keys << "key-0"
values << "ignored"
check "duplicate in final one-item chunk", fast.enqueue_many("notify", keys, values), 500
fast_worker = SpinKick::Worker.new(fast, reg)
check "drain respects limit", fast_worker.drain(499), 499
check "no extra lease at limit", fast.counts[SpinKick::RUNNING], 0
last = fast.claim(500)
check "FIFO across bulk", last.key, "key-499"
fast.finish(last)
check "duplicate within a chunk", fast.enqueue_many("notify", %w[x x], ["日\x00", "ignored"], max_attempts: 1, correlation_id: "req.2"), 1
single = fast.claim(10)
check "binary byte length", single.payload.bytesize, 4
check "bulk correlation", single.correlation_id, "req.2"
check "bulk custom attempts", fast.record_failure(single, "fail"), SpinKick::FAILED
check "disabled dedupe", fast.enqueue_many("notify", %w[y y], %w[1 2], dedupe_ttl_ms: 0), 2
check "fused drain until empty", fast_worker.drain(10), 2
check "done after empty fused claim", fast.counts[SpinKick::DONE], 504

# Reservations must survive completion, keep each TTL, and honor older writers.
dedup = SpinKick::Queue.new(redis, clock, namespace: "#{prefix}:dedup")
redis.call("SET", "#{prefix}:dedup:k:legacy", "old-id", "PX", "60000")
check "legacy key blocks single enqueue", dedup.enqueue("legacy", "notify", "x").nil?, true
check "legacy and repeated keys skipped", dedup.enqueue_many("notify", %w[legacy left left right], %w[0 1 2 3]), 2
check "mixed duplicates accept only new fields", dedup.enqueue_many("notify", %w[left fresh right], %w[1 2 3]), 1
unique_jobs = dedup.claim_batch(3, 100)
check "FIFO with duplicates", unique_jobs.map(&:key).join(","), "left,right,fresh"
check "accepted jobs finish", dedup.finish_many(unique_jobs).all?, true
check "completion preserves dedupe", dedup.enqueue("left", "notify", "x").nil?, true
check "short-TTL job accepted", dedup.enqueue_many("notify", %w[short long], %w[a b], dedupe_ttl_ms: 2000), 2
check "longer reservation accepted", !dedup.enqueue("longer", "notify", "c", dedupe_ttl_ms: 60_000).nil?, true
check "second lease still blocked", dedup.enqueue("short", "notify", "x").nil?, true
deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5
reopened = nil
while reopened.nil? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
  sleep 0.025
  reopened = dedup.enqueue("short", "notify", "after expiry")
end
check "short key accepted after expiry", !reopened.nil?, true
check "different TTL unaffected by expiry", dedup.enqueue("longer", "notify", "x").nil?, true

class StopHandler
  def initialize(worker) = @worker = worker
  def perform(_job) = @worker.stop
end
stop_registry = SpinKick::Registry.new
stopping = SpinKick::Worker.new(fast, stop_registry)
stop_registry.register("stop", StopHandler.new(stopping))
fast.enqueue_many("stop", %w[stop-1 stop-2], ["", ""])
check "stop finishes current job only", stopping.drain(2), 1
check "stop leaves next job ready", fast.counts[SpinKick::PENDING], 1
check "stop leaves no lease", fast.counts[SpinKick::RUNNING], 0

# Claiming through a ready backlog must still recover leases and promote due jobs.
busy = SpinKick::Queue.new(redis, clock, namespace: "#{prefix}:busy")
busy.enqueue("abandoned", "notify", "old")
abandoned = busy.claim(20)
busy.enqueue("first", "notify", "first")
busy.enqueue("ready", "notify", "前\nafter\x00")
current = busy.claim(1000)
busy.enqueue("scheduled", "notify", "later", run_at_ms: clock.now_ms + 21)
clock.advance(21)
recovered_busy = busy.finish_and_claim(current, 1000)
check "expired lease recovered ahead of ready work", recovered_busy.key, "abandoned"
check "recovery advances attempt", recovered_busy.attempt, 2
check "due job promoted while backlog existed", redis.call("ZCARD", "#{prefix}:busy:delayed"), 0
check "busy stale completion rejected", busy.finish(abandoned), false
ready_busy = busy.finish_and_claim(recovered_busy, 1000)
check "packed reply preserves newline and binary payload", ready_busy.payload.bytes, [229, 137, 141, 10, 97, 102, 116, 101, 114, 0]
scheduled_busy = busy.finish_and_claim(ready_busy, 1000)
check "promoted job runs after ready work", scheduled_busy.key, "scheduled"
check "last acknowledgement returns idle", busy.finish_and_claim(scheduled_busy, 1000).nil?, true
check "busy dedupe still holds after completion", busy.enqueue("ready", "notify", "dup").nil?, true

# A process can die after Redis finishes one job and leases the next.
handoff = SpinKick::Queue.new(redis, clock, namespace: "#{prefix}:handoff")
handoff.enqueue_many("notify", %w[left right], %w[a b])
pid = fork do
  child = SpinKick::Queue.new(SpinKick.connect(url), clock, namespace: "#{prefix}:handoff")
  left = child.claim(500)
  right = child.finish_and_claim(left, 500)
  exit!(2) unless right.key == "right"
  Process.kill("KILL", Process.pid)
  exit!(3)
end
_, status = Process.wait2(pid)
check "worker killed during handoff", status.termsig, 9
check "previous job stays done", handoff.counts[SpinKick::DONE], 1
check "next lease held", handoff.claim(500).nil?, true
clock.advance(501)
right = handoff.claim(500)
check "only the abandoned job retries", "#{right.key}:#{right.attempt}", "right:2"
check "reclaimed job finishes", handoff.finish(right), true

# Read a pending record written by the previous release candidate.
legacy = SpinKick::Queue.new(redis, clock, namespace: "#{prefix}:legacy")
redis.call("HSET", "#{prefix}:legacy:jobs", "1", SpinKick::Codec.pack(["old", "notify", "payload", "1", nil]))
redis.call("HSET", "#{prefix}:legacy:meta", "1", "0:5:12345")
redis.call("LPUSH", "#{prefix}:legacy:ready", "1")
check "legacy due time", legacy.info("1").run_at, 12_345
old = legacy.claim(500)
check "legacy payload", old.payload, "payload"
check "legacy job finishes", legacy.finish(old), true

# 9. Lost connection during ack recovers cleanly without losing job
q.enqueue("drop-1", "notify", "after-drop", max_attempts: 3)
dropped_job = q.claim(1000)
killer = SpinKick.connect(url)
killer.call("CLIENT", "KILL", "ID", redis.call("CLIENT", "ID").to_s)
dropped_err = false
begin
  q.finish(dropped_job)
rescue SpinKick::ConnectionError
  dropped_err = true
end
check "lost connection raises ConnectionError", dropped_err, true
redis.reconnect!
q.reset_scripts!
clock.advance(1001)
recovered = q.claim(1000)
check "recovered dropped job after reconnect", recovered.key, "drop-1"
check "finished recovered job", q.finish(recovered), true
killer.close

# 9b. enqueue_if: the marker and the job move together, once
iq = SpinKick::Queue.new(redis, clock, SpinKick::Backoff.new, namespace: "#{prefix}:if", dedupe_ttl_ms: 60_000)
marker = "#{prefix}:marker"
check "enqueue_if from an unset marker", iq.enqueue_if(marker, "", "1", "slot-0", "notify", "p0", correlation_id: "req-if").nil?, false
check "marker moved", redis.call("GET", marker), "1"
check "enqueue_if from an old value", iq.enqueue_if(marker, "", "9", "slot-9", "notify", "p9"), false
check "it moved and enqueued nothing", "#{redis.call("GET", marker)} #{iq.counts[SpinKick::PENDING]}", "1 1"
check "a duplicate key moves the marker", iq.enqueue_if(marker, "1", "2", "slot-0", "notify", "p0").inspect, "nil"
iq.enqueue_if(marker, "2", "3", "slot-1", "notify", "p1", run_at_ms: clock.now_ms + 500, max_attempts: 2)
check "marker after both", redis.call("GET", marker), "3"
first = iq.claim(1000)
check "its job", "#{first.key}|#{first.payload}|#{first.correlation_id}", "slot-0|p0|req-if"
check "a later one waits", iq.claim(1000).nil?, true
clock.advance(500)
later = iq.claim(1000)
check "then is claimed", "#{later.key}|#{iq.info(later.id).max_attempts}", "slot-1|2"
redis.call("SCRIPT", "FLUSH")
check "after a script flush", iq.enqueue_if(marker, "3", "4", "slot-2", "notify", "p2").nil?, false
racers = Array.new(2) do
  fork do
    r_redis = SpinKick.connect(url)
    r_q = SpinKick::Queue.new(r_redis, SpinKick::ManualClock.new(clock.now_ms), namespace: "#{prefix}:race")
    100.times { |i| r_q.enqueue_if("#{prefix}:race-marker", i.zero? ? "" : i.to_s, (i + 1).to_s, "race-#{i}-#{Process.pid}", "notify", "") }
    r_redis.close
    exit!(0)
  end
end
racers.each { |racer| Process.wait(racer) }
raced = SpinKick::Queue.new(redis, clock, namespace: "#{prefix}:race")
check "two processes racing 100 moves enqueue 100 jobs", raced.counts[SpinKick::PENDING], 100
check "the raced marker", redis.call("GET", "#{prefix}:race-marker"), "100"

# 10. Graceful shutdown via worker.run + SIGTERM, and + Ctrl-C
%w[TERM INT].each do |signal|
  q.enqueue("sig-#{signal}", "notify", "term-test")
  pid = fork do
    w_redis = SpinKick.connect(url)
    w_q = SpinKick::Queue.new(w_redis, SpinKick::ManualClock.new(clock.now_ms + 10_000), namespace: "#{prefix}:sk_test")
    w_reg = SpinKick::Registry.new.register("notify", NotifyHandler.new)
    w = SpinKick::Worker.new(w_q, w_reg, poll_ms: 50)
    w.run(trap_term: true)
    w_redis.close
    exit!(0)
  end
  sleep 0.2
  Process.kill(signal, pid)
  _, st = Process.wait2(pid)
  check "worker exited cleanly on SIG#{signal}", st.success?, true
  check "sig-#{signal} completed before exit", q.counts[SpinKick::PENDING], 0
end

redis.close
puts $failures == 0 ? "all integration checks pass" : "#{$failures} checks failed"
exit($failures == 0 ? 0 : 1)
