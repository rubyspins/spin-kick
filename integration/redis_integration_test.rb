# frozen_string_literal: true

# End-to-end Redis integration & fault suite for SpinKick.
# Runs identically on CRuby and Spinel native (with --strict-rbs).
require_relative "../lib/spin_kick"

url = ARGV[0] || ENV.fetch("REDIS_URL")
prefix = "sk-#{Process.pid}-#{rand(1_000_000_000)}"
$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{ok ? "" : " (expected #{expected})"}"
end

class NotifyHandler
  attr_reader :seen

  def initialize
    @seen = []
  end

  def perform(job)
    @seen << "#{job.key}|#{job.payload}|#{job.attempt}|#{job.correlation_id}"
  end
end

class FlakyHandler
  def initialize
    @succeed = false
  end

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

# 10. Graceful shutdown via worker.run + SIGTERM
q.enqueue("sig-1", "notify", "term-test")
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
Process.kill("TERM", pid)
_, st = Process.wait2(pid)
check "worker exited cleanly on SIGTERM", st.success?, true
check "sig-1 completed before exit", q.counts[SpinKick::PENDING], 0

redis.close
puts $failures == 0 ? "all integration checks pass" : "#{$failures} checks failed"
exit($failures == 0 ? 0 : 1)
