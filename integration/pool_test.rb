require_relative "../lib/spin_kick/pool"

url = ARGV[0] || ENV.fetch("REDIS_URL")
prefix = "sk-#{Process.pid}-#{rand(1_000_000_000)}"
$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{" (expected #{expected})" unless ok}"
end

class ConcurrentHandler
  attr_reader :max_active, :keys

  def initialize(sleep_s)
    @sleep_s = sleep_s
    @mutex = Mutex.new
    @active = 0
    @max_active = 0
    @keys = []
  end

  def perform(job)
    @mutex.synchronize do
      @active += 1
      @max_active = @active if @active > @max_active
    end
    sleep @sleep_s
    @mutex.synchronize do
      @keys << job.key
      @active -= 1
    end
  end
end

r = SpinKick.connect(url)
q = SpinKick::Queue.new(r, namespace: "#{prefix}:pool_test")
8.times { |i| q.enqueue("p-#{i}", "sleep", i.to_s) }

handler = ConcurrentHandler.new(0.04)
reg = SpinKick::Registry.new.register("sleep", handler)
pool = SpinKick::Pool.new(url, reg, concurrency: 4, namespace: "#{prefix}:pool_test", poll_ms: 20)

t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
ran = pool.drain(20, batch_size: 1)
elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0

check "pool drained all 8 jobs", ran, 8
check "every job ran once", handler.keys.uniq.size, 8
check "handlers overlapped concurrently", handler.max_active >= 2, true
check "concurrency bounded at 4", handler.max_active <= 4, true
check "8x40ms jobs completed under 250ms", elapsed < 0.25, true

# Run + graceful stop
4.times { |i| q.enqueue("r-#{i}", "sleep", i.to_s) }
thr = Thread.new { pool.run(trap_term: false) }
deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
sleep 0.02 while handler.keys.size < 12 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
pool.stop
thr.join(2)

check "pool.run completed 4 additional jobs", handler.keys.uniq.size, 12
check "pool.run stopped cleanly", thr.alive?, false
# Exercise the actual traps. Calling stop directly would hide a trap-context mutex error.
%w[TERM INT].each do |signal|
  pid = fork do
    pool.run
    exit! 0
  end
  begin
    sleep 0.15
    Process.kill(signal, pid)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3
    until Process.waitpid(pid, Process::WNOHANG)
      raise "pool did not stop after #{signal}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      sleep 0.02
    end
    finished = true
    check "pool handles SIG#{signal}", $?.success?, true
  ensure
    if !finished && Process.waitpid(pid, Process::WNOHANG).nil?
      Process.kill("KILL", pid)
      Process.wait(pid)
    end
  end
end
# Hold five distinct leases and kill the process before any acknowledgement.
class BlockedHandler
  def perform(_job) = sleep 10
end

crash_namespace = "#{prefix}:crash"
crash_queue = SpinKick::Queue.new(r, namespace: crash_namespace)
crash_keys = %w[c-1 c-2 c-3 c-4 c-5 c-6 c-7 c-8]
crash_payloads = %w[1 2 3 4 5 6 7 8]
check "accepted crash workload", crash_queue.enqueue_many("crash", crash_keys, crash_payloads), 8
check "deduplication before crash", crash_queue.enqueue_many("crash", crash_keys, crash_payloads), 0
pid = fork do
  blocked = SpinKick::Registry.new.register("crash", BlockedHandler.new)
  SpinKick::Pool.new(url, blocked, concurrency: 5, namespace: crash_namespace, lease_ms: 1500).drain(8)
  exit! 2
end
begin
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 1
  counts = crash_queue.counts
  while counts[SpinKick::RUNNING] < 5 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    sleep 0.01
    counts = crash_queue.counts
  end
  check "five workers hold one lease each", counts[SpinKick::RUNNING], 5
  check "three jobs remain unleased", counts[SpinKick::PENDING], 3
ensure
  Process.kill("KILL", pid)
  _, crash_status = Process.wait2(pid)
end
check "pool process was killed", crash_status.termsig, 9
check "deduplication survives pool crash", crash_queue.enqueue_many("crash", crash_keys, crash_payloads), 0
sleep 1.55
recovery_handler = ConcurrentHandler.new(0.01)
recovery = SpinKick::Registry.new.register("crash", recovery_handler)
check "fresh pool recovers all jobs", SpinKick::Pool.new(url, recovery, concurrency: 5, namespace: crash_namespace).drain(8), 8
check "all recovered IDs observed once", recovery_handler.keys.sort, crash_keys
check "completed jobs remain deduplicated", crash_queue.enqueue_many("crash", crash_keys, crash_payloads), 0
check "recovery leaves zero active leases", crash_queue.counts[SpinKick::RUNNING], 0
r.close

puts $failures == 0 ? "all pool checks pass" : "#{$failures} checks failed"
exit($failures == 0 ? 0 : 1)
