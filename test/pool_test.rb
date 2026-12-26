# frozen_string_literal: true

require_relative "../lib/spin_kick/pool"

url = ARGV[0] || "redis://127.0.0.1:6379/0"
$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{ok ? "" : " (expected #{expected})"}"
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
r.call("FLUSHDB")
q = SpinKick::Queue.new(r, namespace: "pool_test")
8.times { |i| q.enqueue("p-#{i}", "sleep", i.to_s) }

handler = ConcurrentHandler.new(0.04)
reg = SpinKick::Registry.new.register("sleep", handler)
pool = SpinKick::Pool.new(url, reg, concurrency: 4, namespace: "pool_test", poll_ms: 20)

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
r.close

puts $failures == 0 ? "all pool checks pass" : "#{$failures} checks failed"
exit($failures == 0 ? 0 : 1)
