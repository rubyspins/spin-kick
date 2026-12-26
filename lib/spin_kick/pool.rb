# frozen_string_literal: true

require_relative "../spin_kick"

module SpinKick
  # Bounded concurrent worker pool for CRuby. Each worker thread owns its own
  # RedisClient connection, overlapping I/O waits without sharing sockets.
  #
  #   pool = SpinKick::Pool.new(url, registry, concurrency: 10)
  #   pool.run # until SIGTERM
  class Pool
    attr_reader :concurrency

    def initialize(url, registry, concurrency: 5, namespace: "spin_kick",
                   clock: SystemClock.new, backoff: Backoff.new,
                   lease_ms: 60_000, poll_ms: 250, dedupe_ttl_ms: DEFAULT_DEDUPE_TTL_MS,
                   on_event: nil)
      raise ArgumentError, "concurrency must be at least 1" if concurrency < 1

      @url = url
      @registry = registry
      @concurrency = concurrency
      @namespace = namespace
      @clock = clock
      @backoff = backoff
      @lease_ms = lease_ms
      @poll_ms = poll_ms
      @dedupe_ttl_ms = dedupe_ttl_ms
      @on_event = on_event
      @workers = []
      @mutex = Mutex.new
      @stopping = false
    end

    def run(trap_term: true)
      @stopping = false
      # A trap cannot acquire the mutex in stop. Let the coordinator do it.
      terminate = false
      prev_term = Signal.trap("TERM") { terminate = true } if trap_term
      threads = Array.new(@concurrency) do
        Thread.new do
          redis = SpinKick.connect(@url)
          begin
            queue = Queue.new(redis, @clock, @backoff, namespace: @namespace, dedupe_ttl_ms: @dedupe_ttl_ms)
            worker = Worker.new(queue, @registry, lease_ms: @lease_ms, poll_ms: @poll_ms, on_event: @on_event)
            @mutex.synchronize do
              @workers << worker
              worker.stop if @stopping
            end
            worker.run(trap_term: false)
          ensure
            redis.close
          end
        end
      end
      begin
        while threads.all?(&:alive?)
          break if terminate || @stopping
          sleep 0.02
        end
      ensure
        stop
        threads.each do |thread|
          thread.join
        rescue StandardError
          # Join siblings before re-raising the original error through Thread#value.
          next
        end
      end
      threads.each(&:value)
      nil
    ensure
      Signal.trap("TERM", prev_term) if trap_term
      @mutex.synchronize { @workers.clear }
    end

    def drain(limit = 1000, batch_size: 1)
      raise ArgumentError, "batch_size must be positive" if batch_size < 1
      return 0 if limit <= 0

      remaining = limit
      ran = 0
      threads = Array.new(@concurrency) do
        Thread.new do
          redis = SpinKick.connect(@url)
          begin
            queue = Queue.new(redis, @clock, @backoff, namespace: @namespace, dedupe_ttl_ms: @dedupe_ttl_ms)
            loop do
              want = @mutex.synchronize do
                break 0 if remaining <= 0 || @stopping
                take = remaining < batch_size ? remaining : batch_size
                remaining -= take
                take
              end
              break if want == 0

              jobs = queue.claim_batch(want, @lease_ms)
              if jobs.empty?
                @mutex.synchronize { remaining += want }
                break
              end
              if jobs.length < want
                @mutex.synchronize { remaining += (want - jobs.length) }
              end

              done_batch = []
              jobs.each do |job|
                handler = @registry[job.handler]
                if handler.nil?
                  queue.record_failure(job, "no handler registered for #{job.handler}", kind: "no handler")
                  next
                end
                begin
                  handler.perform(job)
                  done_batch << job
                rescue Permanent => e
                  queue.record_failure(job, "#{e.class.name}: #{e.message}", permanent: true, kind: e.class.name)
                rescue RetryLater => e
                  queue.record_failure(job, "#{e.class.name}: #{e.message}", delay_ms: e.delay_ms, kind: e.class.name)
                rescue StandardError => e
                  queue.record_failure(job, "#{e.class.name}: #{e.message}", kind: e.class.name)
                end
              end
              queue.finish_many(done_batch) unless done_batch.empty?
              @mutex.synchronize { ran += jobs.length }
            end
          ensure
            redis.close
          end
        end
      end
      threads.each(&:join)
      ran
    end

    def stop
      @mutex.synchronize do
        @stopping = true
        @workers.each(&:stop)
      end
      true
    end
  end
end
