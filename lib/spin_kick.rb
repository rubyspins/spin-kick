# frozen_string_literal: true

# SpinKick: reliable Redis background jobs for CRuby and Spinel.
# Zero dependency on spin-off or third-party Redis gems.
#
#   redis = SpinKick.connect(ENV.fetch("REDIS_URL", "redis://127.0.0.1:6379/0"))
#   jobs = SpinKick::Queue.new(redis)
#   jobs.enqueue("order-42-notify", "notify", '{"order":42}')
#
#   registry = SpinKick::Registry.new.register("notify", NotifyHandler.new)
#   SpinKick::Worker.new(SpinKick::Queue.new(SpinKick.connect(url)), registry).run
#
# Delivery is at least once by default (Lists + atomic Lua + active lease ZSET +
# fencing claim tokens). Direct Redis enqueue does not participate in an app's SQL
# transaction; handlers must tolerate retries.

require_relative "spin_kick/version"
require_relative "spin_kick/codec"
require_relative "spin_kick/redis"

module SpinKick
  PENDING = "pending"
  RUNNING = "running"
  DONE = "done"
  FAILED = "failed"
  DEFAULT_DEDUPE_TTL_MS = 86_400_000 # 24 hours

  @init_count = (@init_count || 0) + 1

  def self.init_count = @init_count

  def self.connect(url = "redis://127.0.0.1:6379/0") = RedisClient.new(url).connect

  class SystemClock
    def now_ms = Process.clock_gettime(Process::CLOCK_REALTIME, :millisecond)
  end

  class ManualClock
    def initialize(now_ms) = @now = now_ms
    def now_ms = @now
    def advance(ms) = @now += ms
  end

  # Exponential retry backoff: base * 2^(attempt - 1), capped.
  class Backoff
    def initialize(base_ms = 1000, cap_ms = 300_000)
      @base = base_ms
      @cap = cap_ms
    end

    def delay_ms(attempt)
      delay = @base
      (attempt - 1).times do
        delay *= 2
        break if delay >= @cap
      end
      delay < @cap ? delay : @cap
    end
  end

  # One claimed job, matching SpinJobs::Job so handlers with perform(job) work identically.
  class Job
    attr_reader :id, :key, :handler, :payload, :version, :attempt, :token, :correlation_id, :attempt_id

    def initialize(id, key, handler, payload, version, attempt, token, correlation_id = nil)
      @id = id
      @key = key
      @handler = handler
      @payload = payload
      @version = version
      @attempt = attempt
      @token = token
      @correlation_id = correlation_id
      @attempt_id = "#{id}:#{attempt}"
    end
  end

  # Operator view of a job. Payload and raw error message are redacted unless reveal: true.
  class Info
    attr_reader :id, :key, :handler, :state, :attempts, :max_attempts, :run_at, :last_error, :payload, :correlation_id

    def initialize(id, key, handler, state, attempts, max_attempts, run_at, last_error, last_error_kind, payload, correlation_id, reveal)
      @id = id
      @key = key
      @handler = handler
      @state = state
      @attempts = attempts
      @max_attempts = max_attempts
      @run_at = run_at
      @last_error = reveal || last_error.nil? ? last_error : last_error_kind
      raw = payload.to_s
      @payload = reveal ? raw : "[redacted #{raw.bytesize} bytes]"
      @correlation_id = correlation_id
    end

    def to_s
      base = "##{@id} #{@key} #{@handler} #{@state} attempts=#{@attempts}/#{@max_attempts} " \
             "run_at=#{@run_at} error=#{@last_error.nil? ? "-" : @last_error} payload=#{@payload}"
      @correlation_id.nil? ? base : "#{base} correlation_id=#{@correlation_id}"
    end
  end

  # Raised by a handler for a failure that retrying cannot fix.
  class Permanent < StandardError; end

  # Raised by a handler for a failure worth retrying no sooner than delay_ms from now.
  class RetryLater < StandardError
    attr_reader :delay_ms

    def initialize(message, delay_ms)
      super(message)
      @delay_ms = delay_ms
    end
  end

  # Handlers by name. Plain string lookup so native Spinel binaries link only registered handlers.
  class Registry
    def initialize = @handlers = {}

    def register(name, handler)
      raise ArgumentError, "handler #{name} is already registered" if @handlers.key?(name)

      @handlers[name] = handler
      self
    end

    def [](name) = @handlers[name]
    def names = @handlers.keys.sort
  end

  # Reliable Redis job queue using Lists + atomic Lua + active lease ZSET + fencing tokens.
  class Queue
    ENQUEUE_BATCH_SIZE = 500
    ENQUEUE_LUA = <<~LUA
      -- Redis 8 can reserve many exact keys with individual expiry in one
      -- command. Honor outstanding reservations from older SpinKick writers.
      local function reserve_fields(count, ttl)
        local legacy = redis.call('MGET', unpack(KEYS, 8))
        local reserved, seen, fields = {}, {}, {}
        local first_byte = tonumber(ARGV[5]) + 1
        for i = 1, count do
          local field = string.sub(KEYS[7+i], first_byte)
          if not legacy[i] and not seen[field] then
            seen[field] = true
            reserved[i] = true
            fields[#fields+1] = field
            fields[#fields+1] = '1'
          end
        end
        if #fields == 0 then return reserved end
        if redis.call('HSETEX', KEYS[7], 'FNX', 'PX', ttl, 'FIELDS', #fields / 2, unpack(fields)) == 0 then
          for i = 1, count do
            if reserved[i] then
              local field = string.sub(KEYS[7+i], first_byte)
              reserved[i] = redis.call('HSETEX', KEYS[7], 'FNX', 'PX', ttl, 'FIELDS', 1, field, '1') == 1
            end
          end
        end
        return reserved
      end

      -- KEYS[8..] are legacy dedupe keys. Reserve sequential IDs, including gaps
      -- for duplicates, and write the accepted jobs in FIFO order.
      local n = #KEYS - 7
      local immediate = tonumber(ARGV[1]) <= tonumber(ARGV[2])
      local ttl = tonumber(ARGV[3])
      local last = redis.call('INCRBY', KEYS[1], n)
      local compact = ttl > 0 and (redis.REDIS_VERSION_NUM or 0) >= 0x080000
      local reserved = compact and reserve_fields(n, ARGV[3])
      local jobs, ids, metadata = {}, {}, {}
      for i = 1, n do
        local id = tostring(last - n + i)
        if ttl <= 0 or (compact and reserved[i]) or
            (not compact and redis.call('SET', KEYS[7+i], id, 'NX', 'PX', ARGV[3])) then
          jobs[#jobs+1] = id
          jobs[#jobs+1] = ARGV[5+i]
          ids[#ids+1] = id
          if ARGV[4] ~= '5' then
            metadata[#metadata+1] = id
            metadata[#metadata+1] = '0:' .. ARGV[4] .. ':' .. ARGV[1]
          end
        end
      end
      if #ids > 0 then
        redis.call('HSET', KEYS[2], unpack(jobs))
        if #metadata > 0 then redis.call('HSET', KEYS[3], unpack(metadata)) end
        if immediate then
          redis.call('LPUSH', KEYS[4], unpack(ids))
          for i = 1, math.min(#ids, 8 - redis.call('LLEN', KEYS[6])) do
            redis.call('LPUSH', KEYS[6], '1')
          end
        else
          local scores = {}
          for i = 1, #ids do
            scores[#scores+1] = ARGV[1]
            scores[#scores+1] = ids[i]
          end
          redis.call('ZADD', KEYS[5], unpack(scores))
        end
      end
      if n == 1 then return ids[1] end
      return #ids
    LUA

    MARKER_MOVED = "-1" # no job has this id
    # Takes the marker's key, from and to off the end of ENQUEUE_LUA's inputs, then runs it.
    ENQUEUE_IF_LUA = <<~LUA + ENQUEUE_LUA
      local to, from, marker = table.remove(ARGV), table.remove(ARGV), table.remove(KEYS)
      if (redis.call('GET', marker) or '') ~= from then return '-1' end
      redis.call('SET', marker, to)
    LUA

    ACK_FUNCTION = <<~LUA
      local function ack(id, tok, active, tokens, jobs, meta, errors, done)
        if redis.call('HGET', tokens, id) ~= tok then return 0 end
        redis.call('ZREM', active, id)
        redis.call('HDEL', tokens, id)
        redis.call('HDEL', jobs, id)
        redis.call('HDEL', meta, id)
        redis.call('HDEL', errors, id)
        redis.call('INCR', done)
        return 1
      end
    LUA

    ACK_LUA = ACK_FUNCTION + "return ack(ARGV[1], ARGV[2], unpack(KEYS))"
    CLAIM_LUA = ACK_FUNCTION + <<~LUA
      local k_ready = KEYS[1]
      local k_delayed = KEYS[2]
      local k_active = KEYS[3]
      local k_failed = KEYS[4]
      local k_tokens = KEYS[5]
      local k_jobs = KEYS[6]
      local k_meta = KEYS[7]
      local k_errors = KEYS[8]
      local limit = tonumber(ARGV[1])
      local now = tonumber(ARGV[2])
      local lease_ms = tonumber(ARGV[3])
      local tok_prefix = ARGV[4]
      if ARGV[5] and ack(ARGV[5], ARGV[6], k_active, k_tokens, k_jobs, k_meta, k_errors, KEYS[9]) == 0 then
        if limit == 1 then return nil end
        return {}
      end

      local function split_meta(raw, blob)
        if not raw then
          local due = blob and string.match(blob, ":(%d+)$", -22)
          return 0, 5, tonumber(due) or now
        end
        local a, m, r = string.match(raw, "^(%d+):(%d+):(%d+)$")
        return tonumber(a) or 0, tonumber(m) or 5, tonumber(r) or now
      end

      local out = {}
      -- A steady drain commonly has no scheduled jobs or other active leases
      -- after the acknowledgement. Check both keys before running the scans.
      if redis.call('EXISTS', k_delayed, k_active) > 0 then
        -- 1. Promote due delayed jobs into ready list (bounded by limit * 2)
        local due_ids = redis.call('ZRANGEBYSCORE', k_delayed, '-inf', now, 'LIMIT', 0, limit * 2)
        for i = 1, #due_ids do
          local id = due_ids[i]
          redis.call('ZREM', k_delayed, id)
          redis.call('LPUSH', k_ready, id)
        end

        -- 2. Reclaim expired active leases (or fail if max_attempts exhausted)
        local expired = redis.call('ZRANGEBYSCORE', k_active, '-inf', now, 'LIMIT', 0, limit * 2)
        for i = 1, #expired do
          local id = expired[i]
          local att, max_att, run_at = split_meta(redis.call('HGET', k_meta, id))
          if att >= max_att then
            redis.call('ZREM', k_active, id)
            redis.call('HDEL', k_tokens, id)
            redis.call('ZADD', k_failed, now, id)
            redis.call('HSET', k_errors, id, 'lease expired after the last attempt\\nlease expired after the last attempt')
          elseif (#out / 4) < limit then
            att = att + 1
            local tok = tok_prefix .. ':' .. id .. ':' .. att
            redis.call('HSET', k_meta, id, att .. ':' .. max_att .. ':' .. run_at)
            redis.call('HSET', k_tokens, id, tok)
            redis.call('ZADD', k_active, now + lease_ms, id)
            local blob = redis.call('HGET', k_jobs, id) or ''
            out[#out + 1] = id
            out[#out + 1] = tok
            out[#out + 1] = tostring(att)
            out[#out + 1] = blob
          end
        end
      end

      -- 3. Pop remaining capacity from ready list
      local rem = limit - (#out / 4)
      for i = 1, rem do
        local id = redis.call('RPOP', k_ready)
        if not id then break end
        local blob = redis.call('HGET', k_jobs, id) or ''
        local att, max_att, run_at = split_meta(redis.call('HGET', k_meta, id), blob)
        att = att + 1
        local tok = tok_prefix .. ':' .. id .. ':' .. att
        redis.call('HSET', k_meta, id, att .. ':' .. max_att .. ':' .. run_at)
        redis.call('HSET', k_tokens, id, tok)
        redis.call('ZADD', k_active, now + lease_ms, id)
        out[#out + 1] = id
        out[#out + 1] = tok
        out[#out + 1] = tostring(att)
        out[#out + 1] = blob
      end

      -- The single-job API reads the whole reply as one bulk string.
      -- Only the first three separators are structural. The payload is binary.
      if limit == 1 then
        if #out == 0 then return nil end
        return table.concat(out, '\\n')
      end
      return out
    LUA

    FAIL_LUA = <<~LUA
      local k_active = KEYS[1]
      local k_delayed = KEYS[2]
      local k_failed = KEYS[3]
      local k_tokens = KEYS[4]
      local k_meta = KEYS[5]
      local k_errors = KEYS[6]
      local k_ready = KEYS[7]
      local k_wake = KEYS[8]
      local id = ARGV[1]
      local tok = ARGV[2]
      local permanent = tonumber(ARGV[3])
      local now = tonumber(ARGV[4])
      local delay_ms = tonumber(ARGV[5])
      local err_entry = ARGV[6]

      if redis.call('HGET', k_tokens, id) ~= tok then
        return 'stale'
      end
      local raw = redis.call('HGET', k_meta, id) or '1:5:0'
      local a, m = string.match(raw, "^(%d+):(%d+):")
      local att = tonumber(a) or 1
      local max_att = tonumber(m) or 5

      redis.call('ZREM', k_active, id)
      redis.call('HDEL', k_tokens, id)
      redis.call('HSET', k_errors, id, err_entry)

      if permanent == 1 or att >= max_att then
        redis.call('HSET', k_meta, id, att .. ':' .. max_att .. ':' .. now)
        redis.call('ZADD', k_failed, now, id)
        return 'failed'
      else
        local due = now + delay_ms
        redis.call('HSET', k_meta, id, att .. ':' .. max_att .. ':' .. due)
        if delay_ms <= 0 then
          redis.call('LPUSH', k_ready, id)
          if redis.call('LLEN', k_wake) < 8 then
            redis.call('LPUSH', k_wake, '1')
          end
        else
          redis.call('ZADD', k_delayed, due, id)
        end
        return 'pending'
      end
    LUA

    RETRY_FAILED_LUA = <<~LUA
      local k_failed = KEYS[1]
      local k_ready = KEYS[2]
      local k_wake = KEYS[3]
      local k_meta = KEYS[4]
      local k_errors = KEYS[5]
      local id = ARGV[1]
      local now = ARGV[2]
      if redis.call('ZREM', k_failed, id) == 0 then
        return 0
      end
      local raw = redis.call('HGET', k_meta, id) or '1:5:0'
      local _, m = string.match(raw, "^(%d+):(%d+):")
      local max_att = tonumber(m) or 5
      redis.call('HSET', k_meta, id, '0:' .. max_att .. ':' .. now)
      redis.call('HDEL', k_errors, id)
      redis.call('LPUSH', k_ready, id)
      if redis.call('LLEN', k_wake) < 8 then
        redis.call('LPUSH', k_wake, '1')
      end
      return 1
    LUA

    DISMISS_LUA = <<~LUA
      local k_failed = KEYS[1]
      local k_jobs = KEYS[2]
      local k_meta = KEYS[3]
      local k_errors = KEYS[4]
      local k_done = KEYS[5]
      local id = ARGV[1]
      if redis.call('ZREM', k_failed, id) == 0 then
        return 0
      end
      redis.call('HDEL', k_jobs, id)
      redis.call('HDEL', k_meta, id)
      redis.call('HDEL', k_errors, id)
      redis.call('INCR', k_done)
      return 1
    LUA

    attr_reader :clock, :namespace, :dedupe_ttl_ms, :redis

    def initialize(redis, clock = SystemClock.new, backoff = Backoff.new,
                   namespace: "spin_kick", dedupe_ttl_ms: DEFAULT_DEDUPE_TTL_MS)
      @redis = redis
      @clock = clock
      @backoff = backoff
      @namespace = namespace
      @dedupe_ttl_ms = dedupe_ttl_ms
      @serial = 0
      @scripts_loaded = false
      @sha_enq = ""
      @sha_enq_if = ""
      @claim_prefix = ""
      @handoff_prefix = ""
      @sha_ack = ""
      @sha_fail = ""
      @sha_retry = ""
      @sha_dismiss = ""
      @k_dedupe = "#{namespace}:dedupe"
      @dedupe_prefix = "#{namespace}:k:"
      @k_seq = "#{namespace}:seq"
      @k_jobs = "#{namespace}:jobs"
      @k_ready = "#{namespace}:ready"
      @k_delayed = "#{namespace}:delayed"
      @k_active = "#{namespace}:active"
      @k_failed = "#{namespace}:failed"
      @k_tokens = "#{namespace}:tokens"
      @k_meta = "#{namespace}:meta"
      @k_errors = "#{namespace}:errors"
      @k_wake = "#{namespace}:wake"
      @k_done = "#{namespace}:done"
    end

    # Enqueues a keyed job unless its key is still within its deduplication window
    # (dedupe_ttl_ms, default 24 hours). Returns its String id, or nil on duplicate key.
    def enqueue(key, handler, payload, version: 1, run_at_ms: nil, max_attempts: 5,
                correlation_id: nil, dedupe_ttl_ms: nil)
      check_options(max_attempts, correlation_id)
      ensure_scripts
      now = @clock.now_ms
      due = run_at_ms.nil? ? now : run_at_ms
      ttl = dedupe_ttl_ms.nil? ? @dedupe_ttl_ms : dedupe_ttl_ms
      enqueue_chunk(handler, [key], [payload], 0, 1, version, correlation_id, due, now, max_attempts, ttl)
    end

    # Moves the Redis string at marker from one value to another and enqueues the job, in one
    # atomic step: a crash leaves both or neither, and of several callers with the same from
    # only one gets through. from is "" for a marker that is not set. Returns false when the
    # marker holds anything else; otherwise as enqueue, and a duplicate key moves it too.
    def enqueue_if(marker, from, to, key, handler, payload, version: 1, run_at_ms: nil, max_attempts: 5,
                   correlation_id: nil, dedupe_ttl_ms: nil)
      check_options(max_attempts, correlation_id)
      ensure_scripts
      now = @clock.now_ms
      due = run_at_ms.nil? ? now : run_at_ms
      ttl = dedupe_ttl_ms.nil? ? @dedupe_ttl_ms : dedupe_ttl_ms
      blob = Codec.pack([key, handler, payload, version.to_s, correlation_id])
      blob << Codec.pack([due.to_s]) if max_attempts == 5 # as enqueue_chunk
      names = [@k_seq, @k_jobs, @k_meta, @k_ready, @k_delayed, @k_wake, @k_dedupe, "#{@dedupe_prefix}#{key}", marker]
      args = [due.to_s, now.to_s, ttl.to_s, max_attempts.to_s, @dedupe_prefix.bytesize.to_s, blob, from, to]
      id = @redis.eval_script(@sha_enq_if, ENQUEUE_IF_LUA, names, args)
      id == MARKER_MOVED ? false : id
    end

    # Bound each Lua call to 500 jobs and return the number accepted.
    def enqueue_many(handler, keys, payloads, version: 1, run_at_ms: nil, max_attempts: 5,
                     correlation_id: nil, dedupe_ttl_ms: nil)
      raise ArgumentError, "#{keys.length} keys but #{payloads.length} payloads" if keys.length != payloads.length

      check_options(max_attempts, correlation_id)
      return 0 if keys.empty?

      ensure_scripts
      now = @clock.now_ms
      due = run_at_ms.nil? ? now : run_at_ms
      ttl = dedupe_ttl_ms.nil? ? @dedupe_ttl_ms : dedupe_ttl_ms
      added = 0
      i = 0
      while i < keys.length
        stop = i + ENQUEUE_BATCH_SIZE
        stop = keys.length if stop > keys.length
        reply = enqueue_chunk(handler, keys, payloads, i, stop, version, correlation_id, due, now, max_attempts, ttl)
        if stop == i + 1
          added += 1 unless reply.nil?
        else
          added += reply.to_i
        end
        i = stop
      end
      added
    end

    # Claims the next due job (promoting due delayed jobs and reclaiming expired leases)
    # with a unique fencing token, or returns nil when nothing is due.
    def claim(lease_ms) = unpack_claim(fetch_job_rows(1, lease_ms, nil))

    # Claims up to limit due jobs in one atomic Lua call.
    def claim_batch(limit, lease_ms)
      return [] if limit <= 0

      if limit == 1
        job = claim(lease_ms)
        return job.nil? ? [] : [job]
      end
      raw = fetch_job_rows(limit, lease_ms, nil)
      jobs = []
      i = 0
      while i < raw.length
        jobs << build_job(raw, i)
        i += 4
      end
      jobs
    end

    # Acknowledge one success and lease at most one next job. Returns nil if
    # the token was stale (nothing claimed) or the queue has no due work.
    def finish_and_claim(job, lease_ms) = unpack_claim(fetch_job_rows(1, lease_ms, job))

    # Acknowledges a claimed job if and only if its claim token still matches.
    # Returns false when the claim is stale (another worker took over after lease expiry).
    def finish(job)
      ensure_scripts
      @redis.eval_script(
        @sha_ack, ACK_LUA,
        [@k_active, @k_tokens, @k_jobs, @k_meta, @k_errors, @k_done],
        [job.id.to_s, job.token.to_s]
      ) == 1
    end

    # Acknowledges multiple jobs in a single pipeline round-trip. Returns Array[bool].
    def finish_many(jobs)
      return [] if jobs.empty?

      ensure_scripts
      cmds = []
      i = 0
      while i < jobs.length
        j = jobs[i]
        cmds << ["EVALSHA", @sha_ack, "6", @k_active, @k_tokens, @k_jobs, @k_meta, @k_errors, @k_done, j.id.to_s, j.token.to_s]
        i += 1
      end
      replies = @redis.pipeline(cmds)
      out = []
      k = 0
      while k < replies.length
        out << (replies[k] == 1)
        k += 1
      end
      out
    end

    # Records a failed attempt: retries after exponential backoff (or delay_ms if larger),
    # or moves to failed for operator inspection when permanent or attempts exhausted.
    # Returns PENDING, FAILED, or false if the claim token is stale.
    def record_failure(job, message, permanent: false, delay_ms: 0, kind: nil)
      ensure_scripts
      now = @clock.now_ms
      wait = @backoff.delay_ms(job.attempt)
      wait = delay_ms if delay_ms > wait
      safe_kind = kind.nil? ? "[hidden]" : kind.to_s.tr("\n", " ")
      err_entry = "#{safe_kind}\n#{message}"
      res = @redis.eval_script(
        @sha_fail, FAIL_LUA,
        [@k_active, @k_delayed, @k_failed, @k_tokens, @k_meta, @k_errors, @k_ready, @k_wake],
        [job.id.to_s, job.token.to_s, permanent ? "1" : "0", now.to_s, wait.to_s, err_entry]
      )
      return false if res == "stale"

      res.to_s
    end

    # Moves a failed job back to ready with attempts reset. Returns false if not failed.
    def retry_failed(id)
      ensure_scripts
      @redis.eval_script(
        @sha_retry, RETRY_FAILED_LUA,
        [@k_failed, @k_ready, @k_wake, @k_meta, @k_errors],
        [id.to_s, @clock.now_ms.to_s]
      ) == 1
    end

    # Removes a failed job from inspection and counts it done. Returns false if not failed.
    def dismiss(id, _note = "")
      ensure_scripts
      @redis.eval_script(
        @sha_dismiss, DISMISS_LUA,
        [@k_failed, @k_jobs, @k_meta, @k_errors, @k_done],
        [id.to_s]
      ) == 1
    end

    # Inspects one job by id, or nil if done/unknown. Payload and raw error are redacted by default.
    def info(id, reveal: false)
      sid = id.to_s
      res = @redis.pipeline([
                              ["HGET", @k_jobs, sid],
                              ["HGET", @k_meta, sid],
                              ["HGET", @k_errors, sid],
                              ["ZSCORE", @k_active, sid],
                              ["ZSCORE", @k_failed, sid]
                            ])
      blob = res[0]
      return nil if blob.nil?

      state = if !res[4].nil?
                FAILED
              elsif !res[3].nil?
                RUNNING
              else
                PENDING
              end
      build_info(sid, blob, res[1], res[2], state, reveal)
    end

    # Lists jobs in state ("pending", "running", or "failed"), up to limit.
    def list(state, limit = 50, reveal: false)
      return [] if limit <= 0

      ids = case state
            when FAILED
              @redis.call("ZRANGE", @k_failed, "0", (limit - 1).to_s)
            when RUNNING
              @redis.call("ZRANGE", @k_active, "0", (limit - 1).to_s)
            when PENDING
              ready = @redis.call("LRANGE", @k_ready, "0", (limit - 1).to_s)
              rem = limit - ready.length
              if rem > 0
                delayed = @redis.call("ZRANGE", @k_delayed, "0", (rem - 1).to_s)
                ready.concat(delayed)
              end
              ready
            else
              []
            end
      return [] if ids.empty?

      cmds = []
      i = 0
      while i < ids.length
        sid = ids[i].to_s
        cmds << ["HGET", @k_jobs, sid]
        cmds << ["HGET", @k_meta, sid]
        cmds << ["HGET", @k_errors, sid]
        i += 1
      end
      replies = @redis.pipeline(cmds)
      out = []
      j = 0
      while j < ids.length
        base = j * 3
        blob = replies[base]
        out << build_info(ids[j].to_s, blob, replies[base + 1], replies[base + 2], state, reveal) unless blob.nil?
        j += 1
      end
      out
    end

    # Counts jobs by state across ready+delayed (pending), active (running), failed, and done.
    def counts
      res = @redis.pipeline([
                              ["LLEN", @k_ready],
                              ["ZCARD", @k_delayed],
                              ["ZCARD", @k_active],
                              ["ZCARD", @k_failed],
                              ["GET", @k_done]
                            ])
      {
        PENDING => res[0].to_i + res[1].to_i,
        RUNNING => res[2].to_i,
        FAILED => res[3].to_i,
        DONE => res[4].to_i
      }
    end

    # Blocks on the wakeup list for up to timeout_ms milliseconds.
    # Returns true if woken early by an enqueue, false on timeout.
    def wait_for_work(timeout_ms)
      return false if timeout_ms <= 0

      sec = timeout_ms / 1000.0
      res = @redis.call("BLPOP", @k_wake, sec.to_s)
      !res.nil?
    end

    def reset_scripts! = @scripts_loaded = false

    private

    def fetch_job_rows(limit, lease_ms, previous)
      ensure_scripts
      now = @clock.now_ms
      @serial += 1
      prefix = "#{Process.pid}-#{now}-#{@serial}-#{rand(1_000_000_000)}"
      args = [limit.to_s, now.to_s, lease_ms.to_s, prefix]
      if previous.nil?
        @redis.eval_with_prefix(@claim_prefix, CLAIM_LUA, args)
      else
        args << previous.id
        args << previous.token
        @redis.eval_with_prefix(@handoff_prefix, CLAIM_LUA, args)
      end
    end

    def unpack_claim(raw)
      return nil if raw.nil?

      id_end = raw.index("\n")
      token_end = raw.index("\n", id_end + 1)
      attempt_end = raw.index("\n", token_end + 1)
      id = raw.byteslice(0, id_end)
      token = raw.byteslice(id_end + 1, token_end - id_end - 1)
      attempt = raw.byteslice(token_end + 1, attempt_end - token_end - 1)
      blob = raw.byteslice(attempt_end + 1, raw.bytesize - attempt_end - 1)
      decode_job(id, token, attempt.to_i, blob)
    end

    def build_job(raw, offset) = decode_job(raw[offset].to_s, raw[offset + 1].to_s, raw[offset + 2].to_i, raw[offset + 3].to_s)

    def decode_job(id, token, attempt, blob)
      fields = Codec.unpack(blob)
      Job.new(id, fields[0].to_s, fields[1].to_s, fields[2].to_s, fields[3].to_i, attempt, token, fields[4])
    end

    # Pending jobs with the default retry policy need only the due time.
    # Append it as an optional sixth field. Older readers ignore extra fields.
    def enqueue_chunk(handler, keys, payloads, i, stop, version, correlation_id, due, now, max_attempts, ttl)
      names = [@k_seq, @k_jobs, @k_meta, @k_ready, @k_delayed, @k_wake, @k_dedupe]
      args = [due.to_s, now.to_s, ttl.to_s, max_attempts.to_s, @dedupe_prefix.bytesize.to_s]
      middle = Codec.pack([handler])
      tail = Codec.pack([version.to_s, correlation_id])
      tail << Codec.pack([due.to_s]) if max_attempts.to_s == "5"
      while i < stop
        key = keys[i]
        payload = payloads[i]
        names << "#{@dedupe_prefix}#{key}"
        args << "#{key.bytesize}:#{key}#{middle}#{payload.bytesize}:#{payload}#{tail}"
        i += 1
      end
      @redis.eval_script(@sha_enq, ENQUEUE_LUA, names, args)
    end

    def ensure_scripts
      return if @scripts_loaded

      res = @redis.pipeline([
                              ["SCRIPT", "LOAD", ENQUEUE_LUA],
                              ["SCRIPT", "LOAD", CLAIM_LUA],
                              ["SCRIPT", "LOAD", ACK_LUA],
                              ["SCRIPT", "LOAD", FAIL_LUA],
                              ["SCRIPT", "LOAD", RETRY_FAILED_LUA],
                              ["SCRIPT", "LOAD", DISMISS_LUA],
                              ["SCRIPT", "LOAD", ENQUEUE_IF_LUA]
                            ])
      @sha_enq = res[0].to_s
      claim_keys = [@k_ready, @k_delayed, @k_active, @k_failed, @k_tokens, @k_jobs, @k_meta, @k_errors, @k_done]
      @claim_prefix = @redis.script_prefix(res[1].to_s, claim_keys, 4)
      @handoff_prefix = @redis.script_prefix(res[1].to_s, claim_keys, 6)
      @sha_ack = res[2].to_s
      @sha_fail = res[3].to_s
      @sha_retry = res[4].to_s
      @sha_dismiss = res[5].to_s
      @sha_enq_if = res[6].to_s
      @scripts_loaded = true
      nil
    end

    def build_info(sid, blob, meta_raw, err_raw, state, reveal)
      fields = Codec.unpack(blob.to_s)
      meta_parts = (meta_raw || "0:5:0").to_s.split(":")
      attempts = meta_parts[0].to_i
      max_att = meta_parts[1].to_i
      run_at = meta_raw.nil? ? fields[5].to_s.to_i : meta_parts[2].to_i
      err_kind = nil
      err_msg = nil
      unless err_raw.nil?
        s = err_raw.to_s
        nl = s.index("\n")
        if nl.nil?
          err_kind = s
          err_msg = s
        else
          err_kind = s.byteslice(0, nl)
          err_msg = s.byteslice(nl + 1, s.bytesize - nl - 1)
        end
      end
      Info.new(sid, fields[0].to_s, fields[1].to_s, state, attempts, max_att, run_at,
        err_msg, err_kind, fields[2].to_s, fields[4], reveal)
    end

    def check_options(max_attempts, correlation_id)
      raise ArgumentError, "max_attempts must be at least 1" if max_attempts < 1
      return unless !correlation_id.nil? && !SpinKick.valid_correlation_id?(correlation_id)

      raise ArgumentError, "invalid correlation_id: #{correlation_id.inspect}"
    end
  end

  # Claims jobs from a SpinKick::Queue and runs their registered handlers.
  class Worker
    def initialize(queue, registry, lease_ms: 60_000, poll_ms: 250, on_event: nil)
      @queue = queue
      @registry = registry
      @lease_ms = lease_ms
      @poll_ms = poll_ms
      @on_event = on_event
      @stopping = false
    end

    # Claims and runs one due job. Returns :idle, :done, :retry, :failed, :stale, or :unrecorded.
    def work_once
      job = begin
        @queue.claim(@lease_ms)
      rescue ConnectionError
        reconnect_quietly
        return :idle
      end
      return :idle if job.nil?

      outcome = perform_job(job)
      outcome == :performed ? acknowledge(job) : outcome
    end

    # Runs up to limit due jobs, stopping on :idle. Returns how many ran.
    def drain(limit = 10)
      return 0 if limit <= 0 || @stopping

      ran = 0
      job = @queue.claim(@lease_ms)
      until job.nil?
        ran += 1
        outcome = perform_job(job)
        if outcome == :performed
          if ran < limit && !@stopping && @on_event.nil?
            job = @queue.finish_and_claim(job, @lease_ms)
            next
          end
          acknowledge(job)
        end
        break if ran >= limit || @stopping

        job = @queue.claim(@lease_ms)
      end
      ran
    rescue ConnectionError
      reconnect_quietly
      ran
    end

    # Runs until stop (or SIGTERM or Ctrl-C when trap_term is true). Blocks on Redis wakeup
    # when idle and checks delayed/expired leases every poll_ms even when otherwise idle.
    # Finishes any in-flight job before exiting. A second Ctrl-C quits at once.
    def run(trap_term: true)
      if trap_term
        Signal.trap("TERM") { @stopping = true }
        Signal.trap("INT") { @stopping ? exit!(130) : @stopping = true }
      end
      until @stopping
        next if drain(1000) > 0
        break if @stopping

        slice = @poll_ms < 200 ? @poll_ms : 200
        begin
          @queue.wait_for_work(slice) if slice > 0
        rescue ConnectionError
          reconnect_quietly
          sleep 0.05 unless @stopping
        end
      end
      nil
    end

    def stop = @stopping = true

    private

    def perform_job(job)
      emit_event("start", job, "")
      handler = @registry[job.handler]
      if handler.nil?
        msg = "no handler registered for #{job.handler}"
        return settle_failure(job, msg, msg, false, 0)
      end
      begin
        handler.perform(job)
      rescue Permanent => e
        return settle_failure(job, "#{e.class.name}: #{e.message}", e.class.name, true, 0)
      rescue RetryLater => e
        return settle_failure(job, "#{e.class.name}: #{e.message}", e.class.name, false, e.delay_ms)
      rescue StandardError => e
        return settle_failure(job, "#{e.class.name}: #{e.message}", e.class.name, false, 0)
      end
      :performed
    end

    def acknowledge(job)
      finished = @queue.finish(job)
      outcome = finished ? :done : :stale
      emit_event(finished ? "done" : "stale", job, "")
      outcome
    rescue ConnectionError
      reconnect_quietly
      emit_event("unrecorded", job, "")
      :unrecorded
    end

    def settle_failure(job, message, kind, permanent, delay_ms)
      state = @queue.record_failure(job, message, permanent:, delay_ms:, kind:)
      if state == false
        emit_event("stale", job, kind)
        return :stale
      end
      outcome = state == FAILED ? :failed : :retry
      emit_event(state == FAILED ? "failed" : "retry", job, kind)
      outcome
    rescue ConnectionError
      reconnect_quietly
      emit_event("unrecorded", job, kind)
      :unrecorded
    end

    def reconnect_quietly
      @queue.reset_scripts!
      @queue.redis.reconnect!
    rescue StandardError
      nil
    end

    def emit_event(event, job, detail)
      cb = @on_event
      return if cb.nil?

      cb.call(event, job, detail)
    rescue StandardError
      nil
    end
  end
end
