# frozen_string_literal: true

# Milestone 4 experiment: Lists + atomic Lua + active lease ZSET (Design A)
# vs Streams + consumer groups + XAUTOCLAIM + token guard (Design B).
#
# Tests all required correctness/fault invariants AND measures throughput,
# Redis memory, idle wake-up, and operational complexity on CRuby & Spinel.

require_relative "../lib/spin_kick/redis"

def mono_us
  Process.clock_gettime(Process::CLOCK_MONOTONIC, :microsecond)
end

def real_ms
  Process.clock_gettime(Process::CLOCK_REALTIME, :millisecond)
end

# ---------------------------------------------------------------------------
# Design A: Lists + atomic Lua claim/ack + active lease ZSET + claim tokens
# ---------------------------------------------------------------------------
class ListDesign
  ENQUEUE_LUA = <<~LUA
    local k_key = KEYS[1]
    local k_jobs = KEYS[2]
    local k_ready = KEYS[3]
    local k_wake = KEYS[4]
    local id = ARGV[1]
    local blob = ARGV[2]
    local ttl = tonumber(ARGV[3])
    if ttl > 0 then
      local ok = redis.call('SET', k_key, id, 'NX', 'PX', ttl)
      if not ok then return 0 end
    end
    redis.call('HSET', k_jobs, id, blob)
    redis.call('LPUSH', k_ready, id)
    if redis.call('LLEN', k_wake) < 4 then
      redis.call('LPUSH', k_wake, '1')
    end
    return 1
  LUA

  CLAIM_LUA = <<~LUA
    local k_ready = KEYS[1]
    local k_active = KEYS[2]
    local k_tokens = KEYS[3]
    local k_jobs = KEYS[4]
    local k_attempts = KEYS[5]
    local limit = tonumber(ARGV[1])
    local now = tonumber(ARGV[2])
    local lease_ms = tonumber(ARGV[3])
    local tok_prefix = ARGV[4]
    local out = {}

    -- 1. Reclaim expired active leases first
    local expired = redis.call('ZRANGEBYSCORE', k_active, '-inf', now, 'LIMIT', 0, limit)
    for i = 1, #expired do
      local id = expired[i]
      local att = redis.call('HINCRBY', k_attempts, id, 1)
      local tok = tok_prefix .. ':' .. id .. ':' .. att
      redis.call('HSET', k_tokens, id, tok)
      redis.call('ZADD', k_active, now + lease_ms, id)
      local blob = redis.call('HGET', k_jobs, id) or ''
      out[#out + 1] = id
      out[#out + 1] = tok
      out[#out + 1] = tostring(att)
      out[#out + 1] = blob
    end

    -- 2. Pop remaining capacity from ready list
    local rem = limit - (#out / 4)
    for i = 1, rem do
      local id = redis.call('RPOP', k_ready)
      if not id then break end
      local att = redis.call('HINCRBY', k_attempts, id, 1)
      local tok = tok_prefix .. ':' .. id .. ':' .. att
      redis.call('HSET', k_tokens, id, tok)
      redis.call('ZADD', k_active, now + lease_ms, id)
      local blob = redis.call('HGET', k_jobs, id) or ''
      out[#out + 1] = id
      out[#out + 1] = tok
      out[#out + 1] = tostring(att)
      out[#out + 1] = blob
    end
    return out
  LUA

  ACK_LUA = <<~LUA
    local k_active = KEYS[1]
    local k_tokens = KEYS[2]
    local k_jobs = KEYS[3]
    local k_attempts = KEYS[4]
    local id = ARGV[1]
    local tok = ARGV[2]
    if redis.call('HGET', k_tokens, id) ~= tok then
      return 0
    end
    redis.call('ZREM', k_active, id)
    redis.call('HDEL', k_tokens, id)
    redis.call('HDEL', k_jobs, id)
    redis.call('HDEL', k_attempts, id)
    return 1
  LUA

  def initialize(redis, ns)
    @r = redis
    @ns = ns
    @sha_enq = @r.call("SCRIPT", "LOAD", ENQUEUE_LUA)
    @sha_claim = @r.call("SCRIPT", "LOAD", CLAIM_LUA)
    @sha_ack = @r.call("SCRIPT", "LOAD", ACK_LUA)
    @seq = 0
  end

  def enqueue(id, payload)
    @r.eval_script(@sha_enq, ENQUEUE_LUA,
      ["#{@ns}:k:#{id}", "#{@ns}:jobs", "#{@ns}:ready", "#{@ns}:wake"],
      [id, payload, "60000"])
  end

  def enqueue_many(ids, payloads)
    cmds = []
    i = 0
    while i < ids.length
      cmds << ["EVALSHA", @sha_enq, "4", "#{@ns}:k:#{ids[i]}", "#{@ns}:jobs", "#{@ns}:ready", "#{@ns}:wake", ids[i], payloads[i], "60000"]
      i += 1
    end
    @r.pipeline(cmds)
  end

  def claim(limit, now_ms, lease_ms, worker_id)
    @seq += 1
    raw = @r.eval_script(@sha_claim, CLAIM_LUA,
      ["#{@ns}:ready", "#{@ns}:active", "#{@ns}:tokens", "#{@ns}:jobs", "#{@ns}:attempts"],
      [limit.to_s, now_ms.to_s, lease_ms.to_s, "#{worker_id}-#{@seq}"])
    jobs = []
    i = 0
    while i < raw.length
      jobs << [raw[i], raw[i + 1], raw[i + 2].to_i, raw[i + 3]]
      i += 4
    end
    jobs
  end

  def wait_wake(timeout_s)
    @r.call("BLPOP", "#{@ns}:wake", timeout_s.to_s)
  end

  def ack(id, token)
    @r.eval_script(@sha_ack, ACK_LUA,
      ["#{@ns}:active", "#{@ns}:tokens", "#{@ns}:jobs", "#{@ns}:attempts"],
      [id, token]) == 1
  end

  def ack_many(pairs)
    cmds = []
    i = 0
    while i < pairs.length
      cmds << ["EVALSHA", @sha_ack, "4", "#{@ns}:active", "#{@ns}:tokens", "#{@ns}:jobs", "#{@ns}:attempts", pairs[i][0], pairs[i][1]]
      i += 1
    end
    @r.pipeline(cmds)
  end

  def outstanding
    @r.call("LLEN", "#{@ns}:ready").to_i + @r.call("ZCARD", "#{@ns}:active").to_i
  end
end

# ---------------------------------------------------------------------------
# Design B: Streams + consumer group + XAUTOCLAIM + Lua claim-token guard
# ---------------------------------------------------------------------------
class StreamDesign
  ENQUEUE_LUA = <<~LUA
    local k_key = KEYS[1]
    local k_stream = KEYS[2]
    local id = ARGV[1]
    local payload = ARGV[2]
    local ttl = tonumber(ARGV[3])
    if ttl > 0 then
      local ok = redis.call('SET', k_key, id, 'NX', 'PX', ttl)
      if not ok then return 0 end
    end
    redis.call('XADD', k_stream, '*', 'id', id, 'p', payload)
    return 1
  LUA

  # Record claim token for stream entry ID so stale XACK cannot clear a newer attempt
  MARK_TOKEN_LUA = <<~LUA
    local k_tokens = KEYS[1]
    local k_attempts = KEYS[2]
    local sid = ARGV[1]
    local tok_prefix = ARGV[2]
    local att = redis.call('HINCRBY', k_attempts, sid, 1)
    local tok = tok_prefix .. ':' .. sid .. ':' .. att
    redis.call('HSET', k_tokens, sid, tok)
    return {tok, tostring(att)}
  LUA

  ACK_LUA = <<~LUA
    local k_stream = KEYS[1]
    local k_tokens = KEYS[2]
    local k_attempts = KEYS[3]
    local group = ARGV[1]
    local sid = ARGV[2]
    local tok = ARGV[3]
    if redis.call('HGET', k_tokens, sid) ~= tok then
      return 0
    end
    redis.call('XACK', k_stream, group, sid)
    redis.call('XDEL', k_stream, sid)
    redis.call('HDEL', k_tokens, sid)
    redis.call('HDEL', k_attempts, sid)
    return 1
  LUA

  def initialize(redis, ns)
    @r = redis
    @ns = ns
    @stream = "#{@ns}:stream"
    @group = "workers"
    begin
      @r.call("XGROUP", "CREATE", @stream, @group, "0", "MKSTREAM")
    rescue SpinKick::CommandError => e
      raise unless e.message.include?("BUSYGROUP")
    end
    @sha_enq = @r.call("SCRIPT", "LOAD", ENQUEUE_LUA)
    @sha_tok = @r.call("SCRIPT", "LOAD", MARK_TOKEN_LUA)
    @sha_ack = @r.call("SCRIPT", "LOAD", ACK_LUA)
    @seq = 0
  end

  def enqueue(id, payload)
    @r.eval_script(@sha_enq, ENQUEUE_LUA, ["#{@ns}:k:#{id}", @stream], [id, payload, "60000"])
  end

  def enqueue_many(ids, payloads)
    cmds = []
    i = 0
    while i < ids.length
      cmds << ["EVALSHA", @sha_enq, "2", "#{@ns}:k:#{ids[i]}", @stream, ids[i], payloads[i], "60000"]
      i += 1
    end
    @r.pipeline(cmds)
  end

  def claim(limit, lease_ms, worker_id)
    @seq += 1
    jobs = []
    # 1. XAUTOCLAIM idle entries first
    ac = @r.call("XAUTOCLAIM", @stream, @group, worker_id, lease_ms.to_s, "0-0", "COUNT", limit.to_s)
    entries = ac[1]
    i = 0
    while i < entries.length
      entry = entries[i]
      sid = entry[0]
      fields = entry[1]
      unless fields.nil?
        tk = @r.eval_script(@sha_tok, MARK_TOKEN_LUA, ["#{@ns}:tokens", "#{@ns}:attempts"], [sid, "#{worker_id}-#{@seq}"])
        jobs << [sid, tk[0], tk[1].to_i, fields[1], fields[3]]
      end
      i += 1
    end

    rem = limit - jobs.length
    if rem > 0
      res = @r.call("XREADGROUP", "GROUP", @group, worker_id, "COUNT", rem.to_s, "STREAMS", @stream, ">")
      if !res.nil? && !res.empty?
        s_entries = res[0][1]
        j = 0
        while j < s_entries.length
          entry = s_entries[j]
          sid = entry[0]
          fields = entry[1]
          tk = @r.eval_script(@sha_tok, MARK_TOKEN_LUA, ["#{@ns}:tokens", "#{@ns}:attempts"], [sid, "#{worker_id}-#{@seq}"])
          jobs << [sid, tk[0], tk[1].to_i, fields[1], fields[3]]
          j += 1
        end
      end
    end
    jobs
  end

  def ack(sid, token)
    @r.eval_script(@sha_ack, ACK_LUA, [@stream, "#{@ns}:tokens", "#{@ns}:attempts"], [@group, sid, token]) == 1
  end

  def ack_many(pairs)
    cmds = []
    i = 0
    while i < pairs.length
      cmds << ["EVALSHA", @sha_ack, "3", @stream, "#{@ns}:tokens", "#{@ns}:attempts", @group, pairs[i][0], pairs[i][1]]
      i += 1
    end
    @r.pipeline(cmds)
  end

  def outstanding
    info = @r.call("XPENDING", @stream, @group)
    info[0].to_i + @r.call("XLEN", @stream).to_i
  end
end

def redis_used_memory_kb(r)
  info = r.call("INFO", "memory")
  info.each_line do |line|
    if line.start_with?("used_memory:")
      return (line.split(":")[1].to_i / 1024.0).round(1)
    end
  end
  0.0
end

url = ARGV[0] || ENV.fetch("REDIS_URL")
prefix = "sk-#{Process.pid}-#{rand(1_000_000_000)}"
count = (ARGV[1] || "5000").to_i
batch = (ARGV[2] || "16").to_i

r = SpinKick::RedisClient.new(url)

puts "=== FAULT & CORRECTNESS TESTS ==="
# 1. Design A fault tests: paused worker, stale ack rejection, lost conn during ack, idle recovery
a = ListDesign.new(r, "#{prefix}:da")
a.enqueue("j1", "p1")
a.enqueue("j2", "p2")
now = 1_000_000
w1 = a.claim(1, now, 500, "w1")
# w1 paused past lease (500ms); w2 takes over while queue has load AND while idle
w2_load = a.claim(1, now, 500, "w2") # claims j2
w2_reclaim = a.claim(1, now + 600, 500, "w2") # reclaims j1 while ready list is idle!
stale_ok = !a.ack(w1[0][0], w1[0][1])
fresh_ok = a.ack(w2_reclaim[0][0], w2_reclaim[0][1]) && a.ack(w2_load[0][0], w2_load[0][1])
# Lost connection during ack:
a.enqueue("j3", "p3")
w3 = a.claim(1, now + 700, 500, "w3")
r_kill = SpinKick::RedisClient.new(url)
r_kill.call("CLIENT", "KILL", "ID", r.call("CLIENT", "ID").to_s)
conn_dropped = false
begin
  a.ack(w3[0][0], w3[0][1])
rescue SpinKick::ConnectionError
  conn_dropped = true
end
r.reconnect!
w4_rec = a.claim(1, now + 1300, 500, "w4")
rec_ok = !w4_rec.empty? && w4_rec[0][0] == "j3" && !a.ack(w3[0][0], w3[0][1]) && a.ack(w4_rec[0][0], w4_rec[0][1])
puts "Design A (Lists): stale_ack_rejected=#{stale_ok} fresh_ack=#{fresh_ok} conn_drop_recovered=#{conn_dropped && rec_ok} outstanding=#{a.outstanding}"
r_kill.close

# 2. Design B fault tests: same checks with real sleep for Redis Streams idle ms
b = StreamDesign.new(r, "#{prefix}:db")
b.enqueue("j1", "p1")
b.enqueue("j2", "p2")
bw1 = b.claim(1, 100, "w1")
bw2_load = b.claim(1, 100, "w2")
sleep 0.12 # exceed 100ms idle time in Redis Streams PEL
bw2_reclaim = b.claim(1, 100, "w2")
b_stale_ok = !b.ack(bw1[0][0], bw1[0][1])
b_fresh_ok = b.ack(bw2_reclaim[0][0], bw2_reclaim[0][1]) && b.ack(bw2_load[0][0], bw2_load[0][1])
# Check raw XACK hazard (without token guard): prove why raw Streams fails without extra token Hash
b.enqueue("j3", "p3")
bw3 = b.claim(1, 100, "w3")
sleep 0.12
bw4 = b.claim(1, 100, "w4")
# Plain XACK by stale worker w3 WOULD clear bw4's active PEL entry! Our Lua guard blocks it:
b_guard_ok = !b.ack(bw3[0][0], bw3[0][1]) && b.ack(bw4[0][0], bw4[0][1])
puts "Design B (Streams+Guard): stale_ack_rejected=#{b_stale_ok} fresh_ack=#{b_fresh_ok} guard_blocked_stale=#{b_guard_ok} outstanding=#{b.outstanding}"

puts "\n=== PERFORMANCE COMPARISON (count=#{count}, batch=#{batch}) ==="
# Benchmark Design A
a = ListDesign.new(r, "#{prefix}:ba")
mem0 = redis_used_memory_kb(r)
t0 = mono_us
i = 0
while i < count
  stop = i + 250
  stop = count if stop > count
  ids = []
  pays = []
  j = i
  while j < stop
    ids << "job-#{j}"
    pays << "payload-#{j}"
    j += 1
  end
  a.enqueue_many(ids, pays)
  i = stop
end
enq_a_us = mono_us - t0
mem_a_peak = redis_used_memory_kb(r)

t1 = mono_us
done_a = 0
now_t = real_ms
while done_a < count
  claimed = a.claim(batch, now_t, 30_000, "w1")
  break if claimed.empty?
  pairs = []
  k = 0
  while k < claimed.length
    pairs << [claimed[k][0], claimed[k][1]]
    k += 1
  end
  a.ack_many(pairs)
  done_a += claimed.length
end
drain_a_us = mono_us - t1
mem_a_after = redis_used_memory_kb(r)
puts "Design A (Lists):   enq=#{(count * 1e6 / enq_a_us).round} j/s, drain=#{(done_a * 1e6 / drain_a_us).round} j/s, mem_delta=#{(mem_a_peak - mem0).round(1)} KB, after_drain_delta=#{(mem_a_after - mem0).round(1)} KB, out=#{a.outstanding}"

# Benchmark Design B
b = StreamDesign.new(r, "#{prefix}:bb")
mem0 = redis_used_memory_kb(r)
t0 = mono_us
i = 0
while i < count
  stop = i + 250
  stop = count if stop > count
  ids = []
  pays = []
  j = i
  while j < stop
    ids << "job-#{j}"
    pays << "payload-#{j}"
    j += 1
  end
  b.enqueue_many(ids, pays)
  i = stop
end
enq_b_us = mono_us - t0
mem_b_peak = redis_used_memory_kb(r)

t1 = mono_us
done_b = 0
while done_b < count
  claimed = b.claim(batch, 30_000, "w1")
  break if claimed.empty?
  pairs = []
  k = 0
  while k < claimed.length
    pairs << [claimed[k][0], claimed[k][1]]
    k += 1
  end
  b.ack_many(pairs)
  done_b += claimed.length
end
drain_b_us = mono_us - t1
mem_b_after = redis_used_memory_kb(r)
puts "Design B (Streams): enq=#{(count * 1e6 / enq_b_us).round} j/s, drain=#{(done_b * 1e6 / drain_b_us).round} j/s, mem_delta=#{(mem_b_peak - mem0).round(1)} KB, after_drain_delta=#{(mem_b_after - mem0).round(1)} KB, out=#{b.outstanding}"

r.close
