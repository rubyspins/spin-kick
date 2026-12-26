# frozen_string_literal: true

require_relative "../lib/spin_kick/redis"

url = ARGV[0] || ENV.fetch("REDIS_URL")
prefix = "sk-#{Process.pid}-#{rand(1_000_000_000)}"
$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{ok ? "" : " (expected #{expected})"}"
end

r = SpinKick::RedisClient.new(url)
check "ping", r.call("PING"), "PONG"
check "set/get", [r.call("SET", "#{prefix}:k1", "hello\r\nworld"), r.call("GET", "#{prefix}:k1")].join("|"), "OK|hello\r\nworld"
check "nil bulk", r.call("GET", "#{prefix}:missing").nil?, true

# Pipeline
cmds = []
10.times { |i| cmds << ["RPUSH", "#{prefix}:pipe", "v#{i}"] }
res = r.pipeline(cmds)
check "pipeline 10 pushes", res.last, 10
check "llen after pipeline", r.call("LLEN", "#{prefix}:pipe"), 10

# Lua script (EVALSHA auto-load)
script = "return tonumber(ARGV[1]) + tonumber(ARGV[2])"
# Pre-load to get sha cleanly without digest dependency
sha = r.call("SCRIPT", "LOAD", script)
check "eval_script cached", r.eval_script(sha, script, [], ["19", "23"]), 42

# Reuse the fixed request bytes while serializing new binary arguments.
binary_script = "return {KEYS[1],ARGV[1]}"
binary_sha = r.call("SCRIPT", "LOAD", binary_script)
header = r.script_prefix(binary_sha, ["#{prefix}:binary"], 1)
check "prepared script request", r.eval_with_prefix(header, binary_script, ["a\x00"]), ["#{prefix}:binary", "a\x00"]
reused = r.eval_with_prefix(header, binary_script, ["前\n"])
check "prepared request can be reused", reused[0], "#{prefix}:binary"
check "prepared request preserves UTF-8 bytes", reused[1].bytes, [229, 137, 141, 10]

# Blocking read: immediate hit + timeout on empty
r.call("LPUSH", "#{prefix}:ready", "job-1")
moved = r.call("BLMOVE", "#{prefix}:ready", "#{prefix}:active", "RIGHT", "LEFT", "0.1")
check "blmove immediate", moved, "job-1"
timed_out = r.call("BLMOVE", "#{prefix}:ready", "#{prefix}:active", "RIGHT", "LEFT", "0.05")
check "blmove timeout returns nil", timed_out.nil?, true

# Reconnect after dropped connection
r2 = SpinKick::RedisClient.new(url)
my_id = r.call("CLIENT", "ID")
r2.call("CLIENT", "KILL", "ID", my_id.to_s)
dropped = false
begin
  r.call("PING")
rescue SpinKick::ConnectionError
  dropped = true
end
check "detects dropped connection", dropped, true
r.reconnect!
check "reconnects cleanly", r.call("PING"), "PONG"

begin
  r.pipeline([["BADCOMMAND"], ["ECHO", "stale"]])
rescue SpinKick::CommandError
  check "pipeline error discards pending replies", r.call("PING"), "PONG"
end
begin
  invalid = SpinKick::RedisClient.new(url, db: 2147483647)
  invalid.connect
rescue SpinKick::CommandError
  check "failed SELECT closes socket", invalid.connected?, false
end

# Shutdown / close
r.close
r2.close
closed_err = false
begin
  r.call("PING")
rescue SpinKick::ConnectionError
  closed_err = true
end
check "closed client rejects calls", closed_err, true

puts $failures == 0 ? "all redis client checks pass" : "#{$failures} checks failed"
exit($failures == 0 ? 0 : 1)
