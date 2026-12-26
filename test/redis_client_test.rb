# frozen_string_literal: true

require_relative "../lib/spin_kick/redis"

url = ARGV[0] || "redis://127.0.0.1:6379/0"
$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{ok ? "" : " (expected #{expected})"}"
end

r = SpinKick::RedisClient.new(url)
check "ping", r.call("PING"), "PONG"
check "set/get", [r.call("SET", "sk:k1", "hello\r\nworld"), r.call("GET", "sk:k1")].join("|"), "OK|hello\r\nworld"
check "nil bulk", r.call("GET", "sk:missing").nil?, true

# Pipeline
cmds = []
10.times { |i| cmds << ["RPUSH", "sk:pipe", "v#{i}"] }
res = r.pipeline(cmds)
check "pipeline 10 pushes", res.last, 10
check "llen after pipeline", r.call("LLEN", "sk:pipe"), 10

# Lua script (EVALSHA auto-load)
script = "return tonumber(ARGV[1]) + tonumber(ARGV[2])"
# Pre-load to get sha cleanly without digest dependency
sha = r.call("SCRIPT", "LOAD", script)
check "eval_script cached", r.eval_script(sha, script, [], ["19", "23"]), 42

# Blocking read: immediate hit + timeout on empty
r.call("LPUSH", "sk:ready", "job-1")
moved = r.call("BLMOVE", "sk:ready", "sk:active", "RIGHT", "LEFT", "0.1")
check "blmove immediate", moved, "job-1"
timed_out = r.call("BLMOVE", "sk:ready", "sk:active", "RIGHT", "LEFT", "0.05")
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
