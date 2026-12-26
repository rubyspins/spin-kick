# frozen_string_literal: true

require "spin_kick"
require "spin-kick"

$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{ok ? "" : " (expected #{expected})"}"
end

check "init_count", SpinKick.init_count, 1
check "no spinoff loaded", defined?(Spinoff).nil?, true

# Codec round-trip with newlines, colons, empty strings, and nil
packed = SpinKick::Codec.pack(["k:1", "notify", "line1\nline2:ok", "1", nil])
unpacked = SpinKick::Codec.unpack(packed)
check "codec length", unpacked.length, 5
check "codec key", unpacked[0], "k:1"
check "codec payload", unpacked[2], "line1\nline2:ok"
check "codec nil field", unpacked[4].nil?, true

fields = ["仕事", "notify", "🌸:お知らせ", "2", "id"]
check "codec counts bytes after multibyte fields", SpinKick::Codec.unpack(SpinKick::Codec.pack(fields)) == fields, true

# Correlation ID validation
check "valid correlation_id", SpinKick.valid_correlation_id?("req-42_a.b:1"), true
check "rejects blank correlation_id", SpinKick.valid_correlation_id?(""), false
check "rejects newline correlation_id", SpinKick.valid_correlation_id?("a\nb"), false

# Never downgrade TLS or silently select a different database or user.
invalid_urls = 0
["rediss://:secret@localhost/0", "redis://localhost/typo", "redis://other:secret@localhost", "redis://localhost:0"].each do |url|
  begin
    SpinKick::RedisClient.parse_url(url)
  rescue ArgumentError
    invalid_urls += 1
  end
end
check "rejects unsupported Redis URLs", invalid_urls, 4

# URL parsing
parsed = SpinKick::RedisClient.parse_url("redis://:secret@127.0.0.1:6380/2")
check "parse_url host", parsed[0], "127.0.0.1"
check "parse_url port", parsed[1], 6380
check "parse_url db", parsed[2], 2
check "parse_url password", parsed[3], "secret"

# Backoff and clock
backoff = SpinKick::Backoff.new(1000, 5000)
check "backoff delays", [backoff.delay_ms(1), backoff.delay_ms(2), backoff.delay_ms(3), backoff.delay_ms(4)].join(","), "1000,2000,4000,5000"
clock = SpinKick::ManualClock.new(10_000)
clock.advance(250)
check "manual clock", clock.now_ms, 10_250

# Job and Info redaction
job = SpinKick::Job.new("7", "order-7", "notify", '{"email":"ada@example.test"}', 1, 2, "tok-1", "req-7")
check "job attempt_id", job.attempt_id, "7:2"
redacted = SpinKick::Info.new("7", "order-7", "notify", "failed", 2, 5, 10_250, "StandardError: ada@example.test", "StandardError", job.payload, "req-7", false)
revealed = SpinKick::Info.new("7", "order-7", "notify", "failed", 2, 5, 10_250, "StandardError: ada@example.test", "StandardError", job.payload, "req-7", true)
check "info redacts payload", redacted.payload, "[redacted 28 bytes]"
check "info redacts error", redacted.last_error, "StandardError"
check "info reveals payload", revealed.payload.include?("ada@example.test"), true
check "info reveals error", revealed.last_error, "StandardError: ada@example.test"

# Registry
class EchoHandler
  def perform(job) = job.payload
end
reg = SpinKick::Registry.new.register("echo", EchoHandler.new)
check "registry names", reg.names.join(","), "echo"
dup_err = false
begin
  reg.register("echo", EchoHandler.new)
rescue ArgumentError
  dup_err = true
end
check "registry rejects duplicate", dup_err, true

puts $failures == 0 ? "all unit checks pass" : "#{$failures} checks failed"
exit($failures == 0 ? 0 : 1)
