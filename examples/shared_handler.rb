# frozen_string_literal: true

# Demonstrates a single handler class running identically on BOTH SpinJobs (SQLite/PostgreSQL)
# and SpinKick (Redis). Connection setup stays separate; direct Redis enqueue does not
# participate in an application's SQL transaction.
#
# Run with SpinKick:
#   REDIS_URL=redis://127.0.0.1:6379/0 ruby -I lib examples/shared_handler.rb kick
#
# Run with SpinJobs (requires spin-jobs and spin-off on load path):
#   ruby -I ../spin-jobs/lib examples/shared_handler.rb jobs

class NotificationHandler
  def perform(job)
    puts "delivered key=#{job.key} attempt=#{job.attempt_id} payload=#{job.payload}"
  end
end

engine = ARGV[0] || "kick"
handler = NotificationHandler.new

if engine == "kick"
  require "spin_kick"
  url = ENV.fetch("REDIS_URL", "redis://127.0.0.1:6379/0")
  redis = SpinKick.connect(url)
  queue = SpinKick::Queue.new(redis, namespace: "shared_example")
  # Counts accepted jobs and skips keys still within their deduplication window.
  queue.enqueue_many("notify", %w[welcome-42 welcome-43],
                     ['{"user":42,"kind":"welcome"}', '{"user":43,"kind":"welcome"}'])
  # To run this handler concurrently, register it with SpinKick::Pool.
  registry = SpinKick::Registry.new.register("notify", handler)
  SpinKick::Worker.new(queue, registry).drain(10)
  redis.close
elsif engine == "jobs"
  require "spinoff"
  require "spin_jobs"
  db = Spinoff.sqlite(":memory:")
  SpinJobs.install(db)
  queue = SpinJobs::Queue.new(db)
  queue.enqueue("welcome-42", "notify", '{"user":42,"kind":"welcome"}')
  registry = SpinJobs::Registry.new.register("notify", handler)
  SpinJobs::Worker.new(queue, registry).drain(10)
  db.close
else
  abort "usage: ruby examples/shared_handler.rb [kick|jobs]"
end
