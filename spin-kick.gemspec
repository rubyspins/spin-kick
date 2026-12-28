# frozen_string_literal: true

require_relative "lib/spin_kick/version"

Gem::Specification.new do |spec|
  spec.name = "spin-kick"
  spec.version = SpinKick::VERSION
  spec.authors = ["SpinKick contributors"]
  spec.summary = "Reliable Redis background jobs for CRuby and Spinel"
  spec.description = "At-least-once Redis job queue using atomic Lua scripts, active lease " \
                     "tracking, fencing claim tokens, bounded backoff retries, and operator " \
                     "inspection. Runs on CRuby and compiles natively with Spinel, with " \
                     "no runtime gem dependencies."
  spec.license = "MIT"
  spec.homepage = "https://github.com/rubyspins/spin-kick"
  spec.metadata = {
    "changelog_uri" => "https://github.com/rubyspins/spin-kick/blob/main/CHANGELOG.md",
    "source_code_uri" => "https://github.com/rubyspins/spin-kick",
"rubygems_mfa_required" => "true"
  }
  spec.required_ruby_version = ">= 3.3"

  spec.files = [
    "CHANGELOG.md",
    "LICENSE",
    "README.md",
    "spin.toml",
    "spin-kick.rb",
    "spin_kick.rb",
    *Dir.glob("docs/**/*.md", base: __dir__).sort,
    *Dir.glob("examples/**/*.rb", base: __dir__).sort,
    *Dir.glob("lib/**/*.rb", base: __dir__).sort,
    *Dir.glob("sig/**/*.rbs", base: __dir__).sort
  ].uniq
  spec.require_paths = ["lib"]
  spec.add_development_dependency "rbs", ">= 3.4", "< 5"
end
