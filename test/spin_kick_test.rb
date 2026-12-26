# frozen_string_literal: true

require "spin_kick"

puts "version=#{SpinKick::VERSION}"
puts "init_count=#{SpinKick.init_count}"
puts "ascii=#{SpinKick.label("ruby")}"
puts "trimmed=#{SpinKick.label("  spinel  ")}"
puts "unicode=#{SpinKick.label("ルビー ruby")}"
puts "tags=#{SpinKick.join_tags(["ruby", "", "  ", "ルビー", nil, "native"])}"
puts "empty_tags=#{SpinKick.join_tags([])}"

begin
  SpinKick.label("   ")
  puts "blank_error=missed"
rescue ArgumentError => e
  puts "blank_error=#{e.message}"
end

begin
  SpinKick.label(nil)
  puts "nil_error=missed"
rescue ArgumentError => e
  puts "nil_error=#{e.message}"
end
