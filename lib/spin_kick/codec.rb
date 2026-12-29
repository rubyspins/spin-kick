# frozen_string_literal: true
# strict: true

module SpinKick
  CORRELATION_ID_MAX_BYTES = 128

  # Bounded safe ASCII allowlist (1..128 bytes of [A-Za-z0-9._:-]) matching SpinJobs.
  def self.valid_correlation_id?(value)
    return false unless value.is_a?(String)

    len = value.bytesize
    return false if len == 0 || len > CORRELATION_ID_MAX_BYTES

    i = 0
    while i < len
      b = value.getbyte(i)
      ok = (b >= 48 && b <= 57) || (b >= 65 && b <= 90) || (b >= 97 && b <= 122) ||
           b == 45 || b == 46 || b == 58 || b == 95
      return false unless ok

      i += 1
    end
    true
  end

  # Binary-safe length-prefixed field codec. Handles arbitrary UTF-8 or binary payloads
  # (newlines, pipes, NUL bytes) with no JSON gem dependency on CRuby or Spinel.
  module Codec
    def self.pack(fields)
      out = +""
      i = 0
      while i < fields.length
        v = fields[i]
        if v.nil?
          out << "-1:"
        else
          s = v.to_s
          out << "#{s.bytesize}:#{s}"
        end
        i += 1
      end
      out
    end

    def self.unpack(blob)
      fields = []
      pos = 0
      total = blob.bytesize
      while pos < total
        colon = pos
        colon += 1 while colon < total && blob.getbyte(colon) != 58
        break if colon == total

        len_str = blob.byteslice(pos, colon - pos)
        len = len_str.to_i
        pos = colon + 1
        if len < 0
          fields << nil
        else
          fields << blob.byteslice(pos, len)
          pos += len
        end
      end
      fields
    end
  end
end
