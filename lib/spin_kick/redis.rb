# frozen_string_literal: true

require "socket"

module SpinKick
  class Error < StandardError; end
  class ConnectionError < Error; end
  class CommandError < Error; end

  # Minimal, zero-dependency RESP2 Redis client that runs identically on CRuby
  # and Spinel native binaries. Supports pipelining, Lua script caching (EVALSHA),
  # blocking reads, URL auth/db selection, and reconnect.
  class RedisClient
    attr_reader :host, :port, :db

    def initialize(url = "redis://127.0.0.1:6379/0", host: nil, port: nil, db: nil, password: nil)
      parsed_host, parsed_port, parsed_db, parsed_password = RedisClient.parse_url(url)
      @host = host.nil? ? parsed_host : host
      @port = port.nil? ? parsed_port : port
      @db = db.nil? ? parsed_db : db
      @password = password.nil? ? parsed_password : password
      @sock = nil
      @closed = false
    end

    def self.parse_url(url)
      s = url.to_s
      if s.include?("://") && !s.start_with?("redis://")
        raise ArgumentError, "SpinKick only supports plain redis:// connections"
      end
      s = s[8..-1] if s.start_with?("redis://")
      password = nil
      at = s.index("@")
      unless at.nil?
        userinfo = s[0...at]
        s = s[(at + 1)..-1]
        colon = userinfo.index(":")
        if !colon.nil? && colon > 0 && userinfo[0...colon] != "default"
          raise ArgumentError, "named Redis ACL users are not supported"
        end
        password = colon.nil? ? userinfo : userinfo[(colon + 1)..-1]
      end
      db = 0
      slash = s.index("/")
      unless slash.nil?
        db_str = s[(slash + 1)..-1]
        unless db_str.empty?
          db = db_str.to_i
          raise ArgumentError, "invalid Redis database" if db < 0 || db.to_s != db_str
        end
        s = s[0...slash]
      end
      host = "127.0.0.1"
      port = 6379
      colon = s.rindex(":")
      if colon.nil?
        host = s unless s.empty?
      else
        h = s[0...colon]
        p_str = s[(colon + 1)..-1]
        host = h unless h.empty?
        port = p_str.to_i
        raise ArgumentError, "invalid Redis port" if port < 1 || port > 65535 || port.to_s != p_str
      end
      [host, port, db, password]
    end

    def connected?
      !@sock.nil? && !@closed
    end

    def connect
      close_socket
      @closed = false
      begin
        @sock = TCPSocket.new(@host, @port)
        @sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
      rescue StandardError => e
        @sock = nil
        raise ConnectionError, "failed to connect to #{@host}:#{@port}: #{e.message}"
      end
      begin
        call("AUTH", @password) unless @password.nil? || @password.empty?
        call("SELECT", @db.to_s) if @db > 0
      rescue StandardError
        close_socket
        raise
      end
      self
    end

    def reconnect!
      close_socket
      connect
    end

    def close
      @closed = true
      close_socket
      nil
    end

    # Sends one RESP2 command and returns its parsed reply.
    # Reconnects once automatically if the socket was not yet opened or dropped before write.
    def call(*args)
      ensure_connected
      payload = encode_command(args)
      begin
        @sock.write(payload)
        read_reply
      rescue CommandError
        raise
      rescue StandardError => e
        close_socket
        raise ConnectionError, "redis I/O error: #{e.message}"
      end
    end

    # Sends an Array of commands (each an Array of arguments) in a single write
    # and reads all replies in order.
    def pipeline(commands)
      return [] if commands.empty?
      ensure_connected
      buf = +""
      i = 0
      while i < commands.length
        buf << encode_command(commands[i])
        i += 1
      end
      begin
        @sock.write(buf)
        results = []
        j = 0
        while j < commands.length
          results << read_reply
          j += 1
        end
        results
      rescue CommandError
        # Unread replies must never be mistaken for the next command's reply.
        close_socket
        raise
      rescue StandardError => e
        close_socket
        raise ConnectionError, "redis pipeline I/O error: #{e.message}"
      end
    end

    # Executes a Lua script via EVALSHA, automatically loading it via SCRIPT LOAD
    # on NOSCRIPT.
    def eval_script(sha, script, keys, args)
      cmd = ["EVALSHA", sha, keys.length.to_s]
      i = 0
      while i < keys.length
        cmd << keys[i].to_s
        i += 1
      end
      j = 0
      while j < args.length
        cmd << args[j].to_s
        j += 1
      end
      begin
        call_array(cmd)
      rescue CommandError => e
        if e.message.start_with?("NOSCRIPT")
          call("SCRIPT", "LOAD", script)
          call_array(cmd)
        else
          raise
        end
      end
    end

    # Cache the parts of a hot script call that are identical across requests.
    def script_prefix(sha, keys, arg_count)
      header = ["EVALSHA", sha, keys.length.to_s] + keys
      encode_arguments(+"*#{header.length + arg_count}\r\n", header)
    end

    def eval_with_prefix(prefix, script, args)
      request = encode_arguments(prefix.dup, args)
      write_request(request)
    rescue CommandError => e
      raise unless e.message.start_with?("NOSCRIPT")

      call("SCRIPT", "LOAD", script)
      write_request(request)
    end

    def call_array(args)
      write_request(encode_command(args))
    end

    private

    def write_request(payload)
      ensure_connected
      begin
        @sock.write(payload)
        read_reply
      rescue CommandError
        raise
      rescue StandardError => e
        close_socket
        raise ConnectionError, "redis I/O error: #{e.message}"
      end
    end

    def ensure_connected
      raise ConnectionError, "redis client is closed" if @closed
      connect if @sock.nil?
    end

    def close_socket
      unless @sock.nil?
        begin
          @sock.close
        rescue StandardError
          nil
        end
        @sock = nil
      end
    end

    def encode_command(args)
      encode_arguments(+"*#{args.length}\r\n", args)
    end

    def encode_arguments(out, args)
      i = 0
      while i < args.length
        s = args[i].to_s
        out << "$#{s.bytesize}\r\n"
        out << s
        out << "\r\n"
        i += 1
      end
      out
    end

    def read_line
      line = @sock.gets("\r\n")
      raise ConnectionError, "unexpected EOF from redis" if line.nil?
      line.byteslice(0, line.bytesize - 2)
    end

    def read_exact(n)
      buf = @sock.read(n)
      raise ConnectionError, "unexpected EOF reading #{n} bytes from redis" if buf.nil? || buf.bytesize < n
      buf
    end

    def read_reply
      line = read_line
      prefix = line.getbyte(0)
      rest = line.byteslice(1, line.bytesize - 1)
      if prefix == 43 # '+' Simple String
        rest
      elsif prefix == 45 # '-' Error
        raise CommandError, rest
      elsif prefix == 58 # ':' Integer
        rest.to_i
      elsif prefix == 36 # '$' Bulk String
        len = rest.to_i
        return nil if len < 0
        data = read_exact(len + 2)
        data.byteslice(0, len)
      elsif prefix == 42 # '*' Array
        count = rest.to_i
        return nil if count < 0
        arr = []
        i = 0
        while i < count
          arr << read_reply
          i += 1
        end
        arr
      else
        raise ConnectionError, "unknown RESP prefix: #{line.inspect}"
      end
    end
  end
end
