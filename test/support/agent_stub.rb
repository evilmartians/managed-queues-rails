# frozen_string_literal: true

require "fileutils"
require "json"
require "socket"
require "tmpdir"

module TestSockets
  class AgentStub
    attr_reader :path, :requests

    def initialize(deliveries = [], result_status: 200, next_status: 200, &poll)
      @poll = poll || deliveries.dup.method(:shift)
      @result_status = result_status
      @next_status = next_status
      @requests = []
      @directory = Dir.mktmpdir("mq-", "/tmp")
      @path = File.join(@directory, "agent")
      @server = UNIXServer.new(path)
      @thread = Thread.new do
        loop do
          socket = @server.accept
          handle(socket)
        ensure
          socket&.close
        end
      rescue IOError, Errno::EBADF
        raise unless @server.closed?
      end
    end

    def close
      @server.close
      @thread.join(2) || raise("Agent failed to stop")
    ensure
      FileUtils.remove_entry(@directory)
    end

    def results
      requests.filter_map { |_, _, body| body&.values_at("status", "delay") }
    end

    private

    def handle(socket)
      headers = socket.gets("\r\n\r\n")
      method, path = headers.lines.first.split
      size = headers[/^Content-Length: (\d+)/i, 1].to_i
      body = JSON.parse(socket.read(size)) if size.positive?
      @requests << [method, path, body]
      status, payload =
        case [method, path]
        when ["GET", "/next"] then next_message
        when ["POST", "/result"] then [@result_status, ""]
        else [404, ""]
        end
      return if status == :drop

      socket.write(
        "HTTP/1.1 #{status} Stub\r\nContent-Length: #{payload.bytesize}\r\nConnection: close\r\n\r\n#{payload}"
      )
    end

    def next_message
      return [@next_status, ""] if @next_status != 200

      item = @poll.call
      return [204, ""] unless item

      [200, item.is_a?(String) ? item : JSON.generate(item)]
    end
  end
end
