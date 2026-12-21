# frozen_string_literal: true

require "active_support/notifications"
require "json"
require "net/http"
require "socket"

module LaravelCloud
  module ManagedQueues
    class Agent
      class InvalidResponse < InvalidDelivery; end

      NEXT_TIMEOUT = 65
      RESULT_TIMEOUT = 10

      Delivery = Data.define(:message_id, :receipt_handle, :queue_url, :queue, :body, :receive_count) do
        def fifo?
          Configuration.fifo?(queue_url)
        end

        def diagnostic_fields
          "queue=#{queue.inspect} message_id=#{message_id.inspect}"
        end
      end

      def initialize(config)
        @config = config
      end

      def next_message
        response = request(Net::HTTP::Get.new("/next"), timeout: NEXT_TIMEOUT)
        return if response.code == "204"
        raise AgentError, "Agent rejected GET /next (HTTP #{response.code})" if response.code != "200"

        parse_delivery(response.body.to_s)
      rescue JSON::ParserError
        # The parser error can include the delivery body or receipt handle.
        raise InvalidResponse, "Agent returned invalid JSON from /next", cause: nil
      end

      def report_delivery(delivery, job_id:, release_in: nil)
        # Agent closes terminal deliveries as processed, including failures reported to Cloud.
        status = release_in ? "released" : "processed"
        post = Net::HTTP::Post.new("/result", "Content-Type" => "application/json")
        post.body = JSON.generate({
          "messageId" => delivery.message_id,
          "receiptHandle" => delivery.receipt_handle,
          "status" => status,
          "delay" => release_in,
        }.compact)

        # Notification subscribers may edit these strings in place. Keep the IDs used after ACK intact.
        report(
          post,
          queue: delivery.queue.dup,
          job_id: job_id&.dup,
          message_id: delivery.message_id.dup,
          requested_status: status,
          receive_count: delivery.receive_count
        )
      end

      private

      def parse_delivery(json)
        payload = JSON.parse(json)
        raise InvalidResponse, "Agent delivery must be a JSON object" unless payload.is_a?(Hash)

        fields = payload.values_at("messageId", "receiptHandle", "queueUrl", "body")
        unless fields.all? { |value| value.is_a?(String) && !value.empty? }
          raise InvalidResponse, "Agent delivery requires a message ID, receipt handle, queue URL and body"
        end

        attributes = payload.fetch("attributes", {})
        raise InvalidResponse, "Agent delivery attributes must be an object" unless attributes.is_a?(Hash)

        message_id, receipt_handle, queue_url, body = fields
        Delivery.new(
          message_id:, receipt_handle:, queue_url:, body:, queue: @config.queue_name(queue_url),
          receive_count: normalize_receive_count(attributes["ApproximateReceiveCount"])
        )
      end

      def normalize_receive_count(value)
        value = value.to_i(10) if value.is_a?(String) && /\A[0-9]+\z/.match?(value)
        value if value.is_a?(Integer) && value.positive?
      end

      def report(post, **payload)
        outcome = :unavailable
        started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond)
        # A lost response or a 5xx doesn't tell us whether the Agent applied the result.
        response = request(post, timeout: RESULT_TIMEOUT, on_connect: -> { outcome = :unknown })
        if response.is_a?(Net::HTTPSuccess)
          outcome = :accepted
          return
        end

        outcome = :rejected if response.is_a?(Net::HTTPClientError)
        raise AgentError, "Agent rejected POST /result (HTTP #{response.code})"
      ensure
        elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond) - started_at
        notify_result(payload.merge(outcome: outcome, http_status: response&.code&.to_i, duration_ms: elapsed))
      end

      def notify_result(payload)
        ActiveSupport::Notifications.instrument("agent_result.laravel_cloud", payload)
      rescue StandardError => error
        # A broken subscriber must never replace the transport error or undo a successful POST.
        ManagedQueues.log_warning("agent result notification failed (#{error.class})")
      end

      def request(request, timeout:, on_connect: nil)
        # The host is for the HTTP header. The third argument disables environment proxies on this local connection.
        http = UnixHTTP.new("localhost", nil, nil)
        http.socket_path = @config.agent_socket
        http.open_timeout = 2
        http.read_timeout = timeout
        http.write_timeout = timeout
        http.max_retries = 0
        http.start do |connection|
          on_connect&.call
          connection.request(request)
        end
      rescue IOError, SystemCallError, SocketError, Timeout::Error,
             Net::HTTPBadResponse, Net::HTTPHeaderSyntaxError, ArgumentError => error
        # A malformed status line or header can contain private response data.
        raise AgentError, "Agent request #{request.method} #{request.path} failed (#{error.class})", cause: nil
      end

      class UnixHTTP < Net::HTTP
        attr_writer :socket_path

        private

        def connect
          io = Addrinfo.unix(@socket_path).connect(timeout: open_timeout)
          @socket = Net::BufferedIO.new(io, read_timeout: read_timeout, write_timeout: write_timeout)
        end
      end
      private_constant :UnixHTTP
    end
  end
end
