# frozen_string_literal: true

require "json"
require "socket"

module LaravelCloud
  module ManagedQueues
    class Events
      TIMEOUT = 2
      # Match Laravel's one-line preview limit, also used by Queue::Observer in laravel-cloud-rails.
      PREVIEW_LENGTH = 1001

      def initialize(path)
        @path = path
      end

      def emit(type, queue, at: Time.now.utc, duration_ms: nil)
        publish("queue") do
          event = { "_cloud_event" => "queue", "type" => type, "queue" => queue, "timestamp" => format_time(at) }
          event["duration_ms"] = duration_ms unless duration_ms.nil?
          event
        end
      end

      def failed_job(queue, message, execution, id:, message_id:)
        error = execution.error
        publish(
          "failed_job",
          retry_connection: true,
          job_class: execution.job_class_name,
          job_id: execution.job_id,
          message_id: message_id,
          queue: queue,
          error_class: error.class
        ) do
          text = failure_text(error, execution)
          headline = "#{error.class}: #{text}"
          if (retry_error = execution.worker_retry_error)
            reason = "Worker retry failed (#{retry_error.cause.class})"
            headline += "\n#{reason}"
            text = "#{reason}. #{text}"
          end
          preview = exception_preview(error, text)
          {
            "_cloud_event" => "failed_job", "id" => id, "queue" => queue,
            "started_at" => format_time(execution.started_at),
            "attempts" => execution.attempts, "payload" => message.failure_body,
            "exception_preview" => preview[0, PREVIEW_LENGTH],
            "job_name" => message.job_name,
            "exception" => ([headline] + Array(error.backtrace).map { |line| utf8(line) }).join("\n"),
          }
        end
      end

      private

      def failure_text(error, execution)
        text = utf8(error.message)
        return text unless execution.uncertain_dispatch?

        # A later application error can mask the lost response in the exception itself.
        "SQS may have accepted a replacement. Check for another delivery before retrying. #{text}"
      end

      def exception_preview(error, text)
        location = error.backtrace_locations&.first
        preview = text.empty? ? error.class.to_s : "#{error.class}: #{text}"
        preview += " in #{utf8(location.absolute_path || location.path)}:#{location.lineno}" if location
        preview
      end

      def publish(type, retry_connection: false, **diagnostic_fields)
        return if @path.nil?

        write(JSON.generate(yield) << "\n", retry_connection: retry_connection)
      rescue StandardError => error
        # A monitoring write is outside the outcome of an enqueue or delivery.
        details = diagnostic_fields.map { |key, value| " #{key}=#{value.inspect}" }.join
        ManagedQueues.log_warning("could not send #{type} event (#{error.class})#{details}")
      end

      def write(line, retry_connection:)
        connected = false
        Addrinfo.unix(@path).connect(timeout: TIMEOUT) do |socket|
          connected = true
          socket.timeout = TIMEOUT
          socket.write(line)
        end
      rescue SystemCallError, IOError, SocketError
        # Retry only a failed_job connection before writing, with the same serialized line.
        raise if connected || !retry_connection

        retry_connection = false
        retry
      end

      def format_time(time)
        time.utc.strftime("%Y-%m-%d %H:%M:%S.%6N")
      end

      def utf8(value)
        text = value.to_s
        return text.dup.force_encoding(Encoding::UTF_8).scrub if text.encoding == Encoding::BINARY

        text.encode(Encoding::UTF_8, invalid: :replace, undef: :replace)
      end
    end
  end
end
