# frozen_string_literal: true

require "active_job"
require "json"
require "time"

module LaravelCloud
  module ManagedQueues
    class Message
      class MissingJobClass < InvalidDelivery; end
      class JobClassLoadError < InvalidDelivery; end

      JOB_CLASS_NAME = /\A[A-Z][A-Za-z0-9_]*(?:::[A-Z][A-Za-z0-9_]*)*\z/

      attr_reader :job_name, :job_class_name, :worker_retries, :fair_group_id

      def self.seconds_until(time, from:)
        (time.to_r - from.to_r).ceil
      end

      def self.encode(payload)
        body = JSON.generate(payload)
        raise InvalidDispatch, "Invalid JSON body for Managed Queues", cause: nil unless decode(body)

        body
      rescue InvalidDelivery => error
        raise InvalidDispatch, error.message, cause: nil
      rescue JSON::GeneratorError, JSON::NestingError
        raise InvalidDispatch, "Could not encode Managed Queues job body as JSON", cause: nil
      end

      # A valid JSON payload with an invalid schema may need a different worker version.
      def self.decode(body)
        payload = JSON.parse(body)
      rescue JSON::NestingError
        raise InvalidDelivery, "Managed Queues job body exceeds the JSON nesting limit"
      rescue JSON::ParserError
        nil
      else
        new(body, payload)
      end

      def initialize(body, payload)
        @body = body
        @data = payload["data"] if payload.is_a?(Hash)
        validate_job_data
        validate_execution_counts
        read_schedule

        @job_class_name = @data["job_class"]
        valid_class_name = @job_class_name.is_a?(String) && JOB_CLASS_NAME.match?(@job_class_name)
        raise InvalidDelivery, "Invalid job_class in Managed Queues job body" unless valid_class_name

        @worker_retries = payload["worker_retries"]
        if payload.key?("worker_retries") && !nonnegative_integer?(@worker_retries)
          raise InvalidDelivery, "Invalid worker_retries in Managed Queues job body"
        end

        @job_name = payload["displayName"].to_s
        group = payload["fair_group_id"]
        @fair_group_id = group if nonempty_string?(group)
      end
      private_class_method :new

      def resolve_job_class
        allowed = ManagedQueues.allowed_job_classes
        if allowed && !allowed.include?(@job_class_name)
          raise InvalidDelivery, "Job class is not in the allowed job classes"
        end

        klass = Object
        @job_class_name.split("::").each do |part|
          break unless Module === klass

          # Only follow constants defined in this namespace, including registered autoloads.
          unless klass.const_defined?(part, false)
            raise MissingJobClass, "Job class #{@job_class_name} is not defined"
          end

          klass = load_constant(klass, part)
        end
        return klass if Class === klass && klass < ActiveJob::Base

        raise InvalidDelivery, "Job class must be an Active Job subclass"
      end

      def execution_data(message_id)
        # Give the job its current SQS ID without sharing the string used for ACK.
        @data.merge("provider_job_id" => message_id.dup)
      end

      def job_id
        @data.fetch("job_id")
      end

      def executions
        @data["executions"].to_i
      end

      def long_delay?
        @long_delay
      end

      def release_delay
        return unless long_delay?

        remaining = self.class.seconds_until(@scheduled_at, from: Time.now.utc)
        remaining if remaining.positive?
      end

      def worker_retry_body(at:, backoff:, attempts:)
        # Application code can mutate nested objects passed to Active Job.
        payload = JSON.parse(@body)
        data = payload.fetch("data")
        data["executions"] = attempts if attempts.positive?
        data["enqueued_at"] = at.iso8601(9)
        data["scheduled_at"] = backoff.positive? ? (at + backoff).iso8601(9) : nil
        payload["worker_retries"] = worker_retries.to_i + 1
        JSON.generate(payload)
      end

      def failure_body
        payload = JSON.parse(@body)
        payload.delete("worker_retries")
        payload.fetch("data").merge!("executions" => 0, "exception_executions" => {}, "scheduled_at" => nil)
        JSON.generate(payload)
      end

      private

      def validate_job_data
        valid_data = @data.is_a?(Hash) && nonempty_string?(@data["job_id"]) && @data["arguments"].is_a?(Array)
        raise InvalidDelivery, "Invalid job body for Managed Queues" unless valid_data
        return if nonempty_string?(@data["queue_name"])

        raise InvalidDelivery, "Invalid queue_name in Managed Queues job body"
      end

      def load_constant(namespace, name)
        namespace.const_get(name, false)
      rescue StandardError, LoadError, SyntaxError => error
        # The original exception can include source code or payload data.
        raise JobClassLoadError, "Job class #{@job_class_name} failed to load (#{error.class})", cause: nil
      end

      def validate_execution_counts
        executions = @data["executions"]
        if !executions.nil? && !nonnegative_integer?(executions)
          raise InvalidDelivery, "Invalid execution count in Managed Queues job body"
        end

        counts = @data["exception_executions"]
        return if counts.nil? || counts.is_a?(Hash)

        raise InvalidDelivery, "Invalid exception_executions in Managed Queues job body"
      end

      def read_schedule
        enqueued_at = serialized_time("enqueued_at")
        @scheduled_at = serialized_time("scheduled_at")
        return if enqueued_at.nil? || @scheduled_at.nil?

        @long_delay = self.class.seconds_until(@scheduled_at, from: enqueued_at) > MAX_DELAY_SECONDS
      end

      def serialized_time(field)
        value = @data[field]
        return if value.nil?

        Time.iso8601(value)
      rescue ArgumentError, TypeError
        raise InvalidDelivery, "Invalid #{field} in Managed Queues job body", cause: nil
      end

      def nonnegative_integer?(value)
        value.is_a?(Integer) && value >= 0
      end

      def nonempty_string?(value)
        value.is_a?(String) && !value.empty?
      end
    end
  end
end
