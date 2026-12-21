# frozen_string_literal: true

module LaravelCloud
  module ManagedQueues
    class Execution
      attr_reader :job_id, :job_class_name
      attr_reader :attempts, :started_at, :duration_ms, :error

      def self.rejected(message, error)
        new(message, rejection: error)
      end

      def self.admitted(message, job_class)
        new(message, job_class:)
      end

      def initialize(message, job_class: nil, rejection: nil)
        # The job can mutate strings from the deserialized payload.
        @job_id = message.job_id.dup
        @job_class_name = message.job_class_name.dup
        @job_class = job_class
        @error = rejection
        @started_at = Time.now.utc
        @attempts = message.executions
      end
      private_class_method :new

      def rejected?
        @job_class.nil?
      end

      def perform(data)
        @attempts += 1

        started_clock = Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond)
        begin
          ActiveJob::Base.execute(data)
        rescue StandardError => error
          @error = error
          raise
        ensure
          @duration_ms = (Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond) - started_clock).round
        end
      end

      def dashboard_outcome
        error ? :failed : :processed
      end
    end
  end
end
