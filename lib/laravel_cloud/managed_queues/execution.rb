# frozen_string_literal: true

module LaravelCloud
  module ManagedQueues
    class Execution
      KEY = :activejob_laravel_cloud_execution
      TERMINAL_EVENTS = /\A(?:retry_stopped|discard)\.active_job\z/

      attr_reader :job_id, :job_class_name, :worker, :worker_retries
      attr_reader :attempts, :started_at, :duration_ms, :error

      def self.track_terminal_events(worker, &block)
        ActiveSupport::Notifications.subscribed(TerminalListener.new(worker), TERMINAL_EVENTS, &block)
      end

      # Enqueue callbacks can run in a different Fiber on the same worker thread.
      def self.current
        Thread.current.thread_variable_get(KEY)
      end

      def self.current_for(job)
        execution = current
        execution if execution&.matches?(job)
      end

      def self.stopping?
        current&.worker&.stopping? || false
      end

      def self.rejected(message, error)
        new(message, rejection: error)
      end

      def self.admitted(message, job_class, worker:)
        new(message, job_class:, worker:)
      end

      def initialize(message, job_class: nil, worker: nil, rejection: nil)
        # The job can mutate strings from the deserialized payload.
        @job_id = message.job_id.dup
        @job_class_name = message.job_class_name.dup
        @job_class = job_class
        @worker = worker
        @worker_retries = message.worker_retries
        @error = rejection
        @started_at = Time.now.utc
        @attempts = message.executions
      end
      private_class_method :new

      def rejected?
        @job_class.nil?
      end

      def matches?(job)
        # The name in the original message can be an alias.
        @job_id == job.job_id && @job_class == job.class
      end

      def perform(data)
        @attempts += 1

        started_clock = Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond)
        previous = Execution.current
        begin
          Thread.current.thread_variable_set(KEY, self)
          ActiveJob::Base.execute(data)
        rescue StandardError => error
          @error = error
          raise
        ensure
          Thread.current.thread_variable_set(KEY, previous)
          @duration_ms = (Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond) - started_clock).round
        end
      end

      # Reject nested calls before entering the outer dispatch's error handling and cleanup.
      def with_dispatch
        raise error if uncertain_dispatch?
        raise ActiveJob::EnqueueError, "A replacement was already accepted for this delivery" if replacement_accepted?

        if @dispatching
          @dispatching = :conflict
          raise ActiveJob::EnqueueError, "Cannot enqueue this job during its own dispatch"
        end

        @dispatching = :active
        begin
          yield
        ensure
          @dispatching = nil
        end
      end

      # Rails can swallow the nested enqueue error after changing the outer job's queue or priority.
      def check_serialization!
        raise ActiveJob::EnqueueError, "Cannot retry a job during its own serialization" if @dispatching == :conflict
      end

      def replacement_accepted!
        @retry_decision = :accepted
        @error = nil
      end

      def enqueue_failed!(error, uncertain:)
        @error = error
        @retry_decision = uncertain ? :uncertain : :no_worker_retry
        nil
      end

      def uncertain_dispatch?
        @retry_decision == :uncertain
      end

      def worker_retry_allowed?
        return false unless error
        return false if @retry_decision
        return error.is_a?(Message::MissingJobClass) if rejected?
        return false if error.is_a?(InvalidDispatch)

        if defined?(ActiveJob::Continuation::ResumeLimitError) && error.is_a?(ActiveJob::Continuation::ResumeLimitError)
          return false
        end

        true
      end

      def dashboard_outcome
        return :released if replacement_accepted?

        error ? :failed : :processed
      end

      def rails_terminal!
        return if replacement_accepted? || uncertain_dispatch?

        @retry_decision = :no_worker_retry
      end

      private

      def replacement_accepted?
        @retry_decision == :accepted
      end

      TerminalListener = Data.define(:worker) do
        def start(_name, _id, payload)
          # Subscriptions are process-wide. Only the owning worker should stop retries.
          execution = Execution.current_for(payload.fetch(:job))
          execution.rails_terminal! if execution && execution.worker.equal?(worker)
        end

        # Active Support requires both callbacks. The Rails handler has already run at finish.
        def finish(*)
        end
      end
      private_constant :TerminalListener
    end
  end
end
