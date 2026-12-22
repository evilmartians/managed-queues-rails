# frozen_string_literal: true

module LaravelCloud
  module ManagedQueues
    # @retry_decision tells us whether another retry is safe.
    # nil              The worker may still retry a failed job.
    # :pending_release A FIFO retry can still change or be cancelled before /result.
    # :accepted        SQS accepted the replacement. We can't take it back.
    # :uncertain       SQS may have accepted it. Don't send another copy.
    # :no_worker_retry The worker won't retry. A Rails handler still can.
    class Execution
      KEY = :activejob_laravel_cloud_execution
      JOB_ERRORS = [StandardError, ScriptError, SystemStackError].freeze
      TERMINAL_EVENTS = /\A(?:retry_stopped|discard)\.active_job\z/

      attr_reader :job_id, :job_class_name, :worker, :worker_retries, :fifo_queue_url, :receive_count, :fair_group_id
      attr_reader :attempts, :started_at, :duration_ms, :error, :worker_retry_error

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

      def self.admitted(message, job_class, worker:, fifo_queue_url: nil, receive_count: nil)
        new(message, job_class:, worker:, fifo_queue_url:, receive_count:)
      end

      def initialize(message, job_class: nil, worker: nil, fifo_queue_url: nil, receive_count: nil, rejection: nil)
        # The job can mutate strings from the deserialized payload.
        @job_id = message.job_id.dup
        @job_class_name = message.job_class_name.dup
        @job_class = job_class
        @worker = worker
        @worker_retries = message.worker_retries
        @fair_group_id = message.fair_group_id unless fifo_queue_url
        @error = rejection
        @started_at = Time.now.utc
        @attempts = message.executions
        @fifo_queue_url = fifo_queue_url
        @receive_count = receive_count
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
        if fifo_queue_url
          # Active Job counts the current attempt itself. A nil handler map makes retries share the FIFO count.
          @attempts += (receive_count || 1) - 1
          data = data.merge("executions" => @attempts, "exception_executions" => nil)
        end
        @attempts += 1

        started_clock = Process.clock_gettime(Process::CLOCK_MONOTONIC, :float_millisecond)
        previous = Execution.current
        begin
          Thread.current.thread_variable_set(KEY, self)
          ActiveJob::Base.execute(data)
        rescue *JOB_ERRORS => error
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

      # A nested retry_job during serialization can change the queue. Rails can
      # swallow the inner error, so reject the outer retry too.
      def check_serialization!
        raise ActiveJob::EnqueueError, "Cannot retry a job during its own serialization" if @dispatching == :conflict
      end

      def replacement_accepted!
        @retry_decision = :accepted
        @error = nil
      end

      def enqueue_failed!(error, uncertain:, worker_retry: false)
        if worker_retry
          @worker_retry_error = error
        else
          @error = error
        end
        @retry_decision = uncertain ? :uncertain : :no_worker_retry
        nil
      end

      def uncertain_dispatch?
        @retry_decision == :uncertain
      end

      def schedule_release!(delay)
        @retry_decision = :pending_release
        @error = nil
        @release_delay = delay
      end

      def agent_release_delay
        @release_delay if @retry_decision == :pending_release && !error
      end

      def worker_retry_allowed?
        return false unless error
        # An escaping error cancels a pending release without giving the worker a second retry path.
        return false if @retry_decision
        return error.is_a?(Message::MissingJobClass) if rejected?
        return false if error.is_a?(InvalidDispatch)

        if defined?(ActiveJob::Continuation::ResumeLimitError) && error.is_a?(ActiveJob::Continuation::ResumeLimitError)
          return false
        end

        true
      end

      def dashboard_outcome
        return :released if replacement_accepted? || agent_release_delay

        error ? :failed : :processed
      end

      def rails_terminal!
        case @retry_decision
        when nil, :pending_release
          # The handler can request another release after we clear any pending one.
          @retry_decision = :no_worker_retry
        end
      end

      private

      def replacement_accepted?
        @retry_decision == :accepted
      end

      TerminalListener = Data.define(:worker) do
        def start(_name, _id, payload)
          # Subscriptions are process-wide. Only the owning worker should clear a pending release.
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
