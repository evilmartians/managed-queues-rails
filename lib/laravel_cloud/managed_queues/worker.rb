# frozen_string_literal: true

require "securerandom"

module LaravelCloud
  module ManagedQueues
    class Worker
      STANDARD_SHORT_DELIVERY_LIMIT = 2
      STANDARD_LONG_DELIVERY_LIMIT = 3
      FIFO_MIN_DELIVERY_LIMIT = 2

      def initialize(
        config: Configuration.new, agent: Agent.new(config), events: Events.new(config.log_socket), dispatcher: nil
      )
        @config = config
        @agent = agent
        @events = events
        @dispatcher = dispatcher
        @stopping = false
      end

      def stop
        @stopping = true
      end

      def stopping?
        @stopping
      end

      def run(max_jobs: nil, max_time: nil, tries: 1, backoff: 0)
        deadline = monotonic_time + max_time if max_time
        validate_retry_options(tries, backoff)
        unless @config.agent_enabled?
          raise AgentError, "Managed Queues Agent is disabled in the environment configuration"
        end

        @config.validate_sqs_prefix!

        Execution.track_terminal_events(self) do
          completed = 0
          loop do
            break if stopping?
            break if max_jobs && completed >= max_jobs
            break if deadline && monotonic_time >= deadline

            delivery = @agent.next_message
            break if delivery.nil? # An empty poll (HTTP 204) ends this worker run.

            process(delivery, tries: tries, backoff: backoff)

            completed += 1
          end
        end
      end

      private

      def monotonic_time
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      def validate_retry_options(tries, backoff)
        if !tries.is_a?(Integer) || tries < 1
          raise ConfigurationError, "tries must be an integer of at least 1"
        end

        return if backoff.is_a?(Integer) && (0..MAX_DELAY_SECONDS).cover?(backoff)

        raise ConfigurationError, "backoff must be an integer from 0 to #{MAX_DELAY_SECONDS}"
      end

      def process(delivery, tries:, backoff:)
        message = decode_message(delivery)
        return @agent.report_delivery(delivery, job_id: nil) unless message

        if delivery.receive_count.nil?
          ManagedQueues.log_warning("receive count unavailable for #{delivery.diagnostic_fields}")
        end

        unless delivery.fifo?
          limit = message.long_delay? ? STANDARD_LONG_DELIVERY_LIMIT : STANDARD_SHORT_DELIVERY_LIMIT
          error = delivery_limit_error(delivery.receive_count, limit)
          return finish(delivery, message, Execution.rejected(message, error)) if error

          release_in = message.release_delay
        end

        release_in ||= 0 if stopping?
        return @agent.report_delivery(delivery, job_id: message.job_id, release_in: release_in) if release_in

        execution = execute(delivery, message, tries)
        retry_failed_delivery(delivery, message, execution, tries: tries, backoff: backoff)
        finish(delivery, message, execution)
      end

      def decode_message(delivery)
        message = Message.decode(delivery.body)
        ManagedQueues.log_warning("invalid JSON in job body #{delivery.diagnostic_fields}") unless message
        message
      rescue InvalidDelivery => error
        ManagedQueues.log_warning("invalid job schema (#{error.class}) #{delivery.diagnostic_fields}")
        raise
      end

      def execute(delivery, message, tries)
        execution = nil
        with_reloader do
          execution = admit(delivery, message, tries)
          next if execution.rejected?

          @events.emit("started", delivery.queue, at: execution.started_at)
          execution.perform(message.execution_data(delivery.message_id))
        end
        execution
      rescue StandardError => error
        # Rails must see the escaping job exception. A reloader failure still stops the worker.
        return execution if execution&.error.equal?(error)

        raise
      end

      def with_reloader(&block)
        reloader = Rails.application&.reloader if defined?(Rails) && Rails.respond_to?(:application)
        reloader ? reloader.wrap(&block) : yield
      end

      def admit(delivery, message, tries)
        job_class = message.resolve_job_class
      rescue Message::JobClassLoadError => error
        diagnostic = "#{error.message} #{delivery.diagnostic_fields} job_id=#{message.job_id.inspect}"
        ManagedQueues.log_warning(diagnostic)
        raise error, diagnostic, cause: nil
      rescue InvalidDelivery => error
        # A rejected or missing class has no Rails retry budget of its own.
        Execution.rejected(message, fifo_admission_error(delivery, nil, tries) || error)
      else
        rejection = fifo_admission_error(delivery, job_class, tries)
        return Execution.rejected(message, rejection) if rejection

        validate_adapter!(job_class, delivery, message.job_id)
        fifo_queue_url = delivery.queue_url if delivery.fifo?
        Execution.admitted(
          message, job_class, worker: self, fifo_queue_url: fifo_queue_url, receive_count: delivery.receive_count
        )
      end

      def validate_adapter!(job_class, delivery, job_id)
        return if job_class.queue_adapter.is_a?(ActiveJob::QueueAdapters::LaravelCloudAdapter)

        raise ConfigurationError, "Job class #{job_class.name} must use the laravel_cloud queue adapter " \
          "#{delivery.diagnostic_fields} job_id=#{job_id.inspect}"
      end

      def retry_failed_delivery(delivery, message, execution, tries:, backoff:)
        return unless execution.worker_retry_allowed?

        fifo = delivery.fifo?
        count = fifo ? delivery.receive_count : 1
        return if count.nil? || message.worker_retries.to_i + count >= tries

        return execution.schedule_release!(backoff) if fifo

        @dispatcher ||= Dispatcher.new(@config, events: @events)
        @dispatcher.retry_delivery(message, delivery:, backoff:, execution:)
      end

      def fifo_admission_error(delivery, job_class, tries)
        return unless delivery.fifo?

        limit = [FIFO_MIN_DELIVERY_LIMIT, tries, job_class&.managed_queues_retry_attempts || 0].max
        error = delivery_limit_error(delivery.receive_count, limit)
        return error if error

        if job_class && ManagedQueues.continuable?(job_class)
          InvalidDelivery.new("Active Job Continuations are unsupported on FIFO queues")
        end
      end

      def delivery_limit_error(receive_count, limit)
        return if receive_count.nil? || receive_count <= limit

        DeliveryLimitExceeded.new("Receive count #{receive_count} exceeds delivery limit #{limit}")
      end

      def finish(delivery, message, execution)
        outcome = execution.dashboard_outcome
        # Cloud reads the failure time from this UUID, so create it before waiting for ACK.
        failure_id = SecureRandom.uuid_v7 if outcome == :failed
        warn_execution(delivery, execution, outcome)
        @agent.report_delivery(delivery, job_id: execution.job_id, release_in: execution.agent_release_delay)

        if failure_id
          @events.failed_job(delivery.queue, message, execution, id: failure_id, message_id: delivery.message_id)
        end
        @events.emit(outcome.to_s, delivery.queue, duration_ms: execution.duration_ms)
      end

      def warn_execution(delivery, execution, outcome)
        return unless execution.error
        return if outcome != :released && @config.log_socket

        reason = (outcome == :released) ? "job had an error after its replacement was accepted" : "job failed"
        ManagedQueues.log_warning(
          "#{reason} (#{execution.error.class}) #{delivery.diagnostic_fields} job_id=#{execution.job_id.inspect}"
        )
      end
    end
  end
end
