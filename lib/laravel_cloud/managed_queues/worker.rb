# frozen_string_literal: true

require "securerandom"

module LaravelCloud
  module ManagedQueues
    class Worker
      def initialize(config: Configuration.new, agent: Agent.new(config), events: Events.new(config.log_socket))
        @config = config
        @agent = agent
        @events = events
      end

      def run(max_jobs: nil, max_time: nil)
        deadline = monotonic_time + max_time if max_time
        unless @config.agent_enabled?
          raise AgentError, "Managed Queues Agent is disabled in the environment configuration"
        end

        @config.validate_sqs_prefix!

        completed = 0
        loop do
          break if max_jobs && completed >= max_jobs
          break if deadline && monotonic_time >= deadline

          delivery = @agent.next_message
          break if delivery.nil? # An empty poll (HTTP 204) ends this worker run.

          process(delivery)

          completed += 1
        end
      end

      private

      def monotonic_time
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      def process(delivery)
        message = decode_message(delivery)
        return @agent.report_delivery(delivery, job_id: nil) unless message

        execution = execute(delivery, message)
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

      def execute(delivery, message)
        execution = nil
        with_reloader do
          execution = admit(delivery, message)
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

      def admit(delivery, message)
        job_class = message.resolve_job_class
      rescue Message::JobClassLoadError => error
        diagnostic = "#{error.message} #{delivery.diagnostic_fields} job_id=#{message.job_id.inspect}"
        ManagedQueues.log_warning(diagnostic)
        raise error, diagnostic, cause: nil
      rescue InvalidDelivery => error
        Execution.rejected(message, error)
      else
        validate_adapter!(job_class, delivery, message.job_id)
        Execution.admitted(message, job_class)
      end

      def validate_adapter!(job_class, delivery, job_id)
        return if job_class.queue_adapter.is_a?(ActiveJob::QueueAdapters::LaravelCloudAdapter)

        raise ConfigurationError, "Job class #{job_class.name} must use the laravel_cloud queue adapter " \
          "#{delivery.diagnostic_fields} job_id=#{job_id.inspect}"
      end

      def finish(delivery, message, execution)
        outcome = execution.dashboard_outcome
        # Cloud reads the failure time from this UUID, so create it before waiting for ACK.
        failure_id = SecureRandom.uuid_v7 if outcome == :failed
        warn_execution(delivery, execution)
        @agent.report_delivery(delivery, job_id: execution.job_id)

        if failure_id
          @events.failed_job(delivery.queue, message, execution, id: failure_id, message_id: delivery.message_id)
        end
        @events.emit(outcome.to_s, delivery.queue, duration_ms: execution.duration_ms)
      end

      def warn_execution(delivery, execution)
        return unless execution.error
        return if @config.log_socket

        ManagedQueues.log_warning(
          "job failed (#{execution.error.class}) #{delivery.diagnostic_fields} job_id=#{execution.job_id.inspect}"
        )
      end
    end
  end
end
