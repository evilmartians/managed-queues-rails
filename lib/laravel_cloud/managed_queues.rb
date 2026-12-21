# frozen_string_literal: true

require_relative "managed_queues/version"

module LaravelCloud
  module ManagedQueues
    class Error < StandardError; end
    class ConfigurationError < Error; end
    class InvalidDispatch < Error; end
    class AgentError < Error; end
    class InvalidDelivery < Error; end
    class DeliveryLimitExceeded < Error; end

    MAX_DELAY_SECONDS = 900

    class << self
      attr_reader :allowed_job_classes

      def allowed_job_classes=(classes)
        @allowed_job_classes = classes.nil? ? nil : Array(classes).map(&:to_s)
      end

      def configure
        yield self
      end

      def continuable?(job_class)
        defined?(ActiveJob::Continuable) && job_class < ActiveJob::Continuable
      end

      def log_warning(message)
        ActiveJob::Base.logger&.warn("[Managed Queues] #{message}")
      rescue StandardError
        # An application logger can fail even while reporting another error.
        nil
      end
    end

    autoload :Configuration, "laravel_cloud/managed_queues/configuration"
    autoload :Dispatcher, "laravel_cloud/managed_queues/dispatcher"
    autoload :Agent, "laravel_cloud/managed_queues/agent"
    autoload :Events, "laravel_cloud/managed_queues/events"
    autoload :Execution, "laravel_cloud/managed_queues/execution"
    autoload :Message, "laravel_cloud/managed_queues/message"
    autoload :MessageAttributes, "laravel_cloud/managed_queues/message_attributes"
    autoload :Worker, "laravel_cloud/managed_queues/worker"
  end
end
