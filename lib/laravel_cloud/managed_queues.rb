# frozen_string_literal: true

require "active_support/lazy_load_hooks"
require "zeitwerk"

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
  end
end

managed_queues_dir = File.join(__dir__, "managed_queues")
loader = Zeitwerk::Loader.new
loader.tag = "activejob-laravel-cloud"
loader.inflector.inflect("cli" => "CLI", "version" => "VERSION")
loader.push_dir(managed_queues_dir, namespace: LaravelCloud::ManagedQueues)
# Railtie is loaded when Rails is available, including when the executable boots Rails later.
loader.ignore(File.join(managed_queues_dir, "railtie.rb"))
loader.setup

ActiveSupport.on_load(:active_job) do
  singleton_class.prepend(LaravelCloud::ManagedQueues::RetryAttempts)

  def self.fifo_settings(queue:, group: nil, dedup_by: nil)
    include LaravelCloud::ManagedQueues::MessageAttributes

    queue_as "#{queue.to_s.delete_suffix(".fifo")}.fifo"
    message_group_id(group)
    self.managed_queues_fifo_group = true
    message_deduplication_id(dedup_by)
  end
end

if defined?(Rails::Railtie)
  require_relative "managed_queues/railtie"
else
  # The executable can load the gem before the Rails application.
  ActiveSupport.on_load(:before_configuration) { require_relative "managed_queues/railtie" }
end
