# frozen_string_literal: true

require "active_job"
require "active_support/lazy_load_hooks"
require "zeitwerk"

module ManagedQueues
  class Error < StandardError; end
  class ConfigurationError < Error; end
  class InvalidDispatch < Error; end
  class AgentError < Error; end
  class InvalidDelivery < Error; end
  class DeliveryLimitExceeded < Error; end
  class FailedJobPublishError < Error; end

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
    end
  end
end

managed_queues_dir = File.join(__dir__, "managed_queues")
loader = Zeitwerk::Loader.new
loader.tag = "managed_queues"
loader.inflector.inflect("cli" => "CLI", "version" => "VERSION")
loader.push_dir(managed_queues_dir, namespace: ManagedQueues)
# Railtie is loaded when Rails is available, including when the executable boots Rails later.
loader.ignore(File.join(managed_queues_dir, "railtie.rb"))
loader.setup

require_relative "active_job/queue_adapters/managed_queues_adapter"

ActiveSupport.on_load(:active_job) do
  singleton_class.prepend(ManagedQueues::RetryAttempts)

  def self.fair_group(value = (omitted = true), &block)
    raise ArgumentError, "Provide a value or block for fair_group" if omitted && !block

    include ManagedQueues::MessageAttributes

    self.managed_queues_fair_group_resolver = block || value
  end

  def self.fifo_settings(queue:, group: nil, dedup_by: nil)
    include ManagedQueues::MessageAttributes

    queue_as "#{queue.to_s.delete_suffix(".fifo")}.fifo"
    self.managed_queues_fifo_group_resolver = group
    self.managed_queues_fifo_deduplication_resolver = dedup_by
    self.managed_queues_fair_group_resolver = nil
  end
end

if defined?(Rails::Railtie)
  require_relative "managed_queues/railtie"
else
  # The executable can load the gem before the Rails application.
  ActiveSupport.on_load(:before_configuration) { require_relative "managed_queues/railtie" }
end
