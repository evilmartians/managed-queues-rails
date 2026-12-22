# frozen_string_literal: true

require "active_job/exceptions"

module LaravelCloud
  module ManagedQueues
    # Rails does not expose its declared attempt limits. FIFO reuses the delivery
    # count, so its receive cap must allow Rails to reach the handler's limit.
    module RetryAttempts
      def retry_on(*exceptions, **options, &block)
        result = super
        attempts = options.fetch(:attempts, 5)
        limit = (attempts == :unlimited) ? Float::INFINITY : attempts
        if limit.is_a?(Integer) || limit == Float::INFINITY
          @managed_queues_retry_attempts = [@managed_queues_retry_attempts || 0, limit].max
        end
        result
      end

      def managed_queues_retry_attempts
        inherited = superclass.managed_queues_retry_attempts if superclass.respond_to?(:managed_queues_retry_attempts)
        [@managed_queues_retry_attempts || 0, inherited || 0].max
      end
    end
  end
end

ActiveJob::Exceptions::ClassMethods.prepend(LaravelCloud::ManagedQueues::RetryAttempts)
