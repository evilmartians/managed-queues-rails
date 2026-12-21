# frozen_string_literal: true

require "active_job"
require_relative "../../laravel_cloud/managed_queues"
require_relative "../../laravel_cloud/managed_queues/retry_attempts"

module ActiveJob
  module QueueAdapters
    # Active Job introduced AbstractAdapter in Rails 7.2.
    class LaravelCloudAdapter < (defined?(AbstractAdapter) ? AbstractAdapter : Object)
      def initialize(dispatcher: nil)
        super()
        @dispatcher = dispatcher
        @dispatcher_lock = Mutex.new
      end

      def enqueue(job)
        dispatcher.dispatch(job)
      end

      def enqueue_at(job, timestamp)
        dispatcher.dispatch(job, timestamp: timestamp)
      end

      def enqueue_all(jobs)
        dispatcher.dispatch_all(jobs)
      end

      def stopping?(_job = nil)
        return true if LaravelCloud::ManagedQueues::Execution.stopping?

        defined?(super) ? super() : false
      end

      private

      def dispatcher
        @dispatcher_lock.synchronize { @dispatcher ||= LaravelCloud::ManagedQueues::Dispatcher.new }
      end
    end
  end
end
