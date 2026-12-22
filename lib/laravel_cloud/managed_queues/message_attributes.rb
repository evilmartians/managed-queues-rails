# frozen_string_literal: true

require "active_support/concern"

module LaravelCloud
  module ManagedQueues
    module MessageAttributes
      extend ActiveSupport::Concern

      included do
        class_attribute :managed_queues_group_resolver, :managed_queues_deduplication_resolver, instance_writer: false

        # Keep FIFO ordering keys out of fair queues when set(queue: ...) switches a job to Standard.
        class_attribute :managed_queues_fifo_group, instance_writer: false, default: false
      end

      class_methods do
        def message_group_id(value = nil, &block)
          self.managed_queues_fifo_group = false
          self.managed_queues_group_resolver = block || value
        end

        def message_deduplication_id(value = nil, &block)
          self.managed_queues_deduplication_resolver = block || value
        end
      end

      def cloud_message_group_id
        resolve_message_attribute(managed_queues_group_resolver)
      end

      def cloud_message_deduplication_id
        resolve_message_attribute(managed_queues_deduplication_resolver)
      end

      private

      def resolve_message_attribute(resolver)
        value = resolver.is_a?(Proc) ? instance_exec(&resolver) : resolver
        value&.to_s
      end
    end
  end
end
