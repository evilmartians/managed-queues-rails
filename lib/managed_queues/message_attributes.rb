# frozen_string_literal: true

require "active_support/concern"

module ManagedQueues
  module MessageAttributes
    extend ActiveSupport::Concern

    included do
      class_attribute :managed_queues_fifo_group_resolver, :managed_queues_fifo_deduplication_resolver,
                      :managed_queues_fair_group_resolver, instance_writer: false
    end

    def managed_queues_fifo_group_id
      resolve_message_attribute(managed_queues_fifo_group_resolver)
    end

    def managed_queues_fifo_deduplication_id
      resolve_message_attribute(managed_queues_fifo_deduplication_resolver)
    end

    def managed_queues_fair_group_id
      resolve_message_attribute(managed_queues_fair_group_resolver)
    end

    private

    def resolve_message_attribute(resolver)
      value = resolver.is_a?(Proc) ? instance_exec(&resolver) : resolver
      value&.to_s
    end
  end
end
