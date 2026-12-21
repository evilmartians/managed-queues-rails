# frozen_string_literal: true

module LaravelCloud
  module ManagedQueues
    class Execution
      attr_reader :job_id, :error

      def self.rejected(message, error)
        new(message, rejection: error)
      end

      def self.admitted(message, job_class)
        new(message, job_class:)
      end

      def initialize(message, job_class: nil, rejection: nil)
        # The job can mutate strings from the deserialized payload.
        @job_id = message.job_id.dup
        @job_class = job_class
        @error = rejection
      end
      private_class_method :new

      def rejected?
        @job_class.nil?
      end

      def perform(data)
        ActiveJob::Base.execute(data)
      rescue StandardError => error
        @error = error
        raise
      end
    end
  end
end
