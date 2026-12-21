# frozen_string_literal: true

require "aws-sdk-sqs"
require "json"
require "time"

module LaravelCloud
  module ManagedQueues
    class Dispatcher
      def initialize(config = Configuration.new, sqs: nil, events: Events.new(config.log_socket))
        @config = config
        @events = events
        @sqs = sqs
        @client_lock = Mutex.new
      end

      def dispatch(job, timestamp: nil)
        data = serialize(job, timestamp)
        queue = queue_for(job, data)
        queue_url = @config.queue_url(queue)
        attributes = standard_attributes(delay_seconds(data))
        send_message(queue:, job:, queue_url:, message_body: job_body(job, data), **attributes)
      end

      private

      def send_message(queue:, job:, **params)
        client = @client_lock.synchronize { @sqs ||= Aws::SQS::Client.new(**@config.sqs_options) }
        response = client.send_message(**params)
      rescue StandardError => cause
        error = ActiveJob::EnqueueError.new("Managed Queues could not send the job (#{cause.class})")
        raise error
      else
        job.provider_job_id = response.message_id
        @events.emit("queued", queue)
      end

      def queue_for(job, data)
        queue = data.fetch("queue_name")
        default_queue = job.class.queue_name_from_part(job.class.default_queue_name)
        queue == default_queue ? @config.default_queue : queue
      end

      def standard_attributes(seconds)
        limit = MAX_DELAY_SECONDS
        if seconds > limit
          raise InvalidDispatch, "Managed Queues supports delays up to #{limit} seconds for this enqueue, " \
            "requested #{seconds} seconds"
        end

        seconds.positive? ? { delay_seconds: seconds } : {}
      end

      def job_body(job, data)
        payload = { "uuid" => job.job_id, "displayName" => job.class.name, "data" => data }

        JSON.generate(payload)
      end

      def serialize(job, timestamp)
        # Rails supplies the Float for the Time already on the job. Keep the serialized precision when they agree.
        override = Time.at(timestamp).utc if !timestamp.nil? && timestamp != job.scheduled_at&.to_f
        data = job.serialize
        unless Message.valid_job_class_name?(data["job_class"])
          raise InvalidDispatch, "Invalid job class name for Managed Queues"
        end

        override ? data.merge("scheduled_at" => override.iso8601(9)) : data
      end

      def delay_seconds(data)
        scheduled_at = data["scheduled_at"]
        return 0 unless scheduled_at

        Message.seconds_until(Time.iso8601(scheduled_at), from: Time.iso8601(data.fetch("enqueued_at")))
      end
    end
  end
end
