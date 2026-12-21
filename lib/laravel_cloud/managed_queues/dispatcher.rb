# frozen_string_literal: true

require "aws-sdk-sqs"
require "json"
require "time"

module LaravelCloud
  module ManagedQueues
    class Dispatcher
      MAX_RETRY_DELAY_SECONDS = 43_200

      PreparedDispatch = Data.define(:job, :queue, :queue_url, :params)
      private_constant :PreparedDispatch

      def initialize(config = Configuration.new, sqs: nil, events: Events.new(config.log_socket))
        @config = config
        @events = events
        @sqs = sqs
        @client_lock = Mutex.new
      end

      def dispatch(job, timestamp: nil)
        execution = Execution.current_for(job)
        return dispatch_job(job, timestamp:) unless execution

        execution.with_dispatch { dispatch_job(job, timestamp:, execution:) }
      end

      def retry_delivery(message, delivery:, backoff:, execution:)
        job_error = execution.error
        body = message.worker_retry_body(at: Time.now.utc, backoff: backoff, attempts: execution.attempts)
        # An explicit zero overrides the queue's default delay.
        send_message(
          execution, queue: delivery.queue, queue_url: delivery.queue_url, message_body: body, delay_seconds: backoff
        )
      rescue ActiveJob::EnqueueError => error
        ManagedQueues.log_warning("worker retry failed job_error=#{job_error.class} send_error=#{error.cause.class} " \
          "queue=#{delivery.queue.inspect} job_id=#{execution.job_id.inspect}")
      end

      private

      def dispatch_job(job, timestamp:, execution: nil)
        dispatch = prepare_dispatch(job, timestamp:, execution:)
      rescue ActiveJob::EnqueueError, InvalidDispatch => error
        # Rails may swallow a serialization error before we reach the SDK.
        execution&.enqueue_failed!(error, uncertain: false)
        raise
      else
        send_message(execution, queue: dispatch.queue, job:, queue_url: dispatch.queue_url, **dispatch.params)
      end

      def prepare_dispatch(job, timestamp:, execution:)
        data = serialize(job, timestamp, execution)
        queue = queue_for(job, data)
        queue_url = @config.queue_url(queue)
        seconds = delay_seconds(data)

        attributes = standard_attributes(execution, seconds)
        body = job_body(job, data, execution)
        PreparedDispatch.new(job:, queue:, queue_url:, params: { message_body: body, **attributes })
      end

      def send_message(execution, queue:, job: nil, **params)
        client = @client_lock.synchronize { @sqs ||= Aws::SQS::Client.new(**@config.sqs_options) }
        response = client.send_message(**params)
      rescue StandardError => cause
        error = ActiveJob::EnqueueError.new("Managed Queues could not send the job (#{cause.class})")
        if execution
          # Client setup can fail before SendMessage has had a chance to run.
          execution.enqueue_failed!(error, uncertain: !client.nil? && !send_rejected?(cause))
        end
        raise error
      else
        execution&.replacement_accepted!
        job.provider_job_id = response.message_id if job
        @events.emit("queued", queue)
      end

      def send_rejected?(error)
        return false unless error.is_a?(Aws::SQS::Errors::ServiceError)

        request = error.context
        return false if request&.retries != 0
        return false unless (400..499).cover?(request.http_response&.status_code)

        # AccessDenied is shared across operations and is generated dynamically by the SDK.
        return true if error.code == "AccessDenied"

        request.operation&.errors&.any? { |reference| reference.shape.name == error.code }
      end

      def queue_for(job, data)
        queue = data.fetch("queue_name")
        default_queue = job.class.queue_name_from_part(job.class.default_queue_name)
        queue == default_queue ? @config.default_queue : queue
      end

      def standard_attributes(execution, seconds)
        limit = execution ? MAX_RETRY_DELAY_SECONDS : MAX_DELAY_SECONDS
        if seconds > limit
          raise InvalidDispatch, "Managed Queues supports delays up to #{limit} seconds for this enqueue, " \
            "requested #{seconds} seconds"
        end

        seconds.positive? ? { delay_seconds: [seconds, MAX_DELAY_SECONDS].min } : {}
      end

      def job_body(job, data, execution)
        payload = { "uuid" => job.job_id, "displayName" => job.class.name, "data" => data }
        payload["worker_retries"] = execution.worker_retries if execution&.worker_retries

        JSON.generate(payload)
      end

      def serialize(job, timestamp, execution)
        # Rails supplies the Float for the Time already on the job. Keep the serialized precision when they agree.
        override = Time.at(timestamp).utc if !timestamp.nil? && timestamp != job.scheduled_at&.to_f
        data = job.serialize
        execution&.check_serialization!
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
